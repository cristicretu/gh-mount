use anyhow::{Context, Result, bail};
use clap::Parser;
use gh_mount::cache::CacheStore;
use gh_mount::github::{GitHubBackend, resolve_github_token};
use gh_mount::vfs::GitHubVfs;
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "gh-mount",
    version,
    about = "Mount GitHub repositories as a local read-only filesystem without cloning"
)]
struct Cli {
    /// Directory where the virtual filesystem will be mounted (created if missing).
    mountpoint: PathBuf,

    /// GitHub personal access token (defaults to GITHUB_TOKEN, GH_TOKEN, or `gh auth token`).
    #[arg(long, env = "GH_MOUNT_TOKEN")]
    token: Option<String>,

    /// Disk cache directory for immutable Git trees and blobs (defaults to ~/.cache/gh-mount).
    #[arg(long)]
    cache_dir: Option<PathBuf>,

    /// Disable on-disk caching (keep in-memory LRU cache only).
    #[arg(long)]
    no_disk_cache: bool,

    /// In-memory blob LRU cache budget in MiB.
    #[arg(long, default_value_t = 256)]
    cache_mb: usize,

    /// Cache TTL in seconds for mutable refs (HEAD, branches, tags, PR lists).
    #[arg(long, default_value_t = 60)]
    ttl: u64,

    /// TCP port to bind on 127.0.0.1 (0 picks an available ephemeral port).
    #[arg(long, default_value_t = 0)]
    port: u16,

    /// Start the localhost NFSv3 server without calling mount_nfs.
    #[arg(long)]
    no_mount: bool,

    /// Enable debug logging.
    #[arg(short, long)]
    verbose: bool,
}

fn expand_tilde(path: &Path) -> PathBuf {
    let Some(s) = path.to_str() else {
        return path.to_path_buf();
    };
    if s == "~" {
        return dirs::home_dir().unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    }
    path.to_path_buf()
}

fn default_cache_dir() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".cache").join("gh-mount"))
}

async fn mount_nfs_macos(port: u16, mountpoint: &Path) -> Result<()> {
    let opts = format!(
        "rdonly,nolocks,vers=3,tcp,rsize=131072,wsize=131072,soft,intr,timeo=100,retrans=3,actimeo=60,port={port},mountport={port}"
    );
    let output = Command::new("/sbin/mount_nfs")
        .args(["-o", &opts, "127.0.0.1:/"])
        .arg(mountpoint)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute /sbin/mount_nfs")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("mount_nfs failed ({}): {}", output.status, stderr.trim());
    }
    Ok(())
}

async fn unmount_macos(mountpoint: &Path) -> Result<()> {
    let attempts: &[(&str, &[&str])] = &[
        ("/sbin/umount", &[]),
        ("/usr/sbin/diskutil", &["unmount"]),
        ("/usr/sbin/diskutil", &["unmount", "force"]),
    ];

    let mut last_err = String::new();
    for (idx, (bin, args)) in attempts.iter().enumerate() {
        let output = Command::new(bin)
            .args(*args)
            .arg(mountpoint)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .await
            .with_context(|| format!("failed to execute {bin}"))?;

        if output.status.success() {
            return Ok(());
        }

        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let combined = format!("{} {}", stdout.trim(), stderr.trim())
            .trim()
            .to_string();

        if combined.contains("not currently mounted") || combined.contains("already unmounted") {
            return Ok(());
        }

        if idx == 0 {
            warn!("graceful umount failed ({combined}), retrying with diskutil unmount");
        }
        last_err = combined;
    }

    bail!(
        "failed to unmount {}: {}",
        mountpoint.display(),
        last_err
    );
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint = signal(SignalKind::interrupt()).expect("register SIGINT");
        let mut sigterm = signal(SignalKind::terminate()).expect("register SIGTERM");
        tokio::select! {
            _ = sigint.recv() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let default_filter = if cli.verbose {
        "gh_mount=debug,nfsserve=info"
    } else {
        "gh_mount=warn,nfsserve=error"
    };
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_target(false)
        .init();

    let mountpoint_raw = expand_tilde(&cli.mountpoint);
    if !cli.no_mount {
        std::fs::create_dir_all(&mountpoint_raw).with_context(|| {
            format!(
                "failed to create mountpoint directory {}",
                mountpoint_raw.display()
            )
        })?;
    }
    let mountpoint = mountpoint_raw
        .canonicalize()
        .unwrap_or_else(|_| mountpoint_raw.clone());

    let (token, auth_source) = resolve_github_token(cli.token);
    let disk_cache_dir = if cli.no_disk_cache {
        None
    } else {
        cli.cache_dir
            .as_deref()
            .map(expand_tilde)
            .or_else(default_cache_dir)
    };

    let cache = Arc::new(CacheStore::new(
        cli.cache_mb.saturating_mul(1024 * 1024),
        disk_cache_dir.clone(),
    ));
    let backend = Arc::new(GitHubBackend::new(
        token,
        cache,
        Duration::from_secs(cli.ttl),
    )?);
    // Pre-warm DNS + TCP + TLS 1.3 + HTTP/2 connections to api.github.com and
    // raw.githubusercontent.com in parallel while the NFS listener and mount initialize.
    backend.warm_connections();
    let vfs = GitHubVfs::new(backend);

    let bind_addr = format!("127.0.0.1:{}", cli.port);
    let listener = NFSTcpListener::bind(&bind_addr, vfs)
        .await
        .with_context(|| format!("failed to bind NFSv3 listener on {bind_addr}"))?;
    let port = listener.get_listen_port();

    let server_handle = tokio::spawn(async move {
        if let Err(e) = listener.handle_forever().await {
            tracing::error!("NFSv3 server stopped with error: {e}");
        }
    });

    if cli.no_mount {
        eprintln!(
            "gh-mount: NFSv3 server listening on 127.0.0.1:{port} (auth: {auth_source})"
        );
        eprintln!(
            "Mount manually with: /sbin/mount_nfs -o rdonly,nolocks,vers=3,tcp,rsize=131072,port={port},mountport={port} 127.0.0.1:/ {}",
            mountpoint.display()
        );
        wait_for_shutdown_signal().await;
        server_handle.abort();
        return Ok(());
    }

    if let Err(e) = mount_nfs_macos(port, &mountpoint).await {
        server_handle.abort();
        return Err(e);
    }

    let cache_desc = disk_cache_dir
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "memory-only".to_string());

    info!("mounted at {}", mountpoint.display());
    eprintln!(
        "gh-mount: mounted {} (127.0.0.1:{port}, auth: {auth_source}, cache: {cache_desc})",
        mountpoint.display()
    );
    eprintln!("Try: ls {}/torvalds/linux", mountpoint.display());
    eprintln!("Press Ctrl+C to unmount.");

    wait_for_shutdown_signal().await;
    eprintln!("\ngh-mount: unmounting {}...", mountpoint.display());

    // Keep NFS server alive until umount finishes so MOUNTPROC3_UMNT succeeds cleanly.
    let umount_res = unmount_macos(&mountpoint).await;
    server_handle.abort();
    umount_res?;

    eprintln!("gh-mount: unmounted cleanly.");
    Ok(())
}
