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
    if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    path.to_path_buf()
}

fn default_cache_dir() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".cache").join("gh-mount"))
}

struct MountHandle {
    #[cfg(target_os = "linux")]
    used_sudo: bool,
}

/// `dumbtimer` keeps `timeo` at 10 s. macOS otherwise shortens it to match how fast earlier answers came, and since most
/// come from the cache, reads failed when GitHub took a few seconds.
#[cfg(any(target_os = "macos", test))]
fn macos_mount_options(port: u16) -> String {
    format!(
        "rdonly,nolocks,vers=3,tcp,rsize=131072,wsize=131072,soft,intr,timeo=100,retrans=3,dumbtimer,actimeo=60,port={port},mountport={port}"
    )
}

#[cfg(any(target_os = "linux", test))]
fn linux_mount_options(port: u16) -> String {
    format!(
        "ro,nolock,vers=3,tcp,rsize=131072,wsize=131072,soft,timeo=100,retrans=3,actimeo=60,port={port},mountport={port}"
    )
}

fn manual_mount_hint(port: u16, mountpoint: &Path) -> String {
    #[cfg(target_os = "macos")]
    {
        format!(
            "/sbin/mount_nfs -o rdonly,nolocks,vers=3,tcp,rsize=131072,port={port},mountport={port} 127.0.0.1:/ {}",
            mountpoint.display()
        )
    }
    #[cfg(target_os = "linux")]
    {
        format!(
            "sudo mount -t nfs -o ro,nolock,vers=3,tcp,rsize=131072,port={port},mountport={port} 127.0.0.1:/ {}",
            mountpoint.display()
        )
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        format!(
            "mount -t nfs -o ro,nolock,vers=3,tcp,port={port},mountport={port} 127.0.0.1:/ {}",
            mountpoint.display()
        )
    }
}

#[cfg(target_os = "macos")]
async fn mount_nfs(port: u16, mountpoint: &Path) -> Result<MountHandle> {
    let opts = macos_mount_options(port);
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
    Ok(MountHandle {})
}

/// Remove what a killed gh-mount left on `mountpoint`. Mounting on top of a dead mount works once, but then neither of
/// the two can be unmounted. Fails when something still serves it.
#[cfg(target_os = "macos")]
async fn unmount_dead(mountpoint: &Path) -> Result<()> {
    // The path itself must not be touched, that waits for the dead server
    let resolved = match (mountpoint.parent(), mountpoint.file_name()) {
        (Some(dir), Some(name)) => {
            let dir = if dir.as_os_str().is_empty() { Path::new(".") } else { dir };
            dir.canonicalize()
                .map(|dir| dir.join(name))
                .unwrap_or_else(|_| mountpoint.to_path_buf())
        }
        _ => return Ok(()),
    };
    for _ in 0..4 {
        let table = Command::new("/sbin/mount").output().await?.stdout;
        let line = format!("127.0.0.1:/ on {} (nfs", resolved.display());
        if !String::from_utf8_lossy(&table).lines().any(|l| l.starts_with(&line)) {
            return Ok(());
        }

        // Asking for this one path would wait for the dead server too
        let all = Command::new("/usr/bin/nfsstat").arg("-m").output().await?.stdout;
        let port = mounted_port(&String::from_utf8_lossy(&all), &resolved);
        let alive = match port {
            Some(port) => tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok(),
            None => true,
        };
        if alive {
            bail!(
                "{} is already mounted. To mount it again, first run: umount {}",
                resolved.display(),
                resolved.display()
            );
        }
        info!("removing a dead mount from {}", resolved.display());
        unmount_nfs(&resolved, &MountHandle {}).await?;
    }
    Ok(())
}

/// The port of the server behind a mountpoint, from the output of `nfsstat -m`. Of several mounts on top of each other
/// the last one counts.
#[cfg(any(target_os = "macos", test))]
fn mounted_port(all: &str, mountpoint: &Path) -> Option<u16> {
    let header = format!("{} from ", mountpoint.display());
    let mut port = None;
    let mut ours = false;
    for line in all.lines() {
        if !line.starts_with(char::is_whitespace) {
            ours = line.starts_with(&header);
        } else if ours {
            let options = line.split(|c: char| c == ',' || c.is_whitespace());
            for value in options.filter_map(|option| option.strip_prefix("port=")) {
                port = value.parse().ok();
            }
        }
    }
    port
}

#[cfg(target_os = "macos")]
async fn unmount_nfs(mountpoint: &Path, _handle: &MountHandle) -> Result<()> {
    let attempts: &[(&str, &[&str])] = &[
        ("/sbin/umount", &[]),
        ("/sbin/umount", &["-f"]),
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
            warn!("graceful umount failed ({combined}), retrying with force");
        }
        last_err = combined;
    }

    bail!(
        "failed to unmount {}: {}",
        mountpoint.display(),
        last_err
    );
}

#[cfg(target_os = "linux")]
fn is_linux_permission_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("must be superuser")
        || lower.contains("only root")
        || lower.contains("permission denied")
        || lower.contains("operation not permitted")
        || lower.contains("need to be root")
}

#[cfg(target_os = "linux")]
fn is_linux_missing_nfs_helper(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("bad option")
        || lower.contains("wrong fs type")
        || lower.contains("mount.nfs")
        || lower.contains("unknown filesystem type")
        || lower.contains("helper program")
}

#[cfg(target_os = "linux")]
async fn mount_nfs(port: u16, mountpoint: &Path) -> Result<MountHandle> {
    let opts = linux_mount_options(port);
    let output = Command::new("mount")
        .args(["-t", "nfs", "-o", &opts, "127.0.0.1:/"])
        .arg(mountpoint)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute mount")?;

    if output.status.success() {
        return Ok(MountHandle { used_sudo: false });
    }

    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();

    if is_linux_missing_nfs_helper(&stderr) {
        bail!(
            "mount -t nfs failed ({stderr}). Install the Linux NFS client: sudo apt install nfs-common (Debian/Ubuntu) or sudo dnf/pacman -S nfs-utils (Fedora/Arch)."
        );
    }

    if is_linux_permission_error(&stderr) && unsafe { libc::geteuid() } != 0 {
        eprintln!("gh-mount: mounting NFSv3 on Linux requires root; running sudo mount...");
        let status = Command::new("sudo")
            .args(["mount", "-t", "nfs", "-o", &opts, "127.0.0.1:/"])
            .arg(mountpoint)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .status()
            .await
            .context("failed to execute sudo mount")?;

        if status.success() {
            return Ok(MountHandle { used_sudo: true });
        }
        bail!(
            "sudo mount -t nfs failed ({status}). Ensure nfs-common / nfs-utils is installed, or run with --no-mount."
        );
    }

    bail!("mount -t nfs failed ({}): {}", output.status, stderr);
}

#[cfg(target_os = "linux")]
async fn unmount_nfs(mountpoint: &Path, handle: &MountHandle) -> Result<()> {
    let attempts: &[&[&str]] = &[&[], &["-l"]];
    let mut last_err = String::new();

    for (idx, extra_args) in attempts.iter().enumerate() {
        let mut cmd = if handle.used_sudo {
            let mut c = Command::new("sudo");
            c.arg("umount");
            c
        } else {
            Command::new("umount")
        };
        let output = cmd
            .args(*extra_args)
            .arg(mountpoint)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .await
            .context("failed to execute umount")?;

        if output.status.success() {
            return Ok(());
        }

        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let combined = format!("{} {}", stdout.trim(), stderr.trim())
            .trim()
            .to_string();

        if combined.contains("not mounted") || combined.contains("no mount point specified") {
            return Ok(());
        }

        if idx == 0 {
            warn!("graceful umount failed ({combined}), retrying with lazy umount -l");
        }
        last_err = combined;
    }

    bail!(
        "failed to unmount {}: {}",
        mountpoint.display(),
        last_err
    );
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
async fn mount_nfs(_port: u16, _mountpoint: &Path) -> Result<MountHandle> {
    bail!("automatic mounting is supported on macOS and Linux; pass --no-mount to run the NFSv3 server standalone")
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
async fn unmount_nfs(_mountpoint: &Path, _handle: &MountHandle) -> Result<()> {
    Ok(())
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
        #[cfg(target_os = "macos")]
        unmount_dead(&mountpoint_raw).await?;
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
            "Mount manually with: {}",
            manual_mount_hint(port, &mountpoint)
        );
        wait_for_shutdown_signal().await;
        server_handle.abort();
        return Ok(());
    }

    let mount_handle = match mount_nfs(port, &mountpoint).await {
        Ok(h) => h,
        Err(e) => {
            server_handle.abort();
            return Err(e);
        }
    };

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
    let umount_res = unmount_nfs(&mountpoint, &mount_handle).await;
    server_handle.abort();
    umount_res?;

    eprintln!("gh-mount: unmounted cleanly.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mount_options_use_platform_specific_flags() {
        let mac = macos_mount_options(20490);
        assert!(mac.contains("rdonly,nolocks,vers=3,tcp"));
        assert!(mac.contains("port=20490,mountport=20490"));
        assert!(mac.contains("timeo=100,retrans=3,dumbtimer,"));

        let linux = linux_mount_options(20490);
        assert!(linux.contains("ro,nolock,vers=3,tcp"));
        assert!(!linux.contains("rdonly"));
        assert!(!linux.contains("nolocks"));
        assert!(linux.contains("port=20490,mountport=20490"));
    }

    #[test]
    fn reads_the_port_of_a_mount() {
        let all = "/a from 127.0.0.1:/\n  NFS parameters: vers=3,tcp,port=1,mountport=2,soft\n\
                   /a b from 127.0.0.1:/\n  NFS parameters: vers=3,port=3,mountport=4\n  Status flags: 0x0\n\
                   /c from 127.0.0.1:/\n  NFS parameters: vers=3,port=5\n";
        assert_eq!(mounted_port(all, Path::new("/a")), Some(1));
        assert_eq!(mounted_port(all, Path::new("/a b")), Some(3));
        assert_eq!(mounted_port(all, Path::new("/d")), None);
    }
}
