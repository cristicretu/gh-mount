<img src=".github/header.webp" alt="gh-mount. Open any GitHub repo like a folder." width="100%">

# gh-mount

Mount GitHub repositories on macOS and Linux as a local read-only filesystem without cloning.

Website: https://gh-mount.crisemcr.workers.dev

`gh-mount` runs a localhost NFSv3 server (`127.0.0.1`) and mounts it via the OS built-in NFS client (`/sbin/mount_nfs` on macOS, `mount -t nfs` on Linux). No FUSE, no kernel extensions, and no cloning required.

## Install

macOS & Linux (Homebrew):

```bash
brew install cristicretu/tap/gh-mount
```

macOS & Linux (static release binary):

```bash
curl -fsSL https://raw.githubusercontent.com/cristicretu/gh-mount/main/install.sh | sh
```

From source:

```bash
cargo install --git https://github.com/cristicretu/gh-mount
```

Agent skill (Claude Code, Codex, Cursor, Antigravity):

```bash
npx skills add cristicretu/gh-mount
```

## Quick start

```bash
gh-mount ~/gh
```

Or run persistently across reboots with Homebrew services:

```bash
brew services start gh-mount
```

In another terminal:

```bash
ls ~/gh/torvalds/linux
head -n 15 ~/gh/torvalds/linux/README
head -n 15 ~/gh/facebook/react@main/package.json
ls ~/gh/facebook/react/.branches
rg "export function createElement" ~/gh/facebook/react/packages/react/src
diff -u ~/gh/facebook/react@v18.3.1/packages/react/package.json \
        ~/gh/facebook/react@v19.0.0/packages/react/package.json
```

Press `Ctrl+C` (or send `SIGTERM`) to unmount cleanly.

## Virtual paths

| Path | Resolves to |
| :--- | :--- |
| `~/gh/<owner>/<repo>` | Default branch (`HEAD`) |
| `~/gh/<owner>/<repo>@<branch>` | Branch (`@main`, `@canary`, or URL-encoded slashes `@feat%2Ffoo`) |
| `~/gh/<owner>/<repo>@<tag>` | Tag (`@v19.0.0`) |
| `~/gh/<owner>/<repo>@<sha>` | Commit SHA (short unambiguous or full 40-char) |
| `~/gh/<owner>/<repo>/.branches/<name>` | Live branch directory (slashed branches expand into nested directories) |
| `~/gh/<owner>/<repo>/.tags/<name>` | Live tag directory |
| `~/gh/<owner>/<repo>/.prs/<number>` | Head commit tree of a pull request (open, closed, or fork PR) |

Regular files preserve GitHub sizes and executable bits (`0644` vs `0755`), symlinks resolve via `readlink`, and git submodules appear as empty directories.

## Authentication and caching

Auth token lookup order:

1. `--token` / `GH_MOUNT_TOKEN`
2. `GITHUB_TOKEN`
3. `GH_TOKEN`
4. `gh auth token`
5. Unauthenticated fallback (60 API req/hr; raw file CDN remains available for public repos)

Caching and performance:

- Startup connection pre-warming opens HTTP/2 TLS sockets to `api.github.com` and `raw.githubusercontent.com` in parallel while mounting.
- Depth 0-1 directories fetch lazily per tree SHA (`GET /repos/{owner}/{repo}/git/trees/{sha}`) so huge repositories (`torvalds/linux`) stay instant; depth >= 2 directories hydrate nested subtrees in a single `?recursive=1` call (falling back to non-recursive if truncated).
- File contents stream from `raw.githubusercontent.com` by immutable commit SHA (falling back to the Git Blobs API for private repositories and fork PR commits), with adaptive HTTP/2 sibling/subtree read-ahead on multi-file and deep-directory reads.
- Immutable trees and blobs are cached by SHA in 16-shard in-memory LRU caches and persisted asynchronously off the critical path under `~/.cache/gh-mount` (disable with `--no-disk-cache`).
- Concurrent NFS requests for the same tree or blob coalesce into a single HTTP request.

## CLI options

```text
gh-mount [OPTIONS] <MOUNTPOINT>

Options:
      --token <TOKEN>          GitHub token [env: GH_MOUNT_TOKEN]
      --cache-dir <CACHE_DIR>  Disk cache path [default: ~/.cache/gh-mount]
      --no-disk-cache          Disable on-disk cache
      --cache-mb <CACHE_MB>    In-memory blob LRU budget in MiB [default: 256]
      --ttl <TTL>              TTL in seconds for mutable refs and listings [default: 60]
      --port <PORT>            Localhost TCP port (0 = ephemeral) [default: 0]
      --no-mount               Start NFSv3 server without calling mount_nfs
  -v, --verbose                Enable debug logs
```

## Platform notes

- **macOS:** Uses built-in `/sbin/mount_nfs` with zero root privileges, no macFUSE, and no SIP changes. The first time an app (Terminal, Ghostty, iTerm2, VS Code, etc.) reads inside `~/gh`, macOS may prompt to allow **Files & Folders -> Network Volumes** access for that app.
- **Linux:** Uses the built-in kernel NFSv3 client (`mount -t nfs -o ro,nolock,vers=3,tcp,...`) with no FUSE required. Requires `nfs-common` (`sudo apt install nfs-common`) or `nfs-utils` (`sudo dnf/pacman -S nfs-utils`). `gh-mount` automatically invokes `sudo mount` / `sudo umount` when not run as root (or run `sudo -E gh-mount ~/gh` directly).

## Measured timings (Apple Silicon, macOS)

Median over 5 interleaved runs against live GitHub with an empty cache:

| Operation | Cold | Warm |
| :--- | ---: | ---: |
| `torvalds/linux` root `ls` + `README` read (6,034 B) | 332.2 ms | 0.22 ms |
| `torvalds/linux/Documentation` `readdirplus` (89 entries) | 295.2 ms | 0.16 ms |
| `facebook/react/packages/react/src` 8-thread recursive grep (64 files, 5 dirs) | 1,226.8 ms | 7.7 ms |
| `facebook/react/packages/react/src` single-thread recursive grep (64 files, 5 dirs) | 1,553.2 ms | 11.2 ms |

Disk cache used across both `torvalds/linux` and `facebook/react` combined: `~544 KB` (`0 MB` cloned).

## Tests

```bash
cargo test
```

## Curly Stack

gh-mount is one of the five small dev tools in [Curly Stack](https://stack.cretu.dev). These are the others:

<a href="https://github.com/cristicretu/wt-host"><img src="https://raw.githubusercontent.com/cristicretu/wt-host/main/.github/figure.webp" alt="wt-host" width="150"></a>
<a href="https://github.com/cristicretu/npm-mount"><img src="https://raw.githubusercontent.com/cristicretu/npm-mount/main/.github/figure.webp" alt="npm-mount" width="150"></a>
<a href="https://github.com/cristicretu/tab-fs"><img src="https://raw.githubusercontent.com/cristicretu/tab-fs/main/.github/figure.webp" alt="tab-fs" width="150"></a>
<a href="https://github.com/cristicretu/p2p-localhost"><img src="https://raw.githubusercontent.com/cristicretu/p2p-localhost/main/.github/figure.webp" alt="p2p-localhost" width="150"></a>

To install all five:

```bash
curl -fsSL https://stack.cretu.dev/install.sh | sh
```

## License

MIT
