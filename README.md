# gh-mount

Mount GitHub repositories on macOS as a local read-only filesystem without cloning.

`gh-mount` runs a localhost NFSv3 server (`127.0.0.1`) and mounts it with macOS's built-in `/sbin/mount_nfs`. No kernel extensions, no macFUSE, no SIP changes, and no root privileges are required.

## Quick start

```bash
cargo build --release
./target/release/gh-mount ~/gh
```

In another terminal:

```bash
ls ~/gh/torvalds/linux
head -n 15 ~/gh/torvalds/linux/README
head -n 15 ~/gh/facebook/react@main/package.json
ls ~/gh/facebook/react/.branches
rg "export function createElement" ~/gh/facebook/react/packages/react/src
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

Caching:

- Directories are fetched lazily per tree SHA (`GET /repos/{owner}/{repo}/git/trees/{sha}`) instead of recursively dumping huge repositories.
- File contents are fetched from `raw.githubusercontent.com` by immutable commit SHA, falling back to the Git Blobs API for private repositories and fork PR commits.
- Immutable trees and blobs are cached by SHA in an in-memory byte-budgeted LRU cache and on disk under `~/.cache/gh-mount` (disable with `--no-disk-cache`).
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

## macOS permission note

macOS classifies NFS mounts as Network Volumes. The first time an app (Terminal, Ghostty, iTerm2, VS Code, etc.) reads a file inside `~/gh`, macOS may prompt to allow **Files & Folders -> Network Volumes** access for that app.

## Measured timings (Apple Silicon, macOS)

Measured against live GitHub over a mounted localhost NFSv3 instance with an empty disk cache:

| Operation | Cold | Warm |
| :--- | ---: | ---: |
| `torvalds/linux` root `readdirplus` (45 entries) | ~450 ms | 0.55 ms |
| `torvalds/linux/Documentation` `readdirplus` (89 entries) | 438.7 ms | 0.70 ms |
| `torvalds/linux/README` read (6,034 B) | 356.3 ms | 0.11 ms |
| `facebook/react@main/package.json` read (8,647 B) | 369.8 ms | 0.13 ms |
| `facebook/react/.branches` listing (39 branches) | 523.3 ms | 0.7 ms |
| `facebook/react/packages/react/src` recursive grep (warm) | — | 11.21 ms |

Total disk cache used across all tests above (both `torvalds/linux` and `facebook/react` combined): `756 KB` (`0 MB` cloned).

## Tests

```bash
cargo test
```
