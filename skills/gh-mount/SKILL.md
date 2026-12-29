---
name: gh-mount
description: Read, search, and diff any GitHub repository, branch, tag, commit, or pull request as local files under ~/gh without cloning or using GitHub MCP tools. Use when inspecting upstream libraries, comparing releases, reviewing external PRs, or searching across remote repositories.
---

# gh-mount

Use `gh-mount` to read, grep, and diff remote GitHub repositories directly on the local filesystem without running `git clone` or paginating GitHub API JSON.

## Setup check

Verify whether `~/gh` is already mounted:

```bash
mount | grep -q " on $HOME/gh " || gh-mount ~/gh &
```

If `gh-mount` is not installed yet (macOS & Linux):

```bash
brew install cristicretu/tap/gh-mount
# or static binary:
curl -fsSL https://raw.githubusercontent.com/cristicretu/gh-mount/main/install.sh | sh
```

## Path grammar

| Path | Target |
| :--- | :--- |
| `~/gh/<owner>/<repo>` | Default branch (`HEAD`) |
| `~/gh/<owner>/<repo>@<branch>` | Branch (`@main`, `@canary`, `@feat%2Ffoo` for slashed names) |
| `~/gh/<owner>/<repo>@<tag>` | Tag (`@v19.0.0`) |
| `~/gh/<owner>/<repo>@<sha>` | Commit SHA (short unambiguous or full 40-char) |
| `~/gh/<owner>/<repo>/.branches/<name>` | Live branch directory (slashed branches expand into nested directories) |
| `~/gh/<owner>/<repo>/.tags/<name>` | Live tag directory |
| `~/gh/<owner>/<repo>/.prs/<number>` | Head commit tree of a pull request (including fork PRs) |

## Preferred workflow

1. **Read upstream source directly** using native file tools (`Read`, `rg`, `head`, `diff`) instead of cloning into `/tmp`.
2. **Scope `rg` to a subdirectory** on huge repositories (`torvalds/linux`, `chromium/chromium`) rather than grepping the repo root:
   ```bash
   rg "export function createElement" ~/gh/facebook/react/packages/react/src
   ```
3. **Diff versions or pull requests** without touching local git state:
   ```bash
   diff -u ~/gh/facebook/react@v18.3.1/packages/react/package.json \
           ~/gh/facebook/react@v19.0.0/packages/react/package.json
   diff -ru ~/gh/owner/repo/src ~/gh/owner/repo/.prs/1234/src
   ```
4. **Private repositories:** `gh-mount` automatically reads `GITHUB_TOKEN`, `GH_TOKEN`, or `gh auth token`.
5. **Read-only:** All mounted paths are read-only; never attempt to write or create files under `~/gh`.
