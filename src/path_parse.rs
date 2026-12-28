use percent_encoding::percent_decode_str;
use std::collections::BTreeMap;

/// Parsed repository directory name from `/<owner>/<spec>`.
/// Examples:
/// - `linux` -> repo = "linux", ref_spec = None
/// - `react@main` -> repo = "react", ref_spec = Some("main")
/// - `react@v19.0.0` -> repo = "react", ref_spec = Some("v19.0.0")
/// - `react@feat%2Ffoo` -> repo = "react", ref_spec = Some("feat/foo")
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoSpec {
    pub repo: String,
    pub ref_spec: Option<String>,
}

/// Returns true for macOS Finder / Spotlight / shell / VCS probe names that should
/// never trigger GitHub API lookups at virtual levels (root, owner, .branches, .tags, .prs).
pub fn is_virtual_noise(name: &str) -> bool {
    if name.is_empty() || name.starts_with("._") || name.contains('\r') || name.contains('\0') {
        return true;
    }
    matches!(
        name,
        ".DS_Store"
            | ".Spotlight-V100"
            | ".Trashes"
            | ".fseventsd"
            | ".TemporaryItems"
            | ".localized"
            | ".metadata_never_index"
            | ".VolumeIcon.icns"
            | ".PKInstallSandboxManager-SystemSoftware"
            | ".git"
            | ".hg"
            | ".svn"
            | ".bzr"
            | ".gitignore"
            | ".ignore"
            | ".rgignore"
            | ".fdignore"
            | "mach_kernel"
            | "Backups.backupdb"
            | "com.apple.timemachine.donotpresent"
    )
}

/// Validate a GitHub username / organization name.
/// Rejects dotfiles, spaces, and invalid characters before making any network call.
pub fn is_valid_owner(name: &str) -> bool {
    if name.is_empty() || name.len() > 39 || is_virtual_noise(name) {
        return false;
    }
    if name.starts_with('-') || name.ends_with('-') || name.starts_with('.') {
        return false;
    }
    name.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Validate a GitHub repository name (without `@ref` suffix).
/// Note: repos like `.github` are valid on GitHub!
pub fn is_valid_repo_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 100 || is_virtual_noise(name) {
        return false;
    }
    if name == "." || name == ".." {
        return false;
    }
    name.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Parse `<repo>` or `<repo>@<ref>` (with percent-decoding for slashed refs like `feat%2Ffoo`).
pub fn parse_repo_spec(raw: &str) -> Option<RepoSpec> {
    if is_virtual_noise(raw) {
        return None;
    }
    if let Some((repo, encoded_ref)) = raw.split_once('@') {
        if !is_valid_repo_name(repo) || encoded_ref.is_empty() {
            return None;
        }
        let decoded = percent_decode_str(encoded_ref).decode_utf8().ok()?;
        let ref_str = decoded.trim_matches('/');
        if ref_str.is_empty() || ref_str.contains("..") || ref_str.contains('\0') {
            return None;
        }
        Some(RepoSpec {
            repo: repo.to_string(),
            ref_spec: Some(ref_str.to_string()),
        })
    } else {
        if !is_valid_repo_name(raw) {
            return None;
        }
        Some(RepoSpec {
            repo: raw.to_string(),
            ref_spec: None,
        })
    }
}

/// Entry produced when grouping slash-separated git ref names (e.g. `main`, `feat/foo`, `feat/bar`)
/// into a directory hierarchy at a given prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefDirEntry {
    /// Complete ref (leaf directory representing a repo checkout at this ref).
    Leaf {
        /// Directory entry name (segment after prefix).
        segment: String,
        /// Full ref name (e.g. `feat/foo`).
        full_ref: String,
    },
    /// Intermediate prefix directory containing nested refs (e.g. `feat` -> `feat/foo`).
    Prefix {
        /// Directory entry name (segment after prefix).
        segment: String,
        /// Full prefix path without trailing slash (e.g. `feat` or `release/2026`).
        full_prefix: String,
    },
}

/// Group a flat list of ref names into immediate children under `prefix` ("" for root).
/// Deterministic BTreeMap ordering.
pub fn group_refs_under_prefix<'a, I>(refs: I, prefix: &str) -> Vec<RefDirEntry>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut entries: BTreeMap<String, RefDirEntry> = BTreeMap::new();
    let expected_prefix = if prefix.is_empty() {
        String::new()
    } else {
        format!("{prefix}/")
    };

    for full in refs {
        let rest = if expected_prefix.is_empty() {
            full
        } else {
            match full.strip_prefix(&expected_prefix) {
                Some(r) => r,
                None => continue,
            }
        };
        if rest.is_empty() {
            continue;
        }
        if let Some((seg, _tail)) = rest.split_once('/') {
            if seg.is_empty() {
                continue;
            }
            let full_prefix = if prefix.is_empty() {
                seg.to_string()
            } else {
                format!("{prefix}/{seg}")
            };
            entries.entry(seg.to_string()).or_insert(RefDirEntry::Prefix {
                segment: seg.to_string(),
                full_prefix,
            });
        } else {
            entries.insert(
                rest.to_string(),
                RefDirEntry::Leaf {
                    segment: rest.to_string(),
                    full_ref: full.to_string(),
                },
            );
        }
    }

    entries.into_values().collect()
}

/// Returns true if `s` looks like a full 40-hex-char immutable Git SHA-1.
pub fn is_full_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_owners_and_blocks_macos_noise() {
        assert!(is_valid_owner("torvalds"));
        assert!(is_valid_owner("facebook"));
        assert!(is_valid_owner("rust-lang"));
        assert!(is_valid_owner("a"));
        assert!(!is_valid_owner(""));
        assert!(!is_valid_owner(".DS_Store"));
        assert!(!is_valid_owner("._torvalds"));
        assert!(!is_valid_owner(".Spotlight-V100"));
        assert!(!is_valid_owner(".git"));
        assert!(!is_valid_owner("-bad"));
        assert!(!is_valid_owner("bad-"));
        assert!(!is_valid_owner("has space"));
        assert!(!is_valid_owner(&"a".repeat(40)));
    }

    #[test]
    fn parses_repo_specs_with_branches_tags_shas_and_encoded_slashes() {
        assert_eq!(
            parse_repo_spec("linux"),
            Some(RepoSpec {
                repo: "linux".into(),
                ref_spec: None,
            })
        );
        assert_eq!(
            parse_repo_spec(".github"),
            Some(RepoSpec {
                repo: ".github".into(),
                ref_spec: None,
            })
        );
        assert_eq!(
            parse_repo_spec("react@main"),
            Some(RepoSpec {
                repo: "react".into(),
                ref_spec: Some("main".into()),
            })
        );
        assert_eq!(
            parse_repo_spec("react@v19.0.0"),
            Some(RepoSpec {
                repo: "react".into(),
                ref_spec: Some("v19.0.0".into()),
            })
        );
        assert_eq!(
            parse_repo_spec("react@a1b2c3d"),
            Some(RepoSpec {
                repo: "react".into(),
                ref_spec: Some("a1b2c3d".into()),
            })
        );
        assert_eq!(
            parse_repo_spec("repo@feat%2Ffoo%2Fbar"),
            Some(RepoSpec {
                repo: "repo".into(),
                ref_spec: Some("feat/foo/bar".into()),
            })
        );
        assert_eq!(parse_repo_spec(".DS_Store"), None);
        assert_eq!(parse_repo_spec("._react"), None);
        assert_eq!(parse_repo_spec(".git"), None);
        assert_eq!(parse_repo_spec("react@"), None);
        assert_eq!(parse_repo_spec("react@../etc"), None);
    }

    #[test]
    fn groups_slashed_refs_into_prefix_tree() {
        let refs = vec!["main", "canary", "feat/alpha", "feat/beta/v2", "release/1.0"];
        let top = group_refs_under_prefix(refs.iter().copied(), "");
        assert_eq!(
            top,
            vec![
                RefDirEntry::Leaf {
                    segment: "canary".into(),
                    full_ref: "canary".into(),
                },
                RefDirEntry::Prefix {
                    segment: "feat".into(),
                    full_prefix: "feat".into(),
                },
                RefDirEntry::Leaf {
                    segment: "main".into(),
                    full_ref: "main".into(),
                },
                RefDirEntry::Prefix {
                    segment: "release".into(),
                    full_prefix: "release".into(),
                },
            ]
        );

        let under_feat = group_refs_under_prefix(refs.iter().copied(), "feat");
        assert_eq!(
            under_feat,
            vec![
                RefDirEntry::Leaf {
                    segment: "alpha".into(),
                    full_ref: "feat/alpha".into(),
                },
                RefDirEntry::Prefix {
                    segment: "beta".into(),
                    full_prefix: "feat/beta".into(),
                },
            ]
        );

        let under_feat_beta = group_refs_under_prefix(refs.iter().copied(), "feat/beta");
        assert_eq!(
            under_feat_beta,
            vec![RefDirEntry::Leaf {
                segment: "v2".into(),
                full_ref: "feat/beta/v2".into(),
            }]
        );
    }
}
