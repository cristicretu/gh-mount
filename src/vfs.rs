use crate::cache::CachedTreeEntry;
use crate::github::{BackendError, RepoBackend, ResolvedRepo};
use crate::path_parse::{
    RefDirEntry, group_refs_under_prefix, is_valid_owner, is_virtual_noise, parse_repo_spec,
};
use async_trait::async_trait;
use dashmap::DashMap;
use nfsserve::nfs::{
    fattr3, fileid3, filename3, ftype3, nfspath3, nfsstat3, nfstime3, sattr3, specdata3,
};
use nfsserve::vfs::{DirEntry, NFSFileSystem, ReadDirResult, VFSCapabilities};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::OnceCell;
use tracing::debug;

const ROOT_ID: fileid3 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VirtualRefKind {
    Branches,
    Tags,
    Prs,
}

#[derive(Debug, Clone)]
struct ResolvedRootInfo {
    canon_owner: String,
    canon_repo: String,
    commit_sha: String,
}

enum NodeKind {
    Root,
    Owner {
        owner: String,
    },
    /// Repository root directory (either eagerly resolved on direct lookup or lazily
    /// resolved on first `lookup`/`readdir` when enumerated from owner repos / .branches / .tags).
    RepoRoot {
        owner: String,
        repo: String,
        ref_spec: Option<String>,
        expose_meta: bool,
        resolved: OnceCell<ResolvedRootInfo>,
    },
    /// PR head checkout under `.prs/<number>`. Resolved lazily on first `lookup`/`readdir`.
    PrRoot {
        canon_owner: String,
        canon_repo: String,
        number: u64,
        resolved: OnceCell<ResolvedRootInfo>,
    },
    RepoDir {
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        tree_sha: String,
        rel_path: String,
    },
    RepoFile {
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        blob_sha: String,
        rel_path: String,
        size: AtomicU64,
        executable: bool,
    },
    RepoSymlink {
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        blob_sha: String,
        rel_path: String,
        size: u64,
    },
    SubmoduleDir,
    VirtualRefsRoot {
        canon_owner: String,
        canon_repo: String,
        kind: VirtualRefKind,
    },
    VirtualRefPrefix {
        canon_owner: String,
        canon_repo: String,
        kind: VirtualRefKind,
        prefix: String,
    },
}

struct Node {
    id: fileid3,
    parent: fileid3,
    kind: NodeKind,
}

pub struct GitHubVfs {
    backend: Arc<dyn RepoBackend>,
    next_id: AtomicU64,
    nodes: DashMap<fileid3, Arc<Node>>,
    /// Deterministic `(parent_id, child_name) -> child_id` table.
    children: DashMap<(fileid3, String), fileid3>,
    /// Tracked owners visited since mount (shown by `ls ~/gh`).
    known_owners: DashMap<String, ()>,
    /// Tracked explicit entries visited under each owner (e.g. `react@main`).
    known_owner_entries: DashMap<String, DashMap<String, ()>>,
    uid: u32,
    gid: u32,
    mount_time: nfstime3,
}

impl GitHubVfs {
    pub fn new(backend: Arc<dyn RepoBackend>) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let mount_time = nfstime3 {
            seconds: now.as_secs() as u32,
            nseconds: now.subsec_nanos(),
        };
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        let nodes = DashMap::new();
        nodes.insert(
            ROOT_ID,
            Arc::new(Node {
                id: ROOT_ID,
                parent: ROOT_ID,
                kind: NodeKind::Root,
            }),
        );

        Self {
            backend,
            next_id: AtomicU64::new(ROOT_ID + 1),
            nodes,
            children: DashMap::new(),
            known_owners: DashMap::new(),
            known_owner_entries: DashMap::new(),
            uid,
            gid,
            mount_time,
        }
    }

    fn alloc_id(&self) -> fileid3 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn get_node(&self, id: fileid3) -> Result<Arc<Node>, nfsstat3> {
        self.nodes
            .get(&id)
            .map(|r| r.value().clone())
            .ok_or(nfsstat3::NFS3ERR_NOENT)
    }

    fn get_or_insert_child<F>(&self, parent: fileid3, name: &str, make_kind: F) -> fileid3
    where
        F: FnOnce() -> NodeKind,
    {
        let key = (parent, name.to_string());
        if let Some(existing) = self.children.get(&key) {
            return *existing.value();
        }
        let mut created_id = None;
        let id = *self.children.entry(key).or_insert_with(|| {
            let new_id = self.alloc_id();
            let node = Arc::new(Node {
                id: new_id,
                parent,
                kind: make_kind(),
            });
            self.nodes.insert(new_id, node);
            created_id = Some(new_id);
            new_id
        });
        id
    }

    fn node_attr(&self, node: &Node) -> fattr3 {
        let (ftype, mode, nlink, size) = match &node.kind {
            NodeKind::Root
            | NodeKind::Owner { .. }
            | NodeKind::RepoRoot { .. }
            | NodeKind::PrRoot { .. }
            | NodeKind::RepoDir { .. }
            | NodeKind::SubmoduleDir
            | NodeKind::VirtualRefsRoot { .. }
            | NodeKind::VirtualRefPrefix { .. } => (ftype3::NF3DIR, 0o755, 2, 4096),
            NodeKind::RepoFile {
                size, executable, ..
            } => {
                let mode = if *executable { 0o755 } else { 0o644 };
                (ftype3::NF3REG, mode, 1, size.load(Ordering::Relaxed))
            }
            NodeKind::RepoSymlink { size, .. } => (ftype3::NF3LNK, 0o777, 1, *size),
        };

        fattr3 {
            ftype,
            mode,
            nlink,
            uid: self.uid,
            gid: self.gid,
            size,
            used: size,
            rdev: specdata3 {
                specdata1: 0,
                specdata2: 0,
            },
            fsid: 1,
            fileid: node.id,
            atime: self.mount_time,
            mtime: self.mount_time,
            ctime: self.mount_time,
        }
    }

    fn map_err(err: BackendError) -> nfsstat3 {
        match err {
            BackendError::NotFound(_) => nfsstat3::NFS3ERR_NOENT,
            BackendError::Unauthorized(_) => nfsstat3::NFS3ERR_ACCES,
            BackendError::RateLimited | BackendError::Io(_) => nfsstat3::NFS3ERR_IO,
        }
    }

    async fn ensure_repo_root_resolved(
        &self,
        owner: &str,
        repo: &str,
        ref_spec: Option<&str>,
        cell: &OnceCell<ResolvedRootInfo>,
    ) -> Result<ResolvedRootInfo, nfsstat3> {
        let info = cell
            .get_or_try_init(|| async {
                let resolved = self
                    .backend
                    .resolve_repo_root(owner, repo, ref_spec)
                    .await
                    .map_err(Self::map_err)?;
                Ok::<ResolvedRootInfo, nfsstat3>(ResolvedRootInfo {
                    canon_owner: resolved.canon_owner,
                    canon_repo: resolved.canon_repo,
                    commit_sha: resolved.commit_sha,
                })
            })
            .await?;
        Ok(info.clone())
    }

    async fn ensure_pr_root_resolved(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        number: u64,
        cell: &OnceCell<ResolvedRootInfo>,
    ) -> Result<ResolvedRootInfo, nfsstat3> {
        let info = cell
            .get_or_try_init(|| async {
                let pr = self
                    .backend
                    .resolve_pr(canon_owner, canon_repo, number)
                    .await
                    .map_err(Self::map_err)?;
                // Try base repo first (GitHub mirrors PR head commits in base repo),
                // falling back to head fork repo if needed.
                let resolved = match self
                    .backend
                    .resolve_repo_root(canon_owner, canon_repo, Some(&pr.head_sha))
                    .await
                {
                    Ok(r) => r,
                    Err(_) => self
                        .backend
                        .resolve_repo_root(&pr.head_owner, &pr.head_repo, Some(&pr.head_sha))
                        .await
                        .map_err(Self::map_err)?,
                };
                Ok::<ResolvedRootInfo, nfsstat3>(ResolvedRootInfo {
                    canon_owner: resolved.canon_owner,
                    canon_repo: resolved.canon_repo,
                    commit_sha: resolved.commit_sha,
                })
            })
            .await?;
        Ok(info.clone())
    }

    fn make_tree_child_kind(
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        parent_rel_path: &str,
        entry: &CachedTreeEntry,
    ) -> NodeKind {
        let rel_path = if parent_rel_path.is_empty() {
            entry.path.clone()
        } else {
            format!("{parent_rel_path}/{}", entry.path)
        };
        match (entry.kind.as_str(), entry.mode.as_str()) {
            ("tree", _) => NodeKind::RepoDir {
                canon_owner: canon_owner.to_string(),
                canon_repo: canon_repo.to_string(),
                commit_sha: commit_sha.to_string(),
                tree_sha: entry.sha.clone(),
                rel_path,
            },
            ("blob", "120000") => NodeKind::RepoSymlink {
                canon_owner: canon_owner.to_string(),
                canon_repo: canon_repo.to_string(),
                commit_sha: commit_sha.to_string(),
                blob_sha: entry.sha.clone(),
                rel_path,
                size: entry.size.unwrap_or(0),
            },
            ("blob", mode) => NodeKind::RepoFile {
                canon_owner: canon_owner.to_string(),
                canon_repo: canon_repo.to_string(),
                commit_sha: commit_sha.to_string(),
                blob_sha: entry.sha.clone(),
                rel_path,
                size: AtomicU64::new(entry.size.unwrap_or(0)),
                executable: mode == "100755",
            },
            ("commit", _) => NodeKind::SubmoduleDir,
            _ => NodeKind::RepoFile {
                canon_owner: canon_owner.to_string(),
                canon_repo: canon_repo.to_string(),
                commit_sha: commit_sha.to_string(),
                blob_sha: entry.sha.clone(),
                rel_path,
                size: AtomicU64::new(entry.size.unwrap_or(0)),
                executable: false,
            },
        }
    }

    async fn lookup_in_tree(
        &self,
        dirid: fileid3,
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        tree_sha: &str,
        parent_rel_path: &str,
        name: &str,
        expose_meta: bool,
    ) -> Result<fileid3, nfsstat3> {
        if expose_meta {
            let meta_kind = match name {
                ".branches" => Some(VirtualRefKind::Branches),
                ".tags" => Some(VirtualRefKind::Tags),
                ".prs" => Some(VirtualRefKind::Prs),
                _ => None,
            };
            if let Some(kind) = meta_kind {
                return Ok(self.get_or_insert_child(dirid, name, || {
                    NodeKind::VirtualRefsRoot {
                        canon_owner: canon_owner.to_string(),
                        canon_repo: canon_repo.to_string(),
                        kind,
                    }
                }));
            }
        }

        let entries = self
            .backend
            .get_tree(canon_owner, canon_repo, tree_sha)
            .await
            .map_err(Self::map_err)?;

        // Entries are sorted alphabetically by `path`, so binary search is O(log N).
        let idx = entries
            .binary_search_by(|e| e.path.as_str().cmp(name))
            .map_err(|_| nfsstat3::NFS3ERR_NOENT)?;
        let entry = &entries[idx];

        let child_id = self.get_or_insert_child(dirid, name, || {
            Self::make_tree_child_kind(canon_owner, canon_repo, commit_sha, parent_rel_path, entry)
        });
        Ok(child_id)
    }

    async fn readdir_tree(
        &self,
        dirid: fileid3,
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        tree_sha: &str,
        parent_rel_path: &str,
        expose_meta: bool,
    ) -> Result<Vec<DirEntry>, nfsstat3> {
        let entries = self
            .backend
            .get_tree(canon_owner, canon_repo, tree_sha)
            .await
            .map_err(Self::map_err)?;

        let mut out = Vec::with_capacity(entries.len() + if expose_meta { 3 } else { 0 });

        if expose_meta {
            for (meta_name, kind) in [
                (".branches", VirtualRefKind::Branches),
                (".prs", VirtualRefKind::Prs),
                (".tags", VirtualRefKind::Tags),
            ] {
                let id = self.get_or_insert_child(dirid, meta_name, || {
                    NodeKind::VirtualRefsRoot {
                        canon_owner: canon_owner.to_string(),
                        canon_repo: canon_repo.to_string(),
                        kind,
                    }
                });
                let node = self.get_node(id)?;
                out.push(DirEntry {
                    fileid: id,
                    name: filename3::from(meta_name.as_bytes()),
                    attr: self.node_attr(&node),
                });
            }
        }

        for entry in entries.iter() {
            if expose_meta && matches!(entry.path.as_str(), ".branches" | ".tags" | ".prs") {
                continue;
            }
            let id = self.get_or_insert_child(dirid, &entry.path, || {
                Self::make_tree_child_kind(
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    parent_rel_path,
                    entry,
                )
            });
            let node = self.get_node(id)?;
            out.push(DirEntry {
                fileid: id,
                name: filename3::from(entry.path.as_bytes()),
                attr: self.node_attr(&node),
            });
        }

        Ok(out)
    }

    async fn lookup_virtual_ref(
        &self,
        dirid: fileid3,
        canon_owner: &str,
        canon_repo: &str,
        kind: VirtualRefKind,
        prefix: &str,
        name: &str,
    ) -> Result<fileid3, nfsstat3> {
        if is_virtual_noise(name) {
            return Err(nfsstat3::NFS3ERR_NOENT);
        }
        match kind {
            VirtualRefKind::Prs => {
                if !prefix.is_empty() {
                    return Err(nfsstat3::NFS3ERR_NOENT);
                }
                let number: u64 = name.parse().map_err(|_| nfsstat3::NFS3ERR_NOENT)?;
                if number == 0 {
                    return Err(nfsstat3::NFS3ERR_NOENT);
                }
                // Validate the PR exists right away so invalid PR numbers return ENOENT.
                let pr = self
                    .backend
                    .resolve_pr(canon_owner, canon_repo, number)
                    .await
                    .map_err(Self::map_err)?;
                let resolved = match self
                    .backend
                    .resolve_repo_root(canon_owner, canon_repo, Some(&pr.head_sha))
                    .await
                {
                    Ok(r) => r,
                    Err(_) => self
                        .backend
                        .resolve_repo_root(&pr.head_owner, &pr.head_repo, Some(&pr.head_sha))
                        .await
                        .map_err(Self::map_err)?,
                };
                let cell = OnceCell::new();
                let _ = cell.set(ResolvedRootInfo {
                    canon_owner: resolved.canon_owner,
                    canon_repo: resolved.canon_repo,
                    commit_sha: resolved.commit_sha,
                });
                let id = self.get_or_insert_child(dirid, name, || NodeKind::PrRoot {
                    canon_owner: canon_owner.to_string(),
                    canon_repo: canon_repo.to_string(),
                    number,
                    resolved: cell,
                });
                Ok(id)
            }
            VirtualRefKind::Branches | VirtualRefKind::Tags => {
                let candidate = if prefix.is_empty() {
                    name.to_string()
                } else {
                    format!("{prefix}/{name}")
                };

                // Query matching refs first to distinguish exact ref vs intermediate prefix dir.
                let matched = match kind {
                    VirtualRefKind::Branches => {
                        self.backend
                            .lookup_branch_prefix(canon_owner, canon_repo, &candidate)
                            .await
                    }
                    VirtualRefKind::Tags => {
                        self.backend
                            .lookup_tag_prefix(canon_owner, canon_repo, &candidate)
                            .await
                    }
                    VirtualRefKind::Prs => unreachable!(),
                }
                .map_err(Self::map_err)?;

                let exact = matched.iter().any(|r| r == &candidate);
                let has_children = matched
                    .iter()
                    .any(|r| r.len() > candidate.len() && r.starts_with(&format!("{candidate}/")));

                if exact {
                    let id = self.get_or_insert_child(dirid, name, || NodeKind::RepoRoot {
                        owner: canon_owner.to_string(),
                        repo: canon_repo.to_string(),
                        ref_spec: Some(candidate.clone()),
                        expose_meta: false,
                        resolved: OnceCell::new(),
                    });
                    Ok(id)
                } else if has_children {
                    let id = self.get_or_insert_child(dirid, name, || {
                        NodeKind::VirtualRefPrefix {
                            canon_owner: canon_owner.to_string(),
                            canon_repo: canon_repo.to_string(),
                            kind,
                            prefix: candidate.clone(),
                        }
                    });
                    Ok(id)
                } else {
                    Err(nfsstat3::NFS3ERR_NOENT)
                }
            }
        }
    }

    async fn readdir_virtual_refs(
        &self,
        dirid: fileid3,
        canon_owner: &str,
        canon_repo: &str,
        kind: VirtualRefKind,
        prefix: &str,
    ) -> Result<Vec<DirEntry>, nfsstat3> {
        let mut out = Vec::new();
        match kind {
            VirtualRefKind::Prs => {
                let prs = self
                    .backend
                    .list_open_prs(canon_owner, canon_repo)
                    .await
                    .map_err(Self::map_err)?;
                for number in prs {
                    let name = number.to_string();
                    let id = self.get_or_insert_child(dirid, &name, || NodeKind::PrRoot {
                        canon_owner: canon_owner.to_string(),
                        canon_repo: canon_repo.to_string(),
                        number,
                        resolved: OnceCell::new(),
                    });
                    let node = self.get_node(id)?;
                    out.push(DirEntry {
                        fileid: id,
                        name: filename3::from(name.as_bytes()),
                        attr: self.node_attr(&node),
                    });
                }
            }
            VirtualRefKind::Branches | VirtualRefKind::Tags => {
                let refs = if prefix.is_empty() {
                    match kind {
                        VirtualRefKind::Branches => {
                            self.backend.list_branches(canon_owner, canon_repo).await
                        }
                        VirtualRefKind::Tags => {
                            self.backend.list_tags(canon_owner, canon_repo).await
                        }
                        VirtualRefKind::Prs => unreachable!(),
                    }
                } else {
                    match kind {
                        VirtualRefKind::Branches => {
                            self.backend
                                .lookup_branch_prefix(canon_owner, canon_repo, prefix)
                                .await
                        }
                        VirtualRefKind::Tags => {
                            self.backend
                                .lookup_tag_prefix(canon_owner, canon_repo, prefix)
                                .await
                        }
                        VirtualRefKind::Prs => unreachable!(),
                    }
                }
                .map_err(Self::map_err)?;

                let grouped = group_refs_under_prefix(refs.iter().map(|s| s.as_str()), prefix);
                for entry in grouped {
                    match entry {
                        RefDirEntry::Leaf { segment, full_ref } => {
                            let id =
                                self.get_or_insert_child(dirid, &segment, || NodeKind::RepoRoot {
                                    owner: canon_owner.to_string(),
                                    repo: canon_repo.to_string(),
                                    ref_spec: Some(full_ref.clone()),
                                    expose_meta: false,
                                    resolved: OnceCell::new(),
                                });
                            let node = self.get_node(id)?;
                            out.push(DirEntry {
                                fileid: id,
                                name: filename3::from(segment.as_bytes()),
                                attr: self.node_attr(&node),
                            });
                        }
                        RefDirEntry::Prefix {
                            segment,
                            full_prefix,
                        } => {
                            let id = self.get_or_insert_child(dirid, &segment, || {
                                NodeKind::VirtualRefPrefix {
                                    canon_owner: canon_owner.to_string(),
                                    canon_repo: canon_repo.to_string(),
                                    kind,
                                    prefix: full_prefix.clone(),
                                }
                            });
                            let node = self.get_node(id)?;
                            out.push(DirEntry {
                                fileid: id,
                                name: filename3::from(segment.as_bytes()),
                                attr: self.node_attr(&node),
                            });
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    fn record_owner_entry(&self, owner: &str, name: &str) {
        self.known_owners.insert(owner.to_string(), ());
        self.known_owner_entries
            .entry(owner.to_string())
            .or_default()
            .insert(name.to_string(), ());
    }
}

fn paginate_entries(
    all: Vec<DirEntry>,
    start_after: fileid3,
    max_entries: usize,
) -> ReadDirResult {
    let start_idx = if start_after == 0 {
        0
    } else {
        match all.iter().position(|e| e.fileid == start_after) {
            Some(pos) => pos + 1,
            None => {
                return ReadDirResult {
                    entries: Vec::new(),
                    end: true,
                };
            }
        }
    };

    if start_idx >= all.len() {
        return ReadDirResult {
            entries: Vec::new(),
            end: true,
        };
    }

    let limit = max_entries.max(1);
    let end_idx = (start_idx + limit).min(all.len());
    let end = end_idx >= all.len();
    let entries = all.into_iter().skip(start_idx).take(limit).collect();

    ReadDirResult { entries, end }
}

#[async_trait]
impl NFSFileSystem for GitHubVfs {
    fn capabilities(&self) -> VFSCapabilities {
        VFSCapabilities::ReadOnly
    }

    fn root_dir(&self) -> fileid3 {
        ROOT_ID
    }

    async fn lookup(&self, dirid: fileid3, filename: &filename3) -> Result<fileid3, nfsstat3> {
        let name = std::str::from_utf8(filename.as_ref()).map_err(|_| nfsstat3::NFS3ERR_NOENT)?;
        let parent_node = self.get_node(dirid)?;

        if name == "." {
            return Ok(dirid);
        }
        if name == ".." {
            return Ok(parent_node.parent);
        }

        // Fast O(1) cache hit for already-materialized children.
        if let Some(existing) = self.children.get(&(dirid, name.to_string())) {
            return Ok(*existing.value());
        }

        debug!("lookup(dir={dirid}, name={name:?})");

        match &parent_node.kind {
            NodeKind::Root => {
                if !is_valid_owner(name) {
                    return Err(nfsstat3::NFS3ERR_NOENT);
                }
                self.known_owners.insert(name.to_string(), ());
                let id = self.get_or_insert_child(dirid, name, || NodeKind::Owner {
                    owner: name.to_string(),
                });
                Ok(id)
            }
            NodeKind::Owner { owner } => {
                let spec = parse_repo_spec(name).ok_or(nfsstat3::NFS3ERR_NOENT)?;
                // Eagerly resolve repo + ref on direct lookup so nonexistent repos return ENOENT immediately.
                let ResolvedRepo {
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    ..
                } = self
                    .backend
                    .resolve_repo_root(owner, &spec.repo, spec.ref_spec.as_deref())
                    .await
                    .map_err(Self::map_err)?;

                self.record_owner_entry(owner, name);
                let expose_meta = spec.ref_spec.is_none();
                let cell = OnceCell::new();
                let _ = cell.set(ResolvedRootInfo {
                    canon_owner,
                    canon_repo,
                    commit_sha,
                });
                let id = self.get_or_insert_child(dirid, name, || NodeKind::RepoRoot {
                    owner: owner.clone(),
                    repo: spec.repo,
                    ref_spec: spec.ref_spec,
                    expose_meta,
                    resolved: cell,
                });
                Ok(id)
            }
            NodeKind::RepoRoot {
                owner,
                repo,
                ref_spec,
                expose_meta,
                resolved,
            } => {
                let info = self
                    .ensure_repo_root_resolved(owner, repo, ref_spec.as_deref(), resolved)
                    .await?;
                self.lookup_in_tree(
                    dirid,
                    &info.canon_owner,
                    &info.canon_repo,
                    &info.commit_sha,
                    &info.commit_sha,
                    "",
                    name,
                    *expose_meta,
                )
                .await
            }
            NodeKind::PrRoot {
                canon_owner,
                canon_repo,
                number,
                resolved,
            } => {
                let info = self
                    .ensure_pr_root_resolved(canon_owner, canon_repo, *number, resolved)
                    .await?;
                self.lookup_in_tree(
                    dirid,
                    &info.canon_owner,
                    &info.canon_repo,
                    &info.commit_sha,
                    &info.commit_sha,
                    "",
                    name,
                    false,
                )
                .await
            }
            NodeKind::RepoDir {
                canon_owner,
                canon_repo,
                commit_sha,
                tree_sha,
                rel_path,
            } => {
                self.lookup_in_tree(
                    dirid,
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    tree_sha,
                    rel_path,
                    name,
                    false,
                )
                .await
            }
            NodeKind::SubmoduleDir => Err(nfsstat3::NFS3ERR_NOENT),
            NodeKind::VirtualRefsRoot {
                canon_owner,
                canon_repo,
                kind,
            } => {
                self.lookup_virtual_ref(dirid, canon_owner, canon_repo, *kind, "", name)
                    .await
            }
            NodeKind::VirtualRefPrefix {
                canon_owner,
                canon_repo,
                kind,
                prefix,
            } => {
                self.lookup_virtual_ref(dirid, canon_owner, canon_repo, *kind, prefix, name)
                    .await
            }
            NodeKind::RepoFile { .. } | NodeKind::RepoSymlink { .. } => {
                Err(nfsstat3::NFS3ERR_NOTDIR)
            }
        }
    }

    async fn getattr(&self, id: fileid3) -> Result<fattr3, nfsstat3> {
        let node = self.get_node(id)?;
        Ok(self.node_attr(&node))
    }

    async fn setattr(&self, _id: fileid3, _setattr: sattr3) -> Result<fattr3, nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn read(&self, id: fileid3, offset: u64, count: u32) -> Result<(Vec<u8>, bool), nfsstat3> {
        let node = self.get_node(id)?;
        let (canon_owner, canon_repo, commit_sha, blob_sha, rel_path, size_atomic) = match &node.kind
        {
            NodeKind::RepoFile {
                canon_owner,
                canon_repo,
                commit_sha,
                blob_sha,
                rel_path,
                size,
                ..
            } => (
                canon_owner.as_str(),
                canon_repo.as_str(),
                commit_sha.as_str(),
                blob_sha.as_str(),
                rel_path.as_str(),
                size,
            ),
            NodeKind::RepoSymlink { .. } => return Err(nfsstat3::NFS3ERR_INVAL),
            _ => return Err(nfsstat3::NFS3ERR_ISDIR),
        };

        let bytes = self
            .backend
            .get_blob(canon_owner, canon_repo, commit_sha, rel_path, blob_sha)
            .await
            .map_err(Self::map_err)?;

        size_atomic.store(bytes.len() as u64, Ordering::Relaxed);

        let start = offset as usize;
        if start >= bytes.len() {
            return Ok((Vec::new(), true));
        }
        let end = start.saturating_add(count as usize).min(bytes.len());
        let eof = end >= bytes.len();
        Ok((bytes[start..end].to_vec(), eof))
    }

    async fn write(&self, _id: fileid3, _offset: u64, _data: &[u8]) -> Result<fattr3, nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn create(
        &self,
        _dirid: fileid3,
        _filename: &filename3,
        _attr: sattr3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn create_exclusive(
        &self,
        _dirid: fileid3,
        _filename: &filename3,
    ) -> Result<fileid3, nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn mkdir(
        &self,
        _dirid: fileid3,
        _dirname: &filename3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn remove(&self, _dirid: fileid3, _filename: &filename3) -> Result<(), nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn rename(
        &self,
        _from_dirid: fileid3,
        _from_filename: &filename3,
        _to_dirid: fileid3,
        _to_filename: &filename3,
    ) -> Result<(), nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn readdir(
        &self,
        dirid: fileid3,
        start_after: fileid3,
        max_entries: usize,
    ) -> Result<ReadDirResult, nfsstat3> {
        let node = self.get_node(dirid)?;
        debug!("readdir(dir={dirid}, start_after={start_after}, max={max_entries})");

        let all = match &node.kind {
            NodeKind::Root => {
                let mut owners: Vec<String> = self
                    .known_owners
                    .iter()
                    .map(|r| r.key().clone())
                    .collect();
                owners.sort();
                let mut out = Vec::with_capacity(owners.len());
                for owner in owners {
                    let id = self.get_or_insert_child(dirid, &owner, || NodeKind::Owner {
                        owner: owner.clone(),
                    });
                    let n = self.get_node(id)?;
                    out.push(DirEntry {
                        fileid: id,
                        name: filename3::from(owner.as_bytes()),
                        attr: self.node_attr(&n),
                    });
                }
                out
            }
            NodeKind::Owner { owner } => {
                let mut names = BTreeSet::new();
                if let Ok(remote_repos) = self.backend.list_owner_repos(owner).await {
                    for r in remote_repos {
                        names.insert(r);
                    }
                }
                if let Some(visited) = self.known_owner_entries.get(owner) {
                    for entry in visited.iter() {
                        names.insert(entry.key().clone());
                    }
                }
                let mut out = Vec::with_capacity(names.len());
                for name in names {
                    let Some(spec) = parse_repo_spec(&name) else {
                        continue;
                    };
                    let expose_meta = spec.ref_spec.is_none();
                    let id = self.get_or_insert_child(dirid, &name, || NodeKind::RepoRoot {
                        owner: owner.clone(),
                        repo: spec.repo,
                        ref_spec: spec.ref_spec,
                        expose_meta,
                        resolved: OnceCell::new(),
                    });
                    let n = self.get_node(id)?;
                    out.push(DirEntry {
                        fileid: id,
                        name: filename3::from(name.as_bytes()),
                        attr: self.node_attr(&n),
                    });
                }
                out
            }
            NodeKind::RepoRoot {
                owner,
                repo,
                ref_spec,
                expose_meta,
                resolved,
            } => {
                let info = self
                    .ensure_repo_root_resolved(owner, repo, ref_spec.as_deref(), resolved)
                    .await?;
                self.readdir_tree(
                    dirid,
                    &info.canon_owner,
                    &info.canon_repo,
                    &info.commit_sha,
                    &info.commit_sha,
                    "",
                    *expose_meta,
                )
                .await?
            }
            NodeKind::PrRoot {
                canon_owner,
                canon_repo,
                number,
                resolved,
            } => {
                let info = self
                    .ensure_pr_root_resolved(canon_owner, canon_repo, *number, resolved)
                    .await?;
                self.readdir_tree(
                    dirid,
                    &info.canon_owner,
                    &info.canon_repo,
                    &info.commit_sha,
                    &info.commit_sha,
                    "",
                    false,
                )
                .await?
            }
            NodeKind::RepoDir {
                canon_owner,
                canon_repo,
                commit_sha,
                tree_sha,
                rel_path,
            } => {
                self.readdir_tree(
                    dirid,
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    tree_sha,
                    rel_path,
                    false,
                )
                .await?
            }
            NodeKind::SubmoduleDir => Vec::new(),
            NodeKind::VirtualRefsRoot {
                canon_owner,
                canon_repo,
                kind,
            } => {
                self.readdir_virtual_refs(dirid, canon_owner, canon_repo, *kind, "")
                    .await?
            }
            NodeKind::VirtualRefPrefix {
                canon_owner,
                canon_repo,
                kind,
                prefix,
            } => {
                self.readdir_virtual_refs(dirid, canon_owner, canon_repo, *kind, prefix)
                    .await?
            }
            NodeKind::RepoFile { .. } | NodeKind::RepoSymlink { .. } => {
                return Err(nfsstat3::NFS3ERR_NOTDIR);
            }
        };

        Ok(paginate_entries(all, start_after, max_entries))
    }

    async fn symlink(
        &self,
        _dirid: fileid3,
        _linkname: &filename3,
        _symlink: &nfspath3,
        _attr: &sattr3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        Err(nfsstat3::NFS3ERR_ROFS)
    }

    async fn readlink(&self, id: fileid3) -> Result<nfspath3, nfsstat3> {
        let node = self.get_node(id)?;
        let (canon_owner, canon_repo, commit_sha, blob_sha, rel_path) = match &node.kind {
            NodeKind::RepoSymlink {
                canon_owner,
                canon_repo,
                commit_sha,
                blob_sha,
                rel_path,
                ..
            } => (
                canon_owner.as_str(),
                canon_repo.as_str(),
                commit_sha.as_str(),
                blob_sha.as_str(),
                rel_path.as_str(),
            ),
            _ => return Err(nfsstat3::NFS3ERR_INVAL),
        };

        let bytes = self
            .backend
            .get_blob(canon_owner, canon_repo, commit_sha, rel_path, blob_sha)
            .await
            .map_err(Self::map_err)?;
        Ok(nfspath3::from(bytes.to_vec()))
    }
}
