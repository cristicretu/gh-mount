use crate::cache::CachedTreeEntry;
use crate::github::{BackendError, RepoBackend, ResolvedRepo};
use crate::path_parse::{
    RefDirEntry, group_refs_under_prefix, is_full_sha, is_valid_owner, is_virtual_noise, parse_repo_spec,
};
use async_trait::async_trait;
use dashmap::DashMap;
use nfsserve::nfs::{
    fattr3, fileid3, filename3, ftype3, nfspath3, nfsstat3, nfstime3, sattr3, specdata3,
};
use nfsserve::vfs::{DirEntry, NFSFileSystem, ReadDirResult, VFSCapabilities};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::OnceCell;
use tracing::debug;

const ROOT_ID: fileid3 = 1;
const READAHEAD_MAX_FILE_BYTES: u64 = 512 * 1024;
const READAHEAD_MAX_TOTAL_BYTES: u64 = 4 * 1024 * 1024;
const READAHEAD_MAX_FILES: usize = 64;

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

#[derive(Clone)]
struct MaterializedEntry {
    fileid: fileid3,
    name: filename3,
    attr: fattr3,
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
        dir_entries: OnceCell<Arc<Vec<MaterializedEntry>>>,
        read_hits: AtomicU32,
        prefetched: Arc<AtomicBool>,
    },
    /// PR head checkout under `.prs/<number>`. Resolved lazily on first `lookup`/`readdir`.
    PrRoot {
        canon_owner: String,
        canon_repo: String,
        number: u64,
        resolved: OnceCell<ResolvedRootInfo>,
        dir_entries: OnceCell<Arc<Vec<MaterializedEntry>>>,
    },
    RepoDir {
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        tree_sha: String,
        rel_path: String,
        depth: u16,
        dir_entries: OnceCell<Arc<Vec<MaterializedEntry>>>,
        read_hits: AtomicU32,
        prefetched: Arc<AtomicBool>,
    },
    RepoFile {
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        blob_sha: String,
        rel_path: String,
        size: AtomicU64,
        executable: bool,
        parent_prefetched: Arc<AtomicBool>,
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
    /// Per-directory child map: enables zero-allocation `children.get(name: &str)` on lookup.
    children: DashMap<String, fileid3>,
    kind: NodeKind,
    mtime: nfstime3,
    /// For a checkout of HEAD, a branch, a tag or a PR: when GitHub was last asked where it points, and the answer.
    checked_at: Mutex<Instant>,
    latest: Mutex<Option<ResolvedRootInfo>>,
}

impl Node {
    fn new(id: fileid3, parent: fileid3, mtime: nfstime3, kind: NodeKind) -> Self {
        Self {
            id,
            parent,
            children: DashMap::new(),
            kind,
            mtime,
            checked_at: Mutex::new(Instant::now()),
            latest: Mutex::new(None),
        }
    }
}

pub struct GitHubVfs {
    backend: Arc<dyn RepoBackend>,
    next_id: AtomicU64,
    nodes: DashMap<fileid3, Arc<Node>>,
    /// Tracked owners visited since mount (shown by `ls ~/gh`).
    known_owners: DashMap<String, ()>,
    /// Tracked explicit entries visited under each owner (e.g. `react@main`).
    known_owner_entries: DashMap<String, DashMap<String, ()>>,
    uid: u32,
    gid: u32,
    mount_time: nfstime3,
    started_at: Instant,
}

impl GitHubVfs {
    pub fn new(backend: Arc<dyn RepoBackend>) -> Self {
        let mount_time = Self::nfs_now();
        let raw_uid = unsafe { libc::getuid() };
        let raw_gid = unsafe { libc::getgid() };
        let uid = if raw_uid == 0 {
            std::env::var("SUDO_UID")
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(raw_uid)
        } else {
            raw_uid
        };
        let gid = if raw_gid == 0 {
            std::env::var("SUDO_GID")
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(raw_gid)
        } else {
            raw_gid
        };

        let nodes = DashMap::new();
        nodes.insert(ROOT_ID, Arc::new(Node::new(ROOT_ID, ROOT_ID, mount_time, NodeKind::Root)));

        Self {
            backend,
            next_id: AtomicU64::new(ROOT_ID + 1),
            nodes,
            known_owners: DashMap::new(),
            known_owner_entries: DashMap::new(),
            uid,
            gid,
            mount_time,
            started_at: Instant::now(),
        }
    }

    /// The mtime of directories that list repositories and refs. It moves once per TTL, because the kernel keeps the
    /// names it has seen until the mtime of their directory changes.
    fn listing_mtime(&self) -> nfstime3 {
        let ttl = self.backend.ref_ttl().as_secs().max(1);
        let periods = self.started_at.elapsed().as_secs() / ttl;
        nfstime3 {
            seconds: self.mount_time.seconds + (periods * ttl) as u32,
            nseconds: self.mount_time.nseconds,
        }
    }

    /// `id` is a child that was looked up before. When it is a checkout of a ref that has moved since, replace it with
    /// a new one. Whoever has files of the old one open keeps reading the old commit.
    ///
    /// GitHub is asked at most once per TTL and in the background, so the new commit shows at the next lookup. Only
    /// after a long time without use is it worth a short wait to not start on an old commit.
    async fn follow_ref(&self, parent: &Node, name: &str, id: fileid3) -> fileid3 {
        let Ok(node) = self.get_node(id) else {
            return id;
        };
        let shown = match &node.kind {
            NodeKind::RepoRoot {
                ref_spec, resolved, ..
            } if !ref_spec.as_deref().is_some_and(is_full_sha) => resolved.get(),
            NodeKind::PrRoot { resolved, .. } => resolved.get(),
            _ => return id,
        };
        let Some(shown) = shown else {
            return id;
        };

        let ttl = self.backend.ref_ttl();
        let age = {
            let mut checked_at = node.checked_at.lock().unwrap();
            let age = checked_at.elapsed();
            if age >= ttl {
                *checked_at = Instant::now();
            }
            age
        };
        if age >= ttl {
            let (backend, node) = (self.backend.clone(), node.clone());
            let check = tokio::spawn(async move {
                let found = match &node.kind {
                    NodeKind::RepoRoot {
                        owner,
                        repo,
                        ref_spec,
                        ..
                    } => Self::resolve_ref(&*backend, owner, repo, ref_spec.as_deref()).await,
                    NodeKind::PrRoot {
                        canon_owner,
                        canon_repo,
                        number,
                        ..
                    } => Self::resolve_pr_head(&*backend, canon_owner, canon_repo, *number).await,
                    _ => return,
                };
                if let Ok(info) = found {
                    *node.latest.lock().unwrap() = Some(info);
                }
            });
            if age >= ttl * 5 {
                let _ = tokio::time::timeout(Duration::from_secs(3), check).await;
            }
        }

        let latest = node.latest.lock().unwrap().clone();
        let Some(latest) = latest.filter(|l| l.commit_sha != shown.commit_sha) else {
            return id;
        };
        let resolved = OnceCell::new_with(Some(latest));
        let kind = match &node.kind {
            NodeKind::RepoRoot {
                owner,
                repo,
                ref_spec,
                expose_meta,
                ..
            } => NodeKind::RepoRoot {
                owner: owner.clone(),
                repo: repo.clone(),
                ref_spec: ref_spec.clone(),
                expose_meta: *expose_meta,
                resolved,
                dir_entries: OnceCell::new(),
                read_hits: AtomicU32::new(0),
                prefetched: Arc::new(AtomicBool::new(false)),
            },
            NodeKind::PrRoot {
                canon_owner,
                canon_repo,
                number,
                ..
            } => NodeKind::PrRoot {
                canon_owner: canon_owner.clone(),
                canon_repo: canon_repo.clone(),
                number: *number,
                resolved,
                dir_entries: OnceCell::new(),
            },
            _ => return id,
        };

        let Some(mut current) = parent.children.get_mut(name) else {
            return id;
        };
        // Another lookup may have been faster
        if *current == id {
            let new_id = self.alloc_id();
            let mtime = Self::nfs_now();
            self.nodes
                .insert(new_id, Arc::new(Node::new(new_id, parent.id, mtime, kind)));
            *current = new_id;
            debug!("{name} moved to a new commit");
        }
        *current
    }

    fn nfs_now() -> nfstime3 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        nfstime3 {
            seconds: now.as_secs() as u32,
            nseconds: now.subsec_nanos(),
        }
    }

    #[inline]
    fn alloc_id(&self) -> fileid3 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    fn get_node(&self, id: fileid3) -> Result<Arc<Node>, nfsstat3> {
        self.nodes
            .get(&id)
            .map(|r| r.value().clone())
            .ok_or(nfsstat3::NFS3ERR_NOENT)
    }

    fn get_or_insert_child<F>(&self, parent_node: &Node, name: &str, make_kind: F) -> fileid3
    where
        F: FnOnce() -> NodeKind,
    {
        if let Some(existing) = parent_node.children.get(name) {
            return *existing.value();
        }
        *parent_node
            .children
            .entry(name.to_string())
            .or_insert_with(|| {
                let new_id = self.alloc_id();
                let node = Arc::new(Node::new(new_id, parent_node.id, parent_node.mtime, make_kind()));
                self.nodes.insert(new_id, node);
                new_id
            })
    }

    #[inline]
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

        let mtime = match &node.kind {
            NodeKind::Root
            | NodeKind::Owner { .. }
            | NodeKind::VirtualRefsRoot { .. }
            | NodeKind::VirtualRefPrefix { .. } => self.listing_mtime(),
            _ => node.mtime,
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
            atime: mtime,
            mtime,
            ctime: mtime,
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
            .get_or_try_init(|| Self::resolve_ref(&*self.backend, owner, repo, ref_spec))
            .await?;
        Ok(info.clone())
    }

    async fn resolve_ref(
        backend: &dyn RepoBackend,
        owner: &str,
        repo: &str,
        ref_spec: Option<&str>,
    ) -> Result<ResolvedRootInfo, nfsstat3> {
        let resolved = backend
            .resolve_repo_root(owner, repo, ref_spec)
            .await
            .map_err(Self::map_err)?;
        Ok(ResolvedRootInfo {
            canon_owner: resolved.canon_owner,
            canon_repo: resolved.canon_repo,
            commit_sha: resolved.commit_sha,
        })
    }

    async fn ensure_pr_root_resolved(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        number: u64,
        cell: &OnceCell<ResolvedRootInfo>,
    ) -> Result<ResolvedRootInfo, nfsstat3> {
        let info = cell
            .get_or_try_init(|| {
                Self::resolve_pr_head(&*self.backend, canon_owner, canon_repo, number)
            })
            .await?;
        Ok(info.clone())
    }

    async fn resolve_pr_head(
        backend: &dyn RepoBackend,
        canon_owner: &str,
        canon_repo: &str,
        number: u64,
    ) -> Result<ResolvedRootInfo, nfsstat3> {
        let pr = backend
            .resolve_pr(canon_owner, canon_repo, number)
            .await
            .map_err(Self::map_err)?;
        let head_sha = Some(pr.head_sha.as_str());
        match Self::resolve_ref(backend, canon_owner, canon_repo, head_sha).await {
            Ok(info) => Ok(info),
            Err(_) => Self::resolve_ref(backend, &pr.head_owner, &pr.head_repo, head_sha).await,
        }
    }

    fn parent_prefetch_flag(parent_node: &Node) -> Arc<AtomicBool> {
        match &parent_node.kind {
            NodeKind::RepoDir { prefetched, .. } | NodeKind::RepoRoot { prefetched, .. } => {
                prefetched.clone()
            }
            _ => Arc::new(AtomicBool::new(true)),
        }
    }

    fn make_tree_child_kind(
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        parent_rel_path: &str,
        parent_depth: u16,
        parent_prefetched: Arc<AtomicBool>,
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
                depth: parent_depth.saturating_add(1),
                dir_entries: OnceCell::new(),
                read_hits: AtomicU32::new(0),
                prefetched: Arc::new(AtomicBool::new(false)),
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
                parent_prefetched,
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
                parent_prefetched,
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn lookup_in_tree(
        &self,
        parent_node: &Node,
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        tree_sha: &str,
        parent_rel_path: &str,
        parent_depth: u16,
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
                return Ok(self.get_or_insert_child(parent_node, name, || {
                    NodeKind::VirtualRefsRoot {
                        canon_owner: canon_owner.to_string(),
                        canon_repo: canon_repo.to_string(),
                        kind,
                    }
                }));
            }
        }

        // Depth >= 2 directories hydrate their nested subtree in 1 round-trip.
        let hydrate_subtree = parent_depth >= 2;
        let entries = self
            .backend
            .get_tree(canon_owner, canon_repo, tree_sha, hydrate_subtree)
            .await
            .map_err(Self::map_err)?;

        let idx = entries
            .binary_search_by(|e| e.path.as_str().cmp(name))
            .map_err(|_| nfsstat3::NFS3ERR_NOENT)?;
        let entry = &entries[idx];

        let parent_flag = Self::parent_prefetch_flag(parent_node);
        let child_id = self.get_or_insert_child(parent_node, name, || {
            Self::make_tree_child_kind(
                canon_owner,
                canon_repo,
                commit_sha,
                parent_rel_path,
                parent_depth,
                parent_flag,
                entry,
            )
        });
        Ok(child_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn materialized_tree_entries(
        &self,
        parent_node: &Node,
        cell: &OnceCell<Arc<Vec<MaterializedEntry>>>,
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        tree_sha: &str,
        parent_rel_path: &str,
        parent_depth: u16,
        expose_meta: bool,
    ) -> Result<Arc<Vec<MaterializedEntry>>, nfsstat3> {
        if let Some(cached) = cell.get() {
            return Ok(cached.clone());
        }
        let built = cell
            .get_or_try_init(|| async {
                let hydrate_subtree = parent_depth >= 2;
                if parent_depth >= 1 {
                    self.backend.clone().listing_directory(
                        canon_owner.to_string(),
                        canon_repo.to_string(),
                        commit_sha.to_string(),
                        tree_sha.to_string(),
                    );
                }
                let entries = self
                    .backend
                    .get_tree(canon_owner, canon_repo, tree_sha, hydrate_subtree)
                    .await
                    .map_err(Self::map_err)?;

                let mut out =
                    Vec::with_capacity(entries.len() + if expose_meta { 3 } else { 0 });

                if expose_meta {
                    for (meta_name, kind) in [
                        (".branches", VirtualRefKind::Branches),
                        (".prs", VirtualRefKind::Prs),
                        (".tags", VirtualRefKind::Tags),
                    ] {
                        let id = self.get_or_insert_child(parent_node, meta_name, || {
                            NodeKind::VirtualRefsRoot {
                                canon_owner: canon_owner.to_string(),
                                canon_repo: canon_repo.to_string(),
                                kind,
                            }
                        });
                        let node = self.get_node(id)?;
                        out.push(MaterializedEntry {
                            fileid: id,
                            name: filename3::from(meta_name.as_bytes()),
                            attr: self.node_attr(&node),
                        });
                    }
                }

                let parent_flag = Self::parent_prefetch_flag(parent_node);
                for entry in entries.iter() {
                    if expose_meta
                        && matches!(entry.path.as_str(), ".branches" | ".tags" | ".prs")
                    {
                        continue;
                    }
                    let id = self.get_or_insert_child(parent_node, &entry.path, || {
                        Self::make_tree_child_kind(
                            canon_owner,
                            canon_repo,
                            commit_sha,
                            parent_rel_path,
                            parent_depth,
                            parent_flag.clone(),
                            entry,
                        )
                    });
                    let node = self.get_node(id)?;
                    out.push(MaterializedEntry {
                        fileid: id,
                        name: filename3::from(entry.path.as_bytes()),
                        attr: self.node_attr(&node),
                    });
                }

                Ok::<Arc<Vec<MaterializedEntry>>, nfsstat3>(Arc::new(out))
            })
            .await?;
        Ok(built.clone())
    }

    /// Adaptive HTTP/2 directory read-ahead: triggered when a client reads inside a
    /// deeper directory (depth >= 2, typical of `rg`/module traversal) or reads 2+ files
    /// in any directory. Never triggers on plain `ls` or a single root file read.
    fn maybe_trigger_readahead(&self, parent_id: fileid3, current_blob_sha: &str) {
        let Ok(parent_node) = self.get_node(parent_id) else {
            return;
        };

        let (canon_owner, canon_repo, commit_sha, tree_sha, rel_path, should_prefetch) =
            match &parent_node.kind {
                NodeKind::RepoDir {
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    tree_sha,
                    rel_path,
                    depth,
                    read_hits,
                    prefetched,
                    ..
                } => {
                    let hits = read_hits.fetch_add(1, Ordering::Relaxed) + 1;
                    let trigger = (*depth >= 2 || hits >= 2)
                        && !prefetched.swap(true, Ordering::AcqRel);
                    (
                        canon_owner.clone(),
                        canon_repo.clone(),
                        commit_sha.clone(),
                        tree_sha.clone(),
                        rel_path.clone(),
                        trigger,
                    )
                }
                NodeKind::RepoRoot {
                    resolved,
                    read_hits,
                    prefetched,
                    ..
                } => {
                    let hits = read_hits.fetch_add(1, Ordering::Relaxed) + 1;
                    let Some(info) = resolved.get() else {
                        return;
                    };
                    let trigger = hits >= 2 && !prefetched.swap(true, Ordering::AcqRel);
                    (
                        info.canon_owner.clone(),
                        info.canon_repo.clone(),
                        info.commit_sha.clone(),
                        info.commit_sha.clone(),
                        String::new(),
                        trigger,
                    )
                }
                _ => return,
            };

        if !should_prefetch {
            return;
        }

        let backend = self.backend.clone();
        let skip_sha = current_blob_sha.to_string();
        tokio::spawn(async move {
            // Walk this directory plus any child subtrees ALREADY hydrated in RAM
            // (zero additional tree API calls) up to bounded file/byte caps.
            let mut queue = std::collections::VecDeque::new();
            queue.push_back((tree_sha, rel_path));
            let mut candidates: Vec<(u64, String, String)> = Vec::new();
            let mut total_bytes: u64 = 0;

            while let Some((cur_sha, cur_rel)) = queue.pop_front() {
                let Some(entries) = backend.get_cached_tree(&cur_sha) else {
                    continue;
                };
                for e in entries.iter() {
                    let p = if cur_rel.is_empty() {
                        e.path.clone()
                    } else {
                        format!("{cur_rel}/{}", e.path)
                    };
                    if e.kind == "tree" {
                        queue.push_back((e.sha.clone(), p));
                        continue;
                    }
                    if e.kind != "blob" || e.mode == "120000" || e.sha == skip_sha {
                        continue;
                    }
                    let sz = e.size.unwrap_or(0);
                    if sz == 0 || sz > READAHEAD_MAX_FILE_BYTES {
                        continue;
                    }
                    if total_bytes + sz > READAHEAD_MAX_TOTAL_BYTES
                        || candidates.len() >= READAHEAD_MAX_FILES
                    {
                        break;
                    }
                    total_bytes += sz;
                    candidates.push((sz, p, e.sha.clone()));
                }
                if total_bytes >= READAHEAD_MAX_TOTAL_BYTES
                    || candidates.len() >= READAHEAD_MAX_FILES
                {
                    break;
                }
            }

            if !candidates.is_empty() {
                // Longest-processing-time-first (LPT) scheduling: start largest files
                // first over HTTP/2 so small files overlap instead of trailing behind.
                candidates.sort_unstable_by_key(|b| std::cmp::Reverse(b.0));
                let items = candidates
                    .into_iter()
                    .map(|(_, p, sha)| (p, sha))
                    .collect();
                backend.prefetch_blobs(canon_owner, canon_repo, commit_sha, items);
            }
        });
    }

    async fn lookup_virtual_ref(
        &self,
        parent_node: &Node,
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
                let head =
                    Self::resolve_pr_head(&*self.backend, canon_owner, canon_repo, number).await?;
                let cell = OnceCell::new_with(Some(head));
                let id = self.get_or_insert_child(parent_node, name, || NodeKind::PrRoot {
                    canon_owner: canon_owner.to_string(),
                    canon_repo: canon_repo.to_string(),
                    number,
                    resolved: cell,
                    dir_entries: OnceCell::new(),
                });
                Ok(id)
            }
            VirtualRefKind::Branches | VirtualRefKind::Tags => {
                let candidate = if prefix.is_empty() {
                    name.to_string()
                } else {
                    format!("{prefix}/{name}")
                };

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
                    let id = self.get_or_insert_child(parent_node, name, || NodeKind::RepoRoot {
                        owner: canon_owner.to_string(),
                        repo: canon_repo.to_string(),
                        ref_spec: Some(candidate.clone()),
                        expose_meta: false,
                        resolved: OnceCell::new(),
                        dir_entries: OnceCell::new(),
                        read_hits: AtomicU32::new(0),
                        prefetched: Arc::new(AtomicBool::new(false)),
                    });
                    Ok(id)
                } else if has_children {
                    let id = self.get_or_insert_child(parent_node, name, || {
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
        parent_node: &Node,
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
                    let id = self.get_or_insert_child(parent_node, &name, || NodeKind::PrRoot {
                        canon_owner: canon_owner.to_string(),
                        canon_repo: canon_repo.to_string(),
                        number,
                        resolved: OnceCell::new(),
                        dir_entries: OnceCell::new(),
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
                            let id = self.get_or_insert_child(parent_node, &segment, || {
                                NodeKind::RepoRoot {
                                    owner: canon_owner.to_string(),
                                    repo: canon_repo.to_string(),
                                    ref_spec: Some(full_ref.clone()),
                                    expose_meta: false,
                                    resolved: OnceCell::new(),
                                    dir_entries: OnceCell::new(),
                                    read_hits: AtomicU32::new(0),
                                    prefetched: Arc::new(AtomicBool::new(false)),
                                }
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
                            let id = self.get_or_insert_child(parent_node, &segment, || {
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

fn paginate_materialized(
    all: &[MaterializedEntry],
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
    let entries = all[start_idx..end_idx]
        .iter()
        .map(|m| DirEntry {
            fileid: m.fileid,
            name: m.name.clone(),
            attr: m.attr,
        })
        .collect();

    ReadDirResult { entries, end }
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

        // Fast zero-allocation O(1) lookup for already-materialized children.
        let existing = parent_node.children.get(name).map(|e| *e.value());
        if let Some(existing) = existing {
            return Ok(self.follow_ref(&parent_node, name, existing).await);
        }

        debug!("lookup(dir={dirid}, name={name:?})");

        match &parent_node.kind {
            NodeKind::Root => {
                if !is_valid_owner(name) {
                    return Err(nfsstat3::NFS3ERR_NOENT);
                }
                self.known_owners.insert(name.to_string(), ());
                let id = self.get_or_insert_child(&parent_node, name, || NodeKind::Owner {
                    owner: name.to_string(),
                });
                Ok(id)
            }
            NodeKind::Owner { owner } => {
                let spec = parse_repo_spec(name).ok_or(nfsstat3::NFS3ERR_NOENT)?;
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
                let id = self.get_or_insert_child(&parent_node, name, || NodeKind::RepoRoot {
                    owner: owner.clone(),
                    repo: spec.repo,
                    ref_spec: spec.ref_spec,
                    expose_meta,
                    resolved: cell,
                    dir_entries: OnceCell::new(),
                    read_hits: AtomicU32::new(0),
                    prefetched: Arc::new(AtomicBool::new(false)),
                });
                Ok(id)
            }
            NodeKind::RepoRoot {
                owner,
                repo,
                ref_spec,
                expose_meta,
                resolved,
                ..
            } => {
                let info = self
                    .ensure_repo_root_resolved(owner, repo, ref_spec.as_deref(), resolved)
                    .await?;
                self.lookup_in_tree(
                    &parent_node,
                    &info.canon_owner,
                    &info.canon_repo,
                    &info.commit_sha,
                    &info.commit_sha,
                    "",
                    0,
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
                ..
            } => {
                let info = self
                    .ensure_pr_root_resolved(canon_owner, canon_repo, *number, resolved)
                    .await?;
                self.lookup_in_tree(
                    &parent_node,
                    &info.canon_owner,
                    &info.canon_repo,
                    &info.commit_sha,
                    &info.commit_sha,
                    "",
                    0,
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
                depth,
                ..
            } => {
                self.lookup_in_tree(
                    &parent_node,
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    tree_sha,
                    rel_path,
                    *depth,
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
                self.lookup_virtual_ref(&parent_node, canon_owner, canon_repo, *kind, "", name)
                    .await
            }
            NodeKind::VirtualRefPrefix {
                canon_owner,
                canon_repo,
                kind,
                prefix,
            } => {
                self.lookup_virtual_ref(&parent_node, canon_owner, canon_repo, *kind, prefix, name)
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
        let (canon_owner, canon_repo, commit_sha, blob_sha, rel_path, size_atomic, parent_prefetched) =
            match &node.kind {
                NodeKind::RepoFile {
                    canon_owner,
                    canon_repo,
                    commit_sha,
                    blob_sha,
                    rel_path,
                    size,
                    parent_prefetched,
                    ..
                } => (
                    canon_owner.as_str(),
                    canon_repo.as_str(),
                    commit_sha.as_str(),
                    blob_sha.as_str(),
                    rel_path.as_str(),
                    size,
                    parent_prefetched,
                ),
                NodeKind::RepoSymlink { .. } => return Err(nfsstat3::NFS3ERR_INVAL),
                _ => return Err(nfsstat3::NFS3ERR_ISDIR),
            };

        if offset == 0 && !parent_prefetched.load(Ordering::Relaxed) {
            self.maybe_trigger_readahead(node.parent, blob_sha);
        }

        let bytes = self
            .backend
            .get_blob(canon_owner, canon_repo, commit_sha, rel_path, blob_sha)
            .await
            .map_err(Self::map_err)?;

        let actual_len = bytes.len() as u64;
        if size_atomic.load(Ordering::Relaxed) != actual_len {
            size_atomic.store(actual_len, Ordering::Relaxed);
        }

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

        match &node.kind {
            NodeKind::RepoRoot {
                owner,
                repo,
                ref_spec,
                expose_meta,
                resolved,
                dir_entries,
                ..
            } => {
                let info = self
                    .ensure_repo_root_resolved(owner, repo, ref_spec.as_deref(), resolved)
                    .await?;
                let entries = self
                    .materialized_tree_entries(
                        &node,
                        dir_entries,
                        &info.canon_owner,
                        &info.canon_repo,
                        &info.commit_sha,
                        &info.commit_sha,
                        "",
                        0,
                        *expose_meta,
                    )
                    .await?;
                return Ok(paginate_materialized(&entries, start_after, max_entries));
            }
            NodeKind::PrRoot {
                canon_owner,
                canon_repo,
                number,
                resolved,
                dir_entries,
            } => {
                let info = self
                    .ensure_pr_root_resolved(canon_owner, canon_repo, *number, resolved)
                    .await?;
                let entries = self
                    .materialized_tree_entries(
                        &node,
                        dir_entries,
                        &info.canon_owner,
                        &info.canon_repo,
                        &info.commit_sha,
                        &info.commit_sha,
                        "",
                        0,
                        false,
                    )
                    .await?;
                return Ok(paginate_materialized(&entries, start_after, max_entries));
            }
            NodeKind::RepoDir {
                canon_owner,
                canon_repo,
                commit_sha,
                tree_sha,
                rel_path,
                depth,
                dir_entries,
                ..
            } => {
                let entries = self
                    .materialized_tree_entries(
                        &node,
                        dir_entries,
                        canon_owner,
                        canon_repo,
                        commit_sha,
                        tree_sha,
                        rel_path,
                        *depth,
                        false,
                    )
                    .await?;
                return Ok(paginate_materialized(&entries, start_after, max_entries));
            }
            _ => {}
        }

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
                    let id = self.get_or_insert_child(&node, &owner, || NodeKind::Owner {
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
                    let id = self.get_or_insert_child(&node, &name, || NodeKind::RepoRoot {
                        owner: owner.clone(),
                        repo: spec.repo,
                        ref_spec: spec.ref_spec,
                        expose_meta,
                        resolved: OnceCell::new(),
                        dir_entries: OnceCell::new(),
                        read_hits: AtomicU32::new(0),
                        prefetched: Arc::new(AtomicBool::new(false)),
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
            NodeKind::SubmoduleDir => Vec::new(),
            NodeKind::VirtualRefsRoot {
                canon_owner,
                canon_repo,
                kind,
            } => {
                self.readdir_virtual_refs(&node, canon_owner, canon_repo, *kind, "")
                    .await?
            }
            NodeKind::VirtualRefPrefix {
                canon_owner,
                canon_repo,
                kind,
                prefix,
            } => {
                self.readdir_virtual_refs(&node, canon_owner, canon_repo, *kind, prefix)
                    .await?
            }
            NodeKind::RepoFile { .. } | NodeKind::RepoSymlink { .. } => {
                return Err(nfsstat3::NFS3ERR_NOTDIR);
            }
            NodeKind::RepoRoot { .. } | NodeKind::PrRoot { .. } | NodeKind::RepoDir { .. } => {
                unreachable!()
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
