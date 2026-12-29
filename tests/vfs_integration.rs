use async_trait::async_trait;
use bytes::Bytes;
use gh_mount::cache::CachedTreeEntry;
use gh_mount::github::{BackendError, PrHead, RepoBackend, ResolvedRepo};
use gh_mount::vfs::GitHubVfs;
use nfsserve::nfs::{filename3, ftype3, nfsstat3, sattr3};
use nfsserve::vfs::{NFSFileSystem, VFSCapabilities};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct MockBackend {
    roots: HashMap<(String, String, String), (String, Vec<CachedTreeEntry>)>,
    trees: HashMap<String, Vec<CachedTreeEntry>>,
    blobs: HashMap<String, Bytes>,
    branches: Vec<String>,
    tags: Vec<String>,
    prs: HashMap<u64, PrHead>,
    api_calls: AtomicUsize,
    /// Where every ref points after a push.
    moved: Mutex<Option<(String, Vec<CachedTreeEntry>)>>,
    ref_ttl: Duration,
}

impl MockBackend {
    fn sample() -> Self {
        let mut roots = HashMap::new();
        let mut trees = HashMap::new();
        let mut blobs = HashMap::new();

        let main_entries = vec![
            CachedTreeEntry {
                path: "README.md".into(),
                mode: "100644".into(),
                kind: "blob".into(),
                sha: "blob_readme_main".into(),
                size: Some(20),
            },
            CachedTreeEntry {
                path: "link_readme".into(),
                mode: "120000".into(),
                kind: "blob".into(),
                sha: "blob_symlink".into(),
                size: Some(9),
            },
            CachedTreeEntry {
                path: "run.sh".into(),
                mode: "100755".into(),
                kind: "blob".into(),
                sha: "blob_script".into(),
                size: Some(16),
            },
            CachedTreeEntry {
                path: "src".into(),
                mode: "040000".into(),
                kind: "tree".into(),
                sha: "tree_src".into(),
                size: None,
            },
            CachedTreeEntry {
                path: "vendor".into(),
                mode: "160000".into(),
                kind: "commit".into(),
                sha: "submod_sha".into(),
                size: None,
            },
        ];

        let src_entries = vec![CachedTreeEntry {
            path: "main.rs".into(),
            mode: "100644".into(),
            kind: "blob".into(),
            sha: "blob_main_rs".into(),
            size: Some(15),
        }];

        let feat_entries = vec![CachedTreeEntry {
            path: "FEATURE.txt".into(),
            mode: "100644".into(),
            kind: "blob".into(),
            sha: "blob_feat".into(),
            size: Some(12),
        }];

        let pr_entries = vec![CachedTreeEntry {
            path: "PR_CHANGE.txt".into(),
            mode: "100644".into(),
            kind: "blob".into(),
            sha: "blob_pr".into(),
            size: Some(11),
        }];

        roots.insert(
            ("acme".into(), "demo".into(), "HEAD".into()),
            ("commit_main".into(), main_entries.clone()),
        );
        roots.insert(
            ("acme".into(), "demo".into(), "main".into()),
            ("commit_main".into(), main_entries.clone()),
        );
        roots.insert(
            ("acme".into(), "demo".into(), "v1.0.0".into()),
            ("commit_main".into(), main_entries.clone()),
        );
        roots.insert(
            ("acme".into(), "demo".into(), "feat/cool".into()),
            ("commit_feat".into(), feat_entries.clone()),
        );
        roots.insert(
            ("forker".into(), "demo".into(), "commit_pr_42".into()),
            ("commit_pr_42".into(), pr_entries.clone()),
        );

        trees.insert("commit_main".into(), main_entries);
        trees.insert("tree_src".into(), src_entries);
        trees.insert("commit_feat".into(), feat_entries);
        trees.insert("commit_pr_42".into(), pr_entries);

        blobs.insert("blob_readme_main".into(), Bytes::from_static(b"hello from main tree"));
        blobs.insert("blob_symlink".into(), Bytes::from_static(b"README.md"));
        blobs.insert("blob_script".into(), Bytes::from_static(b"#!/bin/sh\necho 1"));
        blobs.insert("blob_main_rs".into(), Bytes::from_static(b"fn main() {}\n//"));
        blobs.insert("blob_feat".into(), Bytes::from_static(b"feature-body"));
        blobs.insert("blob_pr".into(), Bytes::from_static(b"pr-42-patch"));

        let mut prs = HashMap::new();
        prs.insert(
            42,
            PrHead {
                number: 42,
                head_sha: "commit_pr_42".into(),
                head_owner: "forker".into(),
                head_repo: "demo".into(),
            },
        );

        Self {
            roots,
            trees,
            blobs,
            branches: vec!["main".into(), "feat/cool".into(), "feat/other".into()],
            tags: vec!["v1.0.0".into(), "release/2026".into()],
            prs,
            api_calls: AtomicUsize::new(0),
            moved: Mutex::new(None),
            ref_ttl: Duration::from_secs(60),
        }
    }

    fn calls(&self) -> usize {
        self.api_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl RepoBackend for MockBackend {
    fn ref_ttl(&self) -> Duration {
        self.ref_ttl
    }

    async fn resolve_repo_root(
        &self,
        owner: &str,
        repo: &str,
        ref_spec: Option<&str>,
    ) -> Result<ResolvedRepo, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        let key = (
            owner.to_string(),
            repo.to_string(),
            ref_spec.unwrap_or("HEAD").to_string(),
        );
        let known = self
            .roots
            .get(&key)
            .ok_or_else(|| BackendError::NotFound(format!("{key:?}")))?;
        let moved = self.moved.lock().unwrap().clone();
        let (sha, entries) = moved.as_ref().unwrap_or(known);
        Ok(ResolvedRepo {
            canon_owner: owner.to_string(),
            canon_repo: repo.to_string(),
            commit_sha: sha.clone(),
            entries: Arc::new(entries.clone()),
        })
    }

    async fn get_tree(
        &self,
        _canon_owner: &str,
        _canon_repo: &str,
        tree_sha: &str,
        _hydrate_subtree: bool,
    ) -> Result<Arc<Vec<CachedTreeEntry>>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        let entries = self
            .trees
            .get(tree_sha)
            .ok_or_else(|| BackendError::NotFound(tree_sha.into()))?;
        Ok(Arc::new(entries.clone()))
    }

    async fn get_blob(
        &self,
        _canon_owner: &str,
        _canon_repo: &str,
        _commit_sha: &str,
        _rel_path: &str,
        blob_sha: &str,
    ) -> Result<Bytes, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        self.blobs
            .get(blob_sha)
            .cloned()
            .ok_or_else(|| BackendError::NotFound(blob_sha.into()))
    }

    async fn list_owner_repos(&self, owner: &str) -> Result<Vec<String>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        if owner == "acme" {
            Ok(vec!["demo".into()])
        } else {
            Err(BackendError::NotFound(owner.into()))
        }
    }

    async fn list_branches(&self, _o: &str, _r: &str) -> Result<Vec<String>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.branches.clone())
    }

    async fn lookup_branch_prefix(
        &self,
        _o: &str,
        _r: &str,
        prefix: &str,
    ) -> Result<Vec<String>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .branches
            .iter()
            .filter(|b| *b == prefix || b.starts_with(&format!("{prefix}/")))
            .cloned()
            .collect())
    }

    async fn list_tags(&self, _o: &str, _r: &str) -> Result<Vec<String>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.tags.clone())
    }

    async fn lookup_tag_prefix(
        &self,
        _o: &str,
        _r: &str,
        prefix: &str,
    ) -> Result<Vec<String>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .tags
            .iter()
            .filter(|t| *t == prefix || t.starts_with(&format!("{prefix}/")))
            .cloned()
            .collect())
    }

    async fn list_open_prs(&self, _o: &str, _r: &str) -> Result<Vec<u64>, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![42])
    }

    async fn resolve_pr(&self, _o: &str, _r: &str, number: u64) -> Result<PrHead, BackendError> {
        self.api_calls.fetch_add(1, Ordering::SeqCst);
        self.prs
            .get(&number)
            .cloned()
            .ok_or_else(|| BackendError::NotFound(number.to_string()))
    }
}

fn fname(s: &str) -> filename3 {
    filename3::from(s.as_bytes())
}

#[tokio::test]
async fn macos_noise_never_hits_backend() {
    let backend = Arc::new(MockBackend::sample());
    let vfs = GitHubVfs::new(backend.clone());
    let root = vfs.root_dir();

    for noise in [".DS_Store", "._foo", ".Spotlight-V100", ".git", ".Trashes"] {
        assert!(matches!(
            vfs.lookup(root, &fname(noise)).await,
            Err(nfsstat3::NFS3ERR_NOENT)
        ));
    }
    let acme = vfs.lookup(root, &fname("acme")).await.unwrap();
    for noise in [".DS_Store", "._demo", ".git", ".gitignore"] {
        assert!(matches!(
            vfs.lookup(acme, &fname(noise)).await,
            Err(nfsstat3::NFS3ERR_NOENT)
        ));
    }
    assert_eq!(backend.calls(), 0);
}

#[tokio::test]
async fn files_modes_symlinks_submodules_and_chunked_reads() {
    let backend = Arc::new(MockBackend::sample());
    let vfs = GitHubVfs::new(backend);
    let root = vfs.root_dir();

    let acme = vfs.lookup(root, &fname("acme")).await.unwrap();
    let demo = vfs.lookup(acme, &fname("demo")).await.unwrap();

    // Dot and dot-dot navigation
    assert_eq!(vfs.lookup(demo, &fname(".")).await.unwrap(), demo);
    assert_eq!(vfs.lookup(demo, &fname("..")).await.unwrap(), acme);
    assert_eq!(vfs.lookup(acme, &fname("..")).await.unwrap(), root);
    assert_eq!(vfs.lookup(root, &fname("..")).await.unwrap(), root);

    // Regular file (0644)
    let readme = vfs.lookup(demo, &fname("README.md")).await.unwrap();
    let attr = vfs.getattr(readme).await.unwrap();
    assert!(matches!(attr.ftype, ftype3::NF3REG));
    assert_eq!(attr.mode, 0o644);
    assert_eq!(attr.size, 20);

    // Chunked read with offsets & EOF
    let (p1, eof1) = vfs.read(readme, 0, 5).await.unwrap();
    assert_eq!(p1, b"hello");
    assert!(!eof1);
    let (p2, eof2) = vfs.read(readme, 5, 100).await.unwrap();
    assert_eq!(p2, b" from main tree");
    assert!(eof2);
    let (p3, eof3) = vfs.read(readme, 50, 10).await.unwrap();
    assert!(p3.is_empty());
    assert!(eof3);

    // Executable script (0755)
    let script = vfs.lookup(demo, &fname("run.sh")).await.unwrap();
    let script_attr = vfs.getattr(script).await.unwrap();
    assert_eq!(script_attr.mode, 0o755);

    // Symlink (0777 + readlink)
    let sym = vfs.lookup(demo, &fname("link_readme")).await.unwrap();
    let sym_attr = vfs.getattr(sym).await.unwrap();
    assert!(matches!(sym_attr.ftype, ftype3::NF3LNK));
    assert_eq!(sym_attr.mode, 0o777);
    let target = vfs.readlink(sym).await.unwrap();
    assert_eq!(target.as_ref(), b"README.md");

    // Submodule (empty directory)
    let vendor = vfs.lookup(demo, &fname("vendor")).await.unwrap();
    let vendor_attr = vfs.getattr(vendor).await.unwrap();
    assert!(matches!(vendor_attr.ftype, ftype3::NF3DIR));
    let vendor_list = vfs.readdir(vendor, 0, 10).await.unwrap();
    assert!(vendor_list.entries.is_empty());
    assert!(vendor_list.end);

    // Nested directory
    let src = vfs.lookup(demo, &fname("src")).await.unwrap();
    let main_rs = vfs.lookup(src, &fname("main.rs")).await.unwrap();
    let (code, eof) = vfs.read(main_rs, 0, 64).await.unwrap();
    assert_eq!(code, b"fn main() {}\n//");
    assert!(eof);
}

#[tokio::test]
async fn branches_tags_prs_and_at_ref_syntax() {
    let backend = Arc::new(MockBackend::sample());
    let vfs = GitHubVfs::new(backend);
    let root = vfs.root_dir();

    let acme = vfs.lookup(root, &fname("acme")).await.unwrap();
    let demo = vfs.lookup(acme, &fname("demo")).await.unwrap();

    // repo@feat%2Fcool (URL-encoded slashed branch)
    let at_feat = vfs.lookup(acme, &fname("demo@feat%2Fcool")).await.unwrap();
    let feat_file = vfs.lookup(at_feat, &fname("FEATURE.txt")).await.unwrap();
    let (bytes, _) = vfs.read(feat_file, 0, 64).await.unwrap();
    assert_eq!(bytes, b"feature-body");

    // .branches/feat/cool nested directory traversal
    let branches = vfs.lookup(demo, &fname(".branches")).await.unwrap();
    let b_list = vfs.readdir(branches, 0, 50).await.unwrap();
    let b_names: Vec<String> = b_list
        .entries
        .iter()
        .map(|e| String::from_utf8_lossy(e.name.as_ref()).into_owned())
        .collect();
    assert_eq!(b_names, vec!["feat", "main"]);

    let feat_prefix = vfs.lookup(branches, &fname("feat")).await.unwrap();
    let feat_branch = vfs.lookup(feat_prefix, &fname("cool")).await.unwrap();
    let f2 = vfs.lookup(feat_branch, &fname("FEATURE.txt")).await.unwrap();
    let (bytes2, _) = vfs.read(f2, 0, 64).await.unwrap();
    assert_eq!(bytes2, b"feature-body");

    // Cycle prevention: no `.branches` inside `.branches/feat/cool`
    assert!(matches!(
        vfs.lookup(feat_branch, &fname(".branches")).await,
        Err(nfsstat3::NFS3ERR_NOENT)
    ));

    // .tags/v1.0.0
    let tags = vfs.lookup(demo, &fname(".tags")).await.unwrap();
    let tag_v1 = vfs.lookup(tags, &fname("v1.0.0")).await.unwrap();
    let tag_readme = vfs.lookup(tag_v1, &fname("README.md")).await.unwrap();
    let (tbytes, _) = vfs.read(tag_readme, 0, 64).await.unwrap();
    assert_eq!(tbytes, b"hello from main tree");

    // .prs/42 (resolves via fork fallback!)
    let prs = vfs.lookup(demo, &fname(".prs")).await.unwrap();
    let pr_list = vfs.readdir(prs, 0, 50).await.unwrap();
    assert_eq!(pr_list.entries.len(), 1);
    assert_eq!(pr_list.entries[0].name.as_ref(), b"42");

    let pr42 = vfs.lookup(prs, &fname("42")).await.unwrap();
    let pr_file = vfs.lookup(pr42, &fname("PR_CHANGE.txt")).await.unwrap();
    let (pbytes, _) = vfs.read(pr_file, 0, 64).await.unwrap();
    assert_eq!(pbytes, b"pr-42-patch");
}

#[tokio::test]
async fn readdir_pagination_and_readonly_guards() {
    let backend = Arc::new(MockBackend::sample());
    let vfs = GitHubVfs::new(backend);
    assert!(matches!(vfs.capabilities(), VFSCapabilities::ReadOnly));

    let root = vfs.root_dir();
    let acme = vfs.lookup(root, &fname("acme")).await.unwrap();
    let demo = vfs.lookup(acme, &fname("demo")).await.unwrap();

    // Paginate repo root 2 entries at a time.
    let mut collected = Vec::new();
    let mut cursor = 0;
    loop {
        let page = vfs.readdir(demo, cursor, 2).await.unwrap();
        for e in &page.entries {
            collected.push(String::from_utf8_lossy(e.name.as_ref()).into_owned());
            cursor = e.fileid;
        }
        if page.end {
            break;
        }
    }
    assert_eq!(
        collected,
        vec![
            ".branches",
            ".prs",
            ".tags",
            "README.md",
            "link_readme",
            "run.sh",
            "src",
            "vendor"
        ]
    );

    // Mutating operations must all return NFS3ERR_ROFS.
    assert!(matches!(
        vfs.setattr(demo, sattr3::default()).await,
        Err(nfsstat3::NFS3ERR_ROFS)
    ));
    assert!(matches!(
        vfs.write(demo, 0, b"x").await,
        Err(nfsstat3::NFS3ERR_ROFS)
    ));
    assert!(matches!(
        vfs.mkdir(demo, &fname("new")).await,
        Err(nfsstat3::NFS3ERR_ROFS)
    ));
    assert!(matches!(
        vfs.remove(demo, &fname("README.md")).await,
        Err(nfsstat3::NFS3ERR_ROFS)
    ));
    assert!(matches!(
        vfs.create_exclusive(demo, &fname("x")).await,
        Err(nfsstat3::NFS3ERR_ROFS)
    ));
}

#[tokio::test]
async fn a_ref_that_moved_is_followed_and_open_files_stay_on_the_old_commit() {
    let ttl = Duration::from_millis(100);
    let mut backend = MockBackend::sample();
    backend.ref_ttl = ttl;
    let mut pushed = backend.trees["commit_main"].clone();
    for e in pushed.iter_mut().filter(|e| e.path == "README.md") {
        e.sha = "blob_feat".into();
        e.size = Some(12);
    }
    backend.trees.insert("commit_new".into(), pushed.clone());
    let backend = Arc::new(backend);
    let vfs = GitHubVfs::new(backend.clone());

    let owner = vfs.lookup(vfs.root_dir(), &fname("acme")).await.unwrap();
    let old_root = vfs.lookup(owner, &fname("demo")).await.unwrap();
    let old_file = vfs.lookup(old_root, &fname("README.md")).await.unwrap();
    let (old_text, _) = vfs.read(old_file, 0, 1024).await.unwrap();

    // Nothing was pushed: asked once per TTL, same ids.
    tokio::time::sleep(ttl * 2).await;
    let before = backend.calls();
    for _ in 0..5 {
        assert_eq!(vfs.lookup(owner, &fname("demo")).await.unwrap(), old_root);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(backend.calls(), before + 1);

    *backend.moved.lock().unwrap() = Some(("commit_new".into(), pushed.clone()));

    // Looked at in the background, shown at the lookup after.
    tokio::time::sleep(ttl * 2).await;
    vfs.lookup(owner, &fname("demo")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let new_root = vfs.lookup(owner, &fname("demo")).await.unwrap();
    assert_ne!(new_root, old_root);
    assert_eq!(vfs.lookup(owner, &fname("demo")).await.unwrap(), new_root);
    let new_file = vfs.lookup(new_root, &fname("README.md")).await.unwrap();
    assert_eq!(vfs.read(new_file, 0, 1024).await.unwrap().0, b"feature-body");
    assert_eq!(vfs.read(old_file, 0, 1024).await.unwrap().0, old_text);
    assert_ne!(
        vfs.getattr(new_file).await.unwrap().mtime.nseconds,
        vfs.getattr(old_file).await.unwrap().mtime.nseconds
    );

    // After a long time without use the first lookup already has the new commit.
    *backend.moved.lock().unwrap() = Some(("commit_newer".into(), pushed));
    tokio::time::sleep(ttl * 6).await;
    assert_ne!(vfs.lookup(owner, &fname("demo")).await.unwrap(), new_root);
}
