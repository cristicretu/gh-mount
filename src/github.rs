use crate::cache::{CacheStore, CachedTreeEntry, SingleFlight};
use crate::path_parse::is_full_sha;
use async_trait::async_trait;
use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, USER_AGENT};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::{debug, warn};

/// Percent-encode set for individual URL path segments (leaves unreserved RFC 3986 chars alone).
const PATH_SEGMENT_ENCODE: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'/')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'+');

fn encode_rel_path(rel_path: &str) -> String {
    rel_path
        .split('/')
        .map(|seg| utf8_percent_encode(seg, PATH_SEGMENT_ENCODE).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

#[derive(Debug, Error, Clone)]
pub enum BackendError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("rate limited by GitHub API")]
    RateLimited,
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("network/api error: {0}")]
    Io(String),
}

#[derive(Debug, Clone)]
pub struct ResolvedRepo {
    pub canon_owner: String,
    pub canon_repo: String,
    pub commit_sha: String,
    pub entries: Arc<Vec<CachedTreeEntry>>,
}

#[derive(Debug, Clone)]
pub struct PrHead {
    pub number: u64,
    pub head_sha: String,
    pub head_owner: String,
    pub head_repo: String,
}

#[async_trait]
pub trait RepoBackend: Send + Sync {
    async fn resolve_repo_root(
        &self,
        owner: &str,
        repo: &str,
        ref_spec: Option<&str>,
    ) -> Result<ResolvedRepo, BackendError>;

    /// Fetch a Git tree directory listing. When `hydrate_subtree` is true (used for
    /// deeper directories, depth >= 2), the backend may fetch `?recursive=1` to hydrate
    /// nested subdirectories in a single round-trip while falling back to non-recursive
    /// if GitHub marks the tree as truncated.
    async fn get_tree(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        tree_sha: &str,
        hydrate_subtree: bool,
    ) -> Result<Arc<Vec<CachedTreeEntry>>, BackendError>;

    async fn get_blob(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        rel_path: &str,
        blob_sha: &str,
    ) -> Result<Bytes, BackendError>;

    /// How long to trust where HEAD, a branch, a tag or a PR points.
    fn ref_ttl(&self) -> Duration {
        Duration::from_secs(60)
    }

    /// Synchronous RAM-only tree cache lookup (zero I/O, used for subtree read-ahead).
    fn get_cached_tree(&self, _tree_sha: &str) -> Option<Arc<Vec<CachedTreeEntry>>> {
        None
    }

    /// Told about every directory that is listed below the root of a commit. Whoever lists a second one is probably
    /// walking the repo (`find`, `rg`), and the backend may fetch all remaining listings at once in the background.
    fn listing_directory(
        self: Arc<Self>,
        _canon_owner: String,
        _canon_repo: String,
        _commit_sha: String,
        _tree_sha: String,
    ) {
    }

    /// Best-effort bounded background read-ahead for sibling blobs over HTTP/2.
    fn prefetch_blobs(
        self: Arc<Self>,
        _canon_owner: String,
        _canon_repo: String,
        _commit_sha: String,
        _items: Vec<(String, String)>,
    ) {
    }

    async fn list_owner_repos(&self, owner: &str) -> Result<Vec<String>, BackendError>;

    async fn list_branches(
        &self,
        canon_owner: &str,
        canon_repo: &str,
    ) -> Result<Vec<String>, BackendError>;

    async fn lookup_branch_prefix(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        prefix: &str,
    ) -> Result<Vec<String>, BackendError>;

    async fn list_tags(
        &self,
        canon_owner: &str,
        canon_repo: &str,
    ) -> Result<Vec<String>, BackendError>;

    async fn lookup_tag_prefix(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        prefix: &str,
    ) -> Result<Vec<String>, BackendError>;

    async fn list_open_prs(
        &self,
        canon_owner: &str,
        canon_repo: &str,
    ) -> Result<Vec<u64>, BackendError>;

    async fn resolve_pr(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        number: u64,
    ) -> Result<PrHead, BackendError>;
}

/// Resolve GitHub token from explicit flag, env vars, or `gh auth token`.
pub fn resolve_github_token(explicit: Option<String>) -> (Option<String>, &'static str) {
    if let Some(tok) = explicit.filter(|s| !s.trim().is_empty()) {
        return (Some(tok.trim().to_string()), "flag");
    }
    if let Ok(tok) = std::env::var("GITHUB_TOKEN") {
        let tok = tok.trim();
        if !tok.is_empty() {
            return (Some(tok.to_string()), "GITHUB_TOKEN");
        }
    }
    if let Ok(tok) = std::env::var("GH_TOKEN") {
        let tok = tok.trim();
        if !tok.is_empty() {
            return (Some(tok.to_string()), "GH_TOKEN");
        }
    }
    if let Ok(out) = std::process::Command::new("gh")
        .args(["auth", "token"])
        .output()
        && out.status.success()
            && let Ok(tok) = String::from_utf8(out.stdout) {
                let tok = tok.trim();
                if !tok.is_empty() {
                    return (Some(tok.to_string()), "gh-cli");
                }
            }
    (None, "anonymous")
}

struct TimedValue<T> {
    value: T,
    fetched_at: Instant,
    permanent: bool,
}

impl<T> TimedValue<T> {
    fn is_fresh(&self, ttl: Duration) -> bool {
        self.permanent || self.fetched_at.elapsed() < ttl
    }
}

pub struct GitHubBackend {
    api_client: reqwest::Client,
    raw_client: reqwest::Client,
    api_base: String,
    raw_base: String,
    token: Option<String>,
    cache: Arc<CacheStore>,
    ttl: Duration,
    negative_ttl: Duration,
    prefetch_sem: Arc<Semaphore>,
    /// Directories fetched per commit, see `listing_directory`.
    listed: DashMap<String, u32>,

    canonical_repos: DashMap<(String, String), (String, String)>,
    private_repos: DashSet<(String, String)>,
    root_cache: DashMap<String, TimedValue<ResolvedRepo>>,
    list_cache: DashMap<String, TimedValue<Vec<String>>>,
    pr_list_cache: DashMap<String, TimedValue<Vec<u64>>>,
    pr_cache: DashMap<String, TimedValue<PrHead>>,
    not_found_cache: DashMap<String, Instant>,

    sf_roots: SingleFlight<String, ResolvedRepo>,
    sf_trees: SingleFlight<String, Arc<Vec<CachedTreeEntry>>>,
    sf_blobs: SingleFlight<String, Bytes>,
    sf_lists: SingleFlight<String, Vec<String>>,
    sf_pr_lists: SingleFlight<String, Vec<u64>>,
    sf_prs: SingleFlight<String, PrHead>,
}

impl GitHubBackend {
    pub fn new(token: Option<String>, cache: Arc<CacheStore>, ttl: Duration) -> anyhow::Result<Self> {
        let mut api_headers = HeaderMap::new();
        api_headers.insert(USER_AGENT, HeaderValue::from_static("gh-mount/0.1"));
        api_headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        api_headers.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2022-11-28"),
        );
        if let Some(ref tok) = token {
            let val = HeaderValue::from_str(&format!("Bearer {tok}"))?;
            api_headers.insert(AUTHORIZATION, val);
        }

        let api_client = reqwest::Client::builder()
            .default_headers(api_headers)
            .tcp_nodelay(true)
            .http2_initial_stream_window_size(Some(2 * 1024 * 1024))
            .http2_initial_connection_window_size(Some(16 * 1024 * 1024))
            .http2_max_frame_size(Some(64 * 1024))
            .http2_keep_alive_interval(Some(Duration::from_secs(30)))
            .http2_keep_alive_while_idle(true)
            .pool_idle_timeout(None)
            .pool_max_idle_per_host(32)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()?;

        let mut raw_headers = HeaderMap::new();
        raw_headers.insert(USER_AGENT, HeaderValue::from_static("gh-mount/0.1"));
        let raw_client = reqwest::Client::builder()
            .default_headers(raw_headers)
            .tcp_nodelay(true)
            .http2_initial_stream_window_size(Some(2 * 1024 * 1024))
            .http2_initial_connection_window_size(Some(16 * 1024 * 1024))
            .http2_max_frame_size(Some(64 * 1024))
            .http2_keep_alive_interval(Some(Duration::from_secs(30)))
            .http2_keep_alive_while_idle(true)
            .pool_idle_timeout(None)
            .pool_max_idle_per_host(32)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()?;

        Ok(Self {
            api_client,
            raw_client,
            api_base: "https://api.github.com".to_string(),
            raw_base: "https://raw.githubusercontent.com".to_string(),
            token,
            cache,
            ttl,
            negative_ttl: Duration::from_secs(30),
            prefetch_sem: Arc::new(Semaphore::new(48)),
            listed: DashMap::new(),
            canonical_repos: DashMap::new(),
            private_repos: DashSet::new(),
            root_cache: DashMap::new(),
            list_cache: DashMap::new(),
            pr_list_cache: DashMap::new(),
            pr_cache: DashMap::new(),
            not_found_cache: DashMap::new(),
            sf_roots: SingleFlight::new(),
            sf_trees: SingleFlight::new(),
            sf_blobs: SingleFlight::new(),
            sf_lists: SingleFlight::new(),
            sf_pr_lists: SingleFlight::new(),
            sf_prs: SingleFlight::new(),
        })
    }

    /// Fire non-blocking startup warmups so DNS + TCP + TLS 1.3 + HTTP/2 connections
    /// to both `api.github.com` and `raw.githubusercontent.com` are hot before the
    /// user's first command.
    pub fn warm_connections(&self) {
        let api = self.api_client.clone();
        let api_url = format!("{}/zen", self.api_base);
        tokio::spawn(async move {
            let _ = api.head(&api_url).send().await;
        });

        let raw = self.raw_client.clone();
        // Use a non-redirecting path so raw_client warms raw.githubusercontent.com
        // directly without following a 301 redirect to github.com.
        let raw_url = format!("{}/robots.txt", self.raw_base);
        tokio::spawn(async move {
            let _ = raw.head(&raw_url).send().await;
        });
    }

    fn canonicalize(&self, owner: &str, repo: &str) -> (String, String) {
        let key = (owner.to_ascii_lowercase(), repo.to_ascii_lowercase());
        if let Some(mapped) = self.canonical_repos.get(&key) {
            return mapped.value().clone();
        }
        (owner.to_string(), repo.to_string())
    }

    fn record_canonical(&self, orig_owner: &str, orig_repo: &str, api_url: &str) -> (String, String) {
        if let Some((canon_o, canon_r)) = parse_owner_repo_from_api_url(api_url) {
            if !canon_o.eq_ignore_ascii_case(orig_owner) || !canon_r.eq_ignore_ascii_case(orig_repo)
            {
                debug!("cached repo redirect {orig_owner}/{orig_repo} -> {canon_o}/{canon_r}");
            }
            self.canonical_repos.insert(
                (
                    orig_owner.to_ascii_lowercase(),
                    orig_repo.to_ascii_lowercase(),
                ),
                (canon_o.clone(), canon_r.clone()),
            );
            return (canon_o, canon_r);
        }
        (orig_owner.to_string(), orig_repo.to_string())
    }

    fn is_negatively_cached(&self, key: &str) -> bool {
        if let Some(ts) = self.not_found_cache.get(key) {
            if ts.elapsed() < self.negative_ttl {
                return true;
            }
            drop(ts);
            self.not_found_cache.remove(key);
        }
        false
    }

    fn mark_not_found(&self, key: String) {
        self.not_found_cache.insert(key, Instant::now());
    }

    fn map_status(resp: &reqwest::Response, context: &str) -> BackendError {
        let status = resp.status();
        if status == StatusCode::NOT_FOUND || status == StatusCode::UNPROCESSABLE_ENTITY {
            return BackendError::NotFound(context.to_string());
        }
        if status == StatusCode::TOO_MANY_REQUESTS {
            warn!("GitHub API rate limit exceeded ({context})");
            return BackendError::RateLimited;
        }
        if status == StatusCode::FORBIDDEN {
            if let Some(rem) = resp.headers().get("x-ratelimit-remaining")
                && rem.to_str().ok() == Some("0") {
                    warn!("GitHub API rate limit exhausted ({context}); set GITHUB_TOKEN or run `gh auth login`");
                    return BackendError::RateLimited;
                }
            return BackendError::Unauthorized(context.to_string());
        }
        if status == StatusCode::UNAUTHORIZED {
            return BackendError::Unauthorized(context.to_string());
        }
        BackendError::Io(format!("HTTP {status} for {context}"))
    }

    async fn fetch_blob_via_api(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        blob_sha: &str,
    ) -> Result<Bytes, BackendError> {
        let url = format!(
            "{}/repos/{}/{}/git/blobs/{}",
            self.api_base, canon_owner, canon_repo, blob_sha
        );
        let resp = self
            .api_client
            .get(&url)
            .header(ACCEPT, "application/vnd.github.raw+json")
            .send()
            .await
            .map_err(|e| BackendError::Io(e.to_string()))?;

        if !resp.status().is_success() {
            return Err(Self::map_status(&resp, &url));
        }
        resp.bytes()
            .await
            .map_err(|e| BackendError::Io(e.to_string()))
    }

    async fn fetch_tree_raw(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        tree_sha: &str,
        recursive: bool,
    ) -> Result<GitTreeResponse, BackendError> {
        let url = if recursive {
            format!(
                "{}/repos/{}/{}/git/trees/{}?recursive=1",
                self.api_base, canon_owner, canon_repo, tree_sha
            )
        } else {
            format!(
                "{}/repos/{}/{}/git/trees/{}",
                self.api_base, canon_owner, canon_repo, tree_sha
            )
        };
        debug!("GET {url}");
        let resp = self
            .api_client
            .get(&url)
            .send()
            .await
            .map_err(|e| BackendError::Io(e.to_string()))?;

        if !resp.status().is_success() {
            return Err(Self::map_status(&resp, &url));
        }

        resp.json()
            .await
            .map_err(|e| BackendError::Io(e.to_string()))
    }

    /// Caches the listing of every directory in a `?recursive=1` answer and returns the one of its root.
    fn store_recursive_tree(
        &self,
        root_sha: &str,
        items: Vec<GitTreeItem>,
    ) -> Arc<Vec<CachedTreeEntry>> {
        let split = split_recursive_tree(root_sha, items);
        let root = split.get(root_sha).cloned().unwrap_or_default();
        for (sha, entries) in split {
            self.cache.trees.insert(sha.clone(), entries.clone());
            self.cache.disk.write_json_bg("trees", sha, entries);
        }
        root
    }
}

fn parse_owner_repo_from_api_url(url_str: &str) -> Option<(String, String)> {
    let parsed = url::Url::parse(url_str).ok()?;
    let mut segs = parsed.path_segments()?;
    if segs.next()? != "repos" {
        return None;
    }
    let owner = segs.next()?.to_string();
    let repo = segs.next()?.to_string();
    if owner.is_empty() || repo.is_empty() {
        return None;
    }
    Some((owner, repo))
}

#[derive(Deserialize)]
struct GitTreeResponse {
    sha: String,
    #[serde(default)]
    url: String,
    #[serde(default)]
    tree: Vec<GitTreeItem>,
    #[serde(default)]
    truncated: bool,
}

#[derive(Deserialize)]
struct GitTreeItem {
    path: String,
    mode: String,
    #[serde(rename = "type")]
    kind: String,
    sha: String,
    size: Option<u64>,
}

#[derive(Deserialize)]
struct RepoItem {
    name: String,
}

#[derive(Deserialize)]
struct NamedRefItem {
    name: String,
}

#[derive(Deserialize)]
struct MatchingRefItem {
    #[serde(rename = "ref")]
    ref_name: String,
}

#[derive(Deserialize)]
struct PullDetail {
    number: u64,
    head: PullHeadRef,
}

#[derive(Deserialize)]
struct PullHeadRef {
    sha: String,
    repo: Option<PullHeadRepo>,
}

#[derive(Deserialize)]
struct PullHeadRepo {
    full_name: String,
}

fn to_cached_entries(items: Vec<GitTreeItem>) -> Arc<Vec<CachedTreeEntry>> {
    let mut out: Vec<CachedTreeEntry> = items
        .into_iter()
        .map(|i| CachedTreeEntry {
            path: i.path,
            mode: i.mode,
            kind: i.kind,
            sha: i.sha,
            size: i.size,
        })
        .collect();
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Arc::new(out)
}

/// Split a non-truncated `?recursive=1` Git tree response rooted at `root_sha`
/// into per-directory `tree_sha -> sorted Vec<CachedTreeEntry>` maps so every
/// nested subdirectory is cached in a single HTTP round-trip.
fn split_recursive_tree(
    root_sha: &str,
    items: Vec<GitTreeItem>,
) -> HashMap<String, Arc<Vec<CachedTreeEntry>>> {
    let mut dir_path_to_sha: HashMap<String, String> = HashMap::new();
    dir_path_to_sha.insert(String::new(), root_sha.to_string());

    for item in &items {
        if item.kind == "tree" {
            dir_path_to_sha.insert(item.path.clone(), item.sha.clone());
        }
    }

    // Directories with the same content share one sha, so only the first of them fills the bucket
    let mut filled_by: HashMap<String, String> = HashMap::new();
    let mut buckets: HashMap<String, Vec<CachedTreeEntry>> =
        HashMap::with_capacity(dir_path_to_sha.len());
    for sha in dir_path_to_sha.values() {
        buckets.entry(sha.clone()).or_default();
    }

    for item in items {
        let (parent_path, base_name) = match item.path.rsplit_once('/') {
            Some((p, name)) => (p, name),
            None => ("", item.path.as_str()),
        };
        let Some(parent_sha) = dir_path_to_sha.get(parent_path) else {
            continue;
        };
        if filled_by
            .entry(parent_sha.clone())
            .or_insert_with(|| parent_path.to_string())
            .as_str()
            != parent_path
        {
            continue;
        }
        buckets
            .entry(parent_sha.clone())
            .or_default()
            .push(CachedTreeEntry {
                path: base_name.to_string(),
                mode: item.mode,
                kind: item.kind,
                sha: item.sha,
                size: item.size,
            });
    }

    let mut out = HashMap::with_capacity(buckets.len());
    for (sha, mut entries) in buckets {
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        out.insert(sha, Arc::new(entries));
    }
    out
}

#[async_trait]
impl RepoBackend for GitHubBackend {
    fn ref_ttl(&self) -> Duration {
        // Without a token GitHub answers 60 requests an hour, too few to look every minute
        if self.token.is_some() {
            self.ttl
        } else {
            self.ttl.max(Duration::from_secs(600))
        }
    }

    async fn resolve_repo_root(
        &self,
        owner: &str,
        repo: &str,
        ref_spec: Option<&str>,
    ) -> Result<ResolvedRepo, BackendError> {
        let ref_name = ref_spec.unwrap_or("HEAD");
        let cache_key = format!(
            "root:{}/{}:{}",
            owner.to_ascii_lowercase(),
            repo.to_ascii_lowercase(),
            ref_name
        );

        if let Some(hit) = self.root_cache.get(&cache_key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        if self.is_negatively_cached(&cache_key) {
            return Err(BackendError::NotFound(cache_key));
        }

        let owner_s = owner.to_string();
        let repo_s = repo.to_string();
        let ref_s = ref_name.to_string();
        let cache_key_clone = cache_key.clone();

        let res = self
            .sf_roots
            .work(cache_key.clone(), || async move {
                let (req_owner, req_repo) = self.canonicalize(&owner_s, &repo_s);
                let encoded_ref = encode_rel_path(&ref_s);
                let url = format!(
                    "{}/repos/{}/{}/git/trees/{}",
                    self.api_base, req_owner, req_repo, encoded_ref
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;

                if !resp.status().is_success() {
                    let err = Self::map_status(&resp, &url);
                    if matches!(err, BackendError::NotFound(_)) {
                        self.mark_not_found(cache_key_clone.clone());
                    }
                    return Err(err);
                }

                let final_url = resp.url().to_string();
                let body: GitTreeResponse = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;

                let canonical_src = if !body.url.is_empty() {
                    body.url.as_str()
                } else {
                    final_url.as_str()
                };
                let (canon_owner, canon_repo) =
                    self.record_canonical(&owner_s, &repo_s, canonical_src);

                let entries = to_cached_entries(body.tree);
                self.cache.trees.insert(body.sha.clone(), entries.clone());
                self.cache
                    .disk
                    .write_json_bg("trees", body.sha.clone(), entries.clone());

                let resolved = ResolvedRepo {
                    canon_owner,
                    canon_repo,
                    commit_sha: body.sha,
                    entries,
                };
                self.root_cache.insert(
                    cache_key_clone,
                    TimedValue {
                        value: resolved.clone(),
                        fetched_at: Instant::now(),
                        permanent: is_full_sha(&ref_s),
                    },
                );
                Ok::<ResolvedRepo, BackendError>(resolved)
            })
            .await;

        res.map_err(parse_sf_err)
    }

    async fn get_tree(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        tree_sha: &str,
        hydrate_subtree: bool,
    ) -> Result<Arc<Vec<CachedTreeEntry>>, BackendError> {
        if let Some(hit) = self.cache.trees.get(tree_sha) {
            return Ok(hit);
        }

        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let sha_s = tree_sha.to_string();

        let res = self
            .sf_trees
            .work(sha_s.clone(), || async move {
                if let Some(hit) = self.cache.trees.get(&sha_s) {
                    return Ok::<Arc<Vec<CachedTreeEntry>>, BackendError>(hit);
                }
                if let Some(mut disk_hit) = self
                    .cache
                    .disk
                    .read_json::<Vec<CachedTreeEntry>>("trees", &sha_s)
                    .await
                {
                    // Up to 0.1.2 a directory that occurs several times in a repo was saved with its files repeated
                    disk_hit.dedup_by(|a, b| a.path == b.path);
                    let arc = Arc::new(disk_hit);
                    self.cache.trees.insert(sha_s.clone(), arc.clone());
                    return Ok::<Arc<Vec<CachedTreeEntry>>, BackendError>(arc);
                }
                if hydrate_subtree {
                    let body = self
                        .fetch_tree_raw(&owner_s, &repo_s, &sha_s, true)
                        .await?;
                    if !body.truncated {
                        let root_entries = self.store_recursive_tree(&sha_s, body.tree);
                        return Ok::<Arc<Vec<CachedTreeEntry>>, BackendError>(root_entries);
                    }
                    debug!("recursive tree {sha_s} truncated; falling back to non-recursive");
                }

                let body = self
                    .fetch_tree_raw(&owner_s, &repo_s, &sha_s, false)
                    .await?;
                let entries = to_cached_entries(body.tree);
                self.cache.trees.insert(sha_s.clone(), entries.clone());
                self.cache
                    .disk
                    .write_json_bg("trees", sha_s, entries.clone());
                Ok::<Arc<Vec<CachedTreeEntry>>, BackendError>(entries)
            })
            .await;

        res.map_err(parse_sf_err)
    }

    async fn get_blob(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        commit_sha: &str,
        rel_path: &str,
        blob_sha: &str,
    ) -> Result<Bytes, BackendError> {
        if let Some(hit) = self.cache.blobs.get(blob_sha) {
            return Ok(hit);
        }

        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let commit_s = commit_sha.to_string();
        let path_s = rel_path.to_string();
        let sha_s = blob_sha.to_string();

        let res = self
            .sf_blobs
            .work(sha_s.clone(), || async move {
                if let Some(hit) = self.cache.blobs.get(&sha_s) {
                    return Ok::<Bytes, BackendError>(hit);
                }
                if let Some(disk_hit) = self.cache.disk.read_blob(&sha_s).await {
                    self.cache
                        .blobs
                        .insert(sha_s.clone(), disk_hit.clone());
                    return Ok::<Bytes, BackendError>(disk_hit);
                }
                let repo_key = (
                    owner_s.to_ascii_lowercase(),
                    repo_s.to_ascii_lowercase(),
                );
                let is_private = self.private_repos.contains(&repo_key);

                let bytes = if !is_private && !path_s.is_empty() && !commit_s.is_empty() {
                    let encoded_path = encode_rel_path(&path_s);
                    let raw_url = format!(
                        "{}/{}/{}/{}/{}",
                        self.raw_base, owner_s, repo_s, commit_s, encoded_path
                    );
                    debug!("GET {raw_url}");
                    let raw_resp = self.raw_client.get(&raw_url).send().await;
                    match raw_resp {
                        Ok(r) if r.status().is_success() => r
                            .bytes()
                            .await
                            .map_err(|e| BackendError::Io(e.to_string()))?,
                        Ok(r) if r.status() == StatusCode::NOT_FOUND
                            || r.status() == StatusCode::UNAUTHORIZED
                            || r.status() == StatusCode::FORBIDDEN =>
                        {
                            let api_bytes = self
                                .fetch_blob_via_api(&owner_s, &repo_s, &sha_s)
                                .await?;
                            if self.token.is_some() {
                                self.private_repos.insert(repo_key);
                            }
                            api_bytes
                        }
                        Ok(r) => {
                            debug!(
                                "raw CDN returned {} for {raw_url}, falling back to Git Blobs API",
                                r.status()
                            );
                            self.fetch_blob_via_api(&owner_s, &repo_s, &sha_s).await?
                        }
                        Err(_) => self.fetch_blob_via_api(&owner_s, &repo_s, &sha_s).await?,
                    }
                } else {
                    self.fetch_blob_via_api(&owner_s, &repo_s, &sha_s).await?
                };

                self.cache.blobs.insert(sha_s.clone(), bytes.clone());
                self.cache.disk.write_blob_bg(sha_s, bytes.clone());
                Ok::<Bytes, BackendError>(bytes)
            })
            .await;

        res.map_err(parse_sf_err)
    }

    fn get_cached_tree(&self, tree_sha: &str) -> Option<Arc<Vec<CachedTreeEntry>>> {
        self.cache.trees.get(tree_sha)
    }

    fn listing_directory(
        self: Arc<Self>,
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        tree_sha: String,
    ) {
        if self.cache.trees.get(&tree_sha).is_some() {
            return;
        }
        tokio::spawn(async move {
            let on_disk: Option<Vec<CachedTreeEntry>> =
                self.cache.disk.read_json("trees", &tree_sha).await;
            if on_disk.is_some() {
                return;
            }
            let nth = {
                let mut n = self.listed.entry(commit_sha.clone()).or_insert(0);
                *n += 1;
                *n
            };
            if nth != 2 {
                return;
            }
            match self.fetch_tree_raw(&canon_owner, &canon_repo, &commit_sha, true).await {
                Ok(body) if !body.truncated => {
                    self.store_recursive_tree(&commit_sha, body.tree);
                }
                // Too big for one answer, so it stays one request per directory
                Ok(_) => debug!("recursive tree of {commit_sha} truncated"),
                Err(e) => debug!("recursive tree of {commit_sha} failed: {e}"),
            }
        });
    }

    fn prefetch_blobs(
        self: Arc<Self>,
        canon_owner: String,
        canon_repo: String,
        commit_sha: String,
        items: Vec<(String, String)>,
    ) {
        let repo_key = (
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase(),
        );
        // Never speculatively prefetch on private repos (preserves API rate limit).
        if self.private_repos.contains(&repo_key) || commit_sha.is_empty() {
            return;
        }
        for (rel_path, blob_sha) in items {
            if self.cache.blobs.get(&blob_sha).is_some() {
                continue;
            }
            let this = self.clone();
            let o = canon_owner.clone();
            let r = canon_repo.clone();
            let c = commit_sha.clone();
            tokio::spawn(async move {
                let Ok(_permit) = this.prefetch_sem.clone().acquire_owned().await else {
                    return;
                };
                if this.cache.blobs.get(&blob_sha).is_some() {
                    return;
                }
                let _ = this.get_blob(&o, &r, &c, &rel_path, &blob_sha).await;
            });
        }
    }

    async fn list_owner_repos(&self, owner: &str) -> Result<Vec<String>, BackendError> {
        let key = format!("owner-repos:{}", owner.to_ascii_lowercase());
        if let Some(hit) = self.list_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        let owner_s = owner.to_string();
        let key_c = key.clone();
        let res = self
            .sf_lists
            .work(key, || async move {
                let url = format!(
                    "{}/users/{}/repos?per_page=100&sort=pushed",
                    self.api_base, owner_s
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(Self::map_status(&resp, &url));
                }
                let items: Vec<RepoItem> = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let mut names: Vec<String> = items.into_iter().map(|r| r.name).collect();
                names.sort();
                self.list_cache.insert(
                    key_c,
                    TimedValue {
                        value: names.clone(),
                        fetched_at: Instant::now(),
                        permanent: false,
                    },
                );
                Ok::<Vec<String>, BackendError>(names)
            })
            .await;
        res.map_err(parse_sf_err)
    }

    async fn list_branches(
        &self,
        canon_owner: &str,
        canon_repo: &str,
    ) -> Result<Vec<String>, BackendError> {
        let key = format!(
            "branches:{}/{}",
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase()
        );
        if let Some(hit) = self.list_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let key_c = key.clone();
        let res = self
            .sf_lists
            .work(key, || async move {
                let url = format!(
                    "{}/repos/{}/{}/branches?per_page=100",
                    self.api_base, owner_s, repo_s
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(Self::map_status(&resp, &url));
                }
                let items: Vec<NamedRefItem> = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let mut names: Vec<String> = items.into_iter().map(|b| b.name).collect();
                names.sort();
                self.list_cache.insert(
                    key_c,
                    TimedValue {
                        value: names.clone(),
                        fetched_at: Instant::now(),
                        permanent: false,
                    },
                );
                Ok::<Vec<String>, BackendError>(names)
            })
            .await;
        res.map_err(parse_sf_err)
    }

    async fn lookup_branch_prefix(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        prefix: &str,
    ) -> Result<Vec<String>, BackendError> {
        let key = format!(
            "branch-prefix:{}/{}:{}",
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase(),
            prefix
        );
        if let Some(hit) = self.list_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let prefix_s = prefix.to_string();
        let key_c = key.clone();
        let res = self
            .sf_lists
            .work(key, || async move {
                let encoded = encode_rel_path(&prefix_s);
                let url = format!(
                    "{}/repos/{}/{}/git/matching-refs/heads/{}",
                    self.api_base, owner_s, repo_s, encoded
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(Self::map_status(&resp, &url));
                }
                let items: Vec<MatchingRefItem> = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let names: Vec<String> = items
                    .into_iter()
                    .filter_map(|r| r.ref_name.strip_prefix("refs/heads/").map(|s| s.to_string()))
                    .collect();
                self.list_cache.insert(
                    key_c,
                    TimedValue {
                        value: names.clone(),
                        fetched_at: Instant::now(),
                        permanent: false,
                    },
                );
                Ok::<Vec<String>, BackendError>(names)
            })
            .await;
        res.map_err(parse_sf_err)
    }

    async fn list_tags(
        &self,
        canon_owner: &str,
        canon_repo: &str,
    ) -> Result<Vec<String>, BackendError> {
        let key = format!(
            "tags:{}/{}",
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase()
        );
        if let Some(hit) = self.list_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let key_c = key.clone();
        let res = self
            .sf_lists
            .work(key, || async move {
                let url = format!(
                    "{}/repos/{}/{}/tags?per_page=100",
                    self.api_base, owner_s, repo_s
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(Self::map_status(&resp, &url));
                }
                let items: Vec<NamedRefItem> = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let mut names: Vec<String> = items.into_iter().map(|t| t.name).collect();
                names.sort();
                self.list_cache.insert(
                    key_c,
                    TimedValue {
                        value: names.clone(),
                        fetched_at: Instant::now(),
                        permanent: false,
                    },
                );
                Ok::<Vec<String>, BackendError>(names)
            })
            .await;
        res.map_err(parse_sf_err)
    }

    async fn lookup_tag_prefix(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        prefix: &str,
    ) -> Result<Vec<String>, BackendError> {
        let key = format!(
            "tag-prefix:{}/{}:{}",
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase(),
            prefix
        );
        if let Some(hit) = self.list_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let prefix_s = prefix.to_string();
        let key_c = key.clone();
        let res = self
            .sf_lists
            .work(key, || async move {
                let encoded = encode_rel_path(&prefix_s);
                let url = format!(
                    "{}/repos/{}/{}/git/matching-refs/tags/{}",
                    self.api_base, owner_s, repo_s, encoded
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(Self::map_status(&resp, &url));
                }
                let items: Vec<MatchingRefItem> = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let names: Vec<String> = items
                    .into_iter()
                    .filter_map(|r| r.ref_name.strip_prefix("refs/tags/").map(|s| s.to_string()))
                    .collect();
                self.list_cache.insert(
                    key_c,
                    TimedValue {
                        value: names.clone(),
                        fetched_at: Instant::now(),
                        permanent: false,
                    },
                );
                Ok::<Vec<String>, BackendError>(names)
            })
            .await;
        res.map_err(parse_sf_err)
    }

    async fn list_open_prs(
        &self,
        canon_owner: &str,
        canon_repo: &str,
    ) -> Result<Vec<u64>, BackendError> {
        let key = format!(
            "prs:{}/{}",
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase()
        );
        if let Some(hit) = self.pr_list_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let key_c = key.clone();
        let res = self
            .sf_pr_lists
            .work(key, || async move {
                let url = format!(
                    "{}/repos/{}/{}/pulls?state=open&per_page=100",
                    self.api_base, owner_s, repo_s
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(Self::map_status(&resp, &url));
                }
                // Reuse PullDetail to pre-populate pr_cache for all 100 listed PRs
                // so opening `.prs/<num>` afterwards requires 0 extra API calls.
                let items: Vec<PullDetail> = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let now = Instant::now();
                let mut nums = Vec::with_capacity(items.len());
                for detail in items {
                    let (head_owner, head_repo) = detail
                        .head
                        .repo
                        .and_then(|r| {
                            r.full_name
                                .split_once('/')
                                .map(|(o, n)| (o.to_string(), n.to_string()))
                        })
                        .unwrap_or_else(|| (owner_s.clone(), repo_s.clone()));
                    let pr_key = format!(
                        "pr:{}/{}#{}",
                        owner_s.to_ascii_lowercase(),
                        repo_s.to_ascii_lowercase(),
                        detail.number
                    );
                    self.pr_cache.insert(
                        pr_key,
                        TimedValue {
                            value: PrHead {
                                number: detail.number,
                                head_sha: detail.head.sha,
                                head_owner,
                                head_repo,
                            },
                            fetched_at: now,
                            permanent: false,
                        },
                    );
                    nums.push(detail.number);
                }
                nums.sort_unstable();
                self.pr_list_cache.insert(
                    key_c,
                    TimedValue {
                        value: nums.clone(),
                        fetched_at: now,
                        permanent: false,
                    },
                );
                Ok::<Vec<u64>, BackendError>(nums)
            })
            .await;
        res.map_err(parse_sf_err)
    }

    async fn resolve_pr(
        &self,
        canon_owner: &str,
        canon_repo: &str,
        number: u64,
    ) -> Result<PrHead, BackendError> {
        let key = format!(
            "pr:{}/{}#{}",
            canon_owner.to_ascii_lowercase(),
            canon_repo.to_ascii_lowercase(),
            number
        );
        if let Some(hit) = self.pr_cache.get(&key)
            && hit.is_fresh(self.ttl) {
                return Ok(hit.value.clone());
            }
        if self.is_negatively_cached(&key) {
            return Err(BackendError::NotFound(key));
        }

        let owner_s = canon_owner.to_string();
        let repo_s = canon_repo.to_string();
        let key_c = key.clone();
        let res = self
            .sf_prs
            .work(key, || async move {
                let url = format!(
                    "{}/repos/{}/{}/pulls/{}",
                    self.api_base, owner_s, repo_s, number
                );
                debug!("GET {url}");
                let resp = self
                    .api_client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                if !resp.status().is_success() {
                    let err = Self::map_status(&resp, &url);
                    if matches!(err, BackendError::NotFound(_)) {
                        self.mark_not_found(key_c.clone());
                    }
                    return Err(err);
                }
                let detail: PullDetail = resp
                    .json()
                    .await
                    .map_err(|e| BackendError::Io(e.to_string()))?;
                let (head_owner, head_repo) = detail
                    .head
                    .repo
                    .and_then(|r| {
                        r.full_name
                            .split_once('/')
                            .map(|(o, n)| (o.to_string(), n.to_string()))
                    })
                    .unwrap_or_else(|| (owner_s.clone(), repo_s.clone()));
                let head = PrHead {
                    number: detail.number,
                    head_sha: detail.head.sha,
                    head_owner,
                    head_repo,
                };
                self.pr_cache.insert(
                    key_c,
                    TimedValue {
                        value: head.clone(),
                        fetched_at: Instant::now(),
                        permanent: false,
                    },
                );
                Ok::<PrHead, BackendError>(head)
            })
            .await;
        res.map_err(parse_sf_err)
    }
}

fn parse_sf_err(msg: String) -> BackendError {
    if msg.starts_with("not found:") {
        BackendError::NotFound(msg)
    } else if msg.contains("rate limited") {
        BackendError::RateLimited
    } else if msg.starts_with("unauthorized:") {
        BackendError::Unauthorized(msg)
    } else {
        BackendError::Io(msg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_canonical_owner_repo_from_api_url() {
        assert_eq!(
            parse_owner_repo_from_api_url(
                "https://api.github.com/repos/react/react/git/trees/7aa5dda"
            ),
            Some(("react".into(), "react".into()))
        );
        assert_eq!(
            parse_owner_repo_from_api_url("https://api.github.com/repositories/10270250/git/trees/x"),
            None
        );
    }

    #[test]
    fn encodes_path_segments_preserving_slashes() {
        assert_eq!(
            encode_rel_path("src/hello world/a#b.txt"),
            "src/hello%20world/a%23b.txt"
        );
        assert_eq!(encode_rel_path("README"), "README");
    }

    #[test]
    fn splits_recursive_tree_into_per_directory_sha_buckets() {
        let items = vec![
            GitTreeItem {
                path: "index.js".into(),
                mode: "100644".into(),
                kind: "blob".into(),
                sha: "b_idx".into(),
                size: Some(10),
            },
            GitTreeItem {
                path: "src".into(),
                mode: "040000".into(),
                kind: "tree".into(),
                sha: "t_src".into(),
                size: None,
            },
            GitTreeItem {
                path: "src/jsx".into(),
                mode: "040000".into(),
                kind: "tree".into(),
                sha: "t_jsx".into(),
                size: None,
            },
            GitTreeItem {
                path: "src/jsx/React.js".into(),
                mode: "100644".into(),
                kind: "blob".into(),
                sha: "b_react".into(),
                size: Some(42),
            },
            GitTreeItem {
                path: "src/a.js".into(),
                mode: "100644".into(),
                kind: "blob".into(),
                sha: "b_a".into(),
                size: Some(5),
            },
        ];

        let split = split_recursive_tree("t_root", items);
        assert_eq!(split.len(), 3);
        let root = split.get("t_root").unwrap();
        assert_eq!(
            root.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            vec!["index.js", "src"]
        );
        let src = split.get("t_src").unwrap();
        assert_eq!(
            src.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            vec!["a.js", "jsx"]
        );
        let jsx = split.get("t_jsx").unwrap();
        assert_eq!(
            jsx.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            vec!["React.js"]
        );
    }

    #[test]
    fn directories_with_the_same_content_list_it_once() {
        let item = |path: &str, kind: &str, sha: &str| GitTreeItem {
            path: path.into(),
            mode: if kind == "tree" { "040000" } else { "100644" }.into(),
            kind: kind.into(),
            sha: sha.into(),
            size: None,
        };
        let split = split_recursive_tree(
            "t_root",
            vec![
                item("a", "tree", "t_same"),
                item("a/one.svg", "blob", "b1"),
                item("a/two.svg", "blob", "b2"),
                item("b", "tree", "t_same"),
                item("b/one.svg", "blob", "b1"),
                item("b/two.svg", "blob", "b2"),
            ],
        );
        let names = |sha: &str| split[sha].iter().map(|e| e.path.clone()).collect::<Vec<_>>();
        assert_eq!(names("t_same"), ["one.svg", "two.svg"]);
        assert_eq!(names("t_root"), ["a", "b"]);
    }
}
