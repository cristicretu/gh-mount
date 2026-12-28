use bytes::Bytes;
use dashmap::DashMap;
use lru::LruCache;
use serde::{Serialize, de::DeserializeOwned};
use std::future::Future;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

/// Byte-budgeted in-memory LRU cache for immutable Git blobs (keyed by blob SHA).
pub struct ByteLruCache {
    inner: Mutex<ByteLruInner>,
}

struct ByteLruInner {
    cache: LruCache<String, Bytes>,
    current_bytes: usize,
    max_bytes: usize,
}

impl ByteLruCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(ByteLruInner {
                cache: LruCache::unbounded(),
                current_bytes: 0,
                max_bytes: max_bytes.max(1024 * 1024),
            }),
        }
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        let mut guard = self.inner.lock().unwrap();
        guard.cache.get(key).cloned()
    }

    pub fn insert(&self, key: String, value: Bytes) {
        let mut guard = self.inner.lock().unwrap();
        let val_len = value.len();
        if val_len > guard.max_bytes {
            // Do not evict the entire cache for one gigantic binary file.
            return;
        }
        if let Some(prev) = guard.cache.put(key, value) {
            guard.current_bytes = guard.current_bytes.saturating_sub(prev.len());
        }
        guard.current_bytes += val_len;
        while guard.current_bytes > guard.max_bytes {
            if let Some((_, evicted)) = guard.cache.pop_lru() {
                guard.current_bytes = guard.current_bytes.saturating_sub(evicted.len());
            } else {
                break;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().cache.len()
    }

    pub fn total_bytes(&self) -> usize {
        self.inner.lock().unwrap().current_bytes
    }
}

/// Entry-count bounded in-memory LRU cache (used for immutable Git trees).
pub struct EntryLruCache<V: Clone> {
    inner: Mutex<LruCache<String, V>>,
}

impl<V: Clone> EntryLruCache<V> {
    pub fn new(cap: usize) -> Self {
        let cap = NonZeroUsize::new(cap.max(16)).unwrap();
        Self {
            inner: Mutex::new(LruCache::new(cap)),
        }
    }

    pub fn get(&self, key: &str) -> Option<V> {
        self.inner.lock().unwrap().get(key).cloned()
    }

    pub fn insert(&self, key: String, val: V) {
        self.inner.lock().unwrap().put(key, val);
    }
}

/// Optional content-addressed disk cache (`~/.cache/gh-mount`).
/// Stores immutable Git trees (`trees/<aa>/<sha>.json`) and blobs (`blobs/<aa>/<sha>`).
#[derive(Clone)]
pub struct DiskCache {
    root: Option<PathBuf>,
}

impl DiskCache {
    pub fn new(root: Option<PathBuf>) -> Self {
        Self { root }
    }

    pub fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    fn sharded_path(&self, kind: &str, key: &str, ext: &str) -> Option<PathBuf> {
        let root = self.root.as_ref()?;
        if key.len() < 4 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let shard = &key[..2];
        let filename = if ext.is_empty() {
            key.to_string()
        } else {
            format!("{key}.{ext}")
        };
        Some(root.join(kind).join(shard).join(filename))
    }

    pub async fn read_blob(&self, sha: &str) -> Option<Bytes> {
        let path = self.sharded_path("blobs", sha, "")?;
        let data = tokio::fs::read(&path).await.ok()?;
        Some(Bytes::from(data))
    }

    pub async fn write_blob(&self, sha: &str, data: &Bytes) {
        let Some(path) = self.sharded_path("blobs", sha, "") else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        // Atomic write via temp file + rename so concurrent readers never observe partial files.
        let tmp = path.with_extension(format!("tmp.{}", rand_suffix()));
        if tokio::fs::write(&tmp, data.as_ref()).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, &path).await;
        } else {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }

    pub async fn read_json<T: DeserializeOwned>(&self, kind: &str, sha: &str) -> Option<T> {
        let path = self.sharded_path(kind, sha, "json")?;
        let data = tokio::fs::read(&path).await.ok()?;
        serde_json::from_slice(&data).ok()
    }

    pub async fn write_json<T: Serialize>(&self, kind: &str, sha: &str, value: &T) {
        let Some(path) = self.sharded_path(kind, sha, "json") else {
            return;
        };
        let Ok(bytes) = serde_json::to_vec(value) else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        let tmp = path.with_extension(format!("tmp.{}", rand_suffix()));
        if tokio::fs::write(&tmp, &bytes).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, &path).await;
        } else {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }
}

fn rand_suffix() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let pid = std::process::id() as u64;
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    (pid << 32) ^ seq
}

/// Async singleflight coalescer: ensures concurrent callers requesting the same key
/// share a single underlying fetch instead of issuing duplicate HTTP calls.
pub struct SingleFlight<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    inflight: DashMap<K, broadcast::Sender<Result<V, String>>>,
}

impl<K, V> Default for SingleFlight<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> SingleFlight<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn new() -> Self {
        Self {
            inflight: DashMap::new(),
        }
    }

    pub async fn work<F, Fut, E>(&self, key: K, f: F) -> Result<V, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V, E>>,
        E: ToString,
    {
        // Fast path: join an already in-flight request if present.
        let mut rx_opt = None;
        let tx_owned = {
            match self.inflight.entry(key.clone()) {
                dashmap::mapref::entry::Entry::Occupied(entry) => {
                    rx_opt = Some(entry.get().subscribe());
                    None
                }
                dashmap::mapref::entry::Entry::Vacant(vacant) => {
                    let (tx, _) = broadcast::channel(1);
                    vacant.insert(tx.clone());
                    Some(tx)
                }
            }
        };

        if let Some(mut rx) = rx_opt {
            return match rx.recv().await {
                Ok(res) => res,
                Err(_) => Err("singleflight leader dropped".to_string()),
            };
        }

        let tx = tx_owned.expect("leader sender present");
        let _guard = RemoveOnDrop {
            map: &self.inflight,
            key: key.clone(),
        };

        let result = f().await.map_err(|e| e.to_string());
        let _ = tx.send(result.clone());
        result
    }
}

struct RemoveOnDrop<'a, K: Eq + Hash + Clone, V: Clone> {
    map: &'a DashMap<K, broadcast::Sender<Result<V, String>>>,
    key: K,
}

impl<K: Eq + Hash + Clone, V: Clone> Drop for RemoveOnDrop<'_, K, V> {
    fn drop(&mut self) {
        self.map.remove(&self.key);
    }
}

/// Shared cache bundle passed to the GitHub client.
pub struct CacheStore {
    pub blobs: ByteLruCache,
    pub trees: EntryLruCache<Arc<Vec<CachedTreeEntry>>>,
    pub disk: DiskCache,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct CachedTreeEntry {
    pub path: String,
    pub mode: String,
    pub kind: String,
    pub sha: String,
    pub size: Option<u64>,
}

impl CacheStore {
    pub fn new(max_blob_bytes: usize, disk_root: Option<PathBuf>) -> Self {
        Self {
            blobs: ByteLruCache::new(max_blob_bytes),
            trees: EntryLruCache::new(8192),
            disk: DiskCache::new(disk_root),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn byte_lru_evicts_over_budget() {
        let cache = ByteLruCache::new(1024 * 1024); // 1 MB floor
        let chunk = Bytes::from(vec![0u8; 600 * 1024]);
        cache.insert("a".into(), chunk.clone());
        cache.insert("b".into(), chunk.clone());
        assert!(cache.total_bytes() <= 1024 * 1024);
        assert!(cache.get("a").is_none());
        assert!(cache.get("b").is_some());
    }

    #[tokio::test]
    async fn disk_cache_roundtrip_blob_and_json() {
        let dir = tempfile::tempdir().unwrap();
        let disk = DiskCache::new(Some(dir.path().to_path_buf()));
        let sha = "a79543c10b2022bbe6bc557a4c2f945f3b959e9e";
        let payload = Bytes::from_static(b"hello github mount");
        disk.write_blob(sha, &payload).await;
        assert_eq!(disk.read_blob(sha).await, Some(payload));

        let entries = vec![CachedTreeEntry {
            path: "README".into(),
            mode: "100644".into(),
            kind: "blob".into(),
            sha: sha.into(),
            size: Some(18),
        }];
        disk.write_json("trees", sha, &entries).await;
        let loaded: Option<Vec<CachedTreeEntry>> = disk.read_json("trees", sha).await;
        assert_eq!(loaded, Some(entries));
    }

    #[tokio::test]
    async fn singleflight_coalesces_concurrent_requests() {
        let sf: Arc<SingleFlight<String, usize>> = Arc::new(SingleFlight::new());
        let calls = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..10 {
            let sf = sf.clone();
            let calls = calls.clone();
            handles.push(tokio::spawn(async move {
                sf.work("same-key".to_string(), || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    Ok::<usize, &str>(42)
                })
                .await
            }));
        }

        for h in handles {
            assert_eq!(h.await.unwrap(), Ok(42));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
