use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use lru::LruCache;
use serde::{Serialize, de::DeserializeOwned};
use std::future::Future;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::{Semaphore, broadcast};

const LRU_SHARDS: usize = 16;

#[inline]
fn shard_index(key: &str) -> usize {
    let bytes = key.as_bytes();
    if bytes.is_empty() {
        return 0;
    }
    // Hex SHAs have uniform distribution in the first byte; mix first + last byte
    // so non-hex keys also spread evenly across all 16 shards.
    let b0 = bytes[0];
    let b1 = bytes[bytes.len() - 1];
    let nib = match b0 {
        b'0'..=b'9' => (b0 - b'0') as usize,
        b'a'..=b'f' => (b0 - b'a' + 10) as usize,
        b'A'..=b'F' => (b0 - b'A' + 10) as usize,
        _ => (b0 as usize) ^ (b1 as usize),
    };
    nib & (LRU_SHARDS - 1)
}

/// 16-shard byte-budgeted in-memory LRU cache for immutable Git blobs (keyed by blob SHA).
/// Sharding eliminates cross-thread mutex contention during parallel reads (e.g. `rg`).
pub struct ByteLruCache {
    shards: [Mutex<ByteLruInner>; LRU_SHARDS],
}

struct ByteLruInner {
    cache: LruCache<String, Bytes>,
    current_bytes: usize,
    max_bytes: usize,
}

impl ByteLruCache {
    pub fn new(max_bytes: usize) -> Self {
        let total = max_bytes.max(1024 * 1024);
        let per_shard = (total / LRU_SHARDS).max(64 * 1024);
        let shards = std::array::from_fn(|_| {
            Mutex::new(ByteLruInner {
                cache: LruCache::unbounded(),
                current_bytes: 0,
                max_bytes: per_shard,
            })
        });
        Self { shards }
    }

    #[inline]
    pub fn get(&self, key: &str) -> Option<Bytes> {
        let mut guard = self.shards[shard_index(key)].lock().unwrap();
        guard.cache.get(key).cloned()
    }

    pub fn insert(&self, key: String, value: Bytes) {
        let idx = shard_index(&key);
        let mut guard = self.shards[idx].lock().unwrap();
        let val_len = value.len();
        if val_len > guard.max_bytes {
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
        self.shards.iter().map(|s| s.lock().unwrap().cache.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn total_bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().unwrap().current_bytes)
            .sum()
    }
}

/// 16-shard entry-count bounded in-memory LRU cache (used for immutable Git trees).
pub struct EntryLruCache<V: Clone> {
    shards: [Mutex<LruCache<String, V>>; LRU_SHARDS],
}

impl<V: Clone> EntryLruCache<V> {
    pub fn new(cap: usize) -> Self {
        let per_shard = NonZeroUsize::new((cap / LRU_SHARDS).max(16)).unwrap();
        let shards = std::array::from_fn(|_| Mutex::new(LruCache::new(per_shard)));
        Self { shards }
    }

    #[inline]
    pub fn get(&self, key: &str) -> Option<V> {
        self.shards[shard_index(key)]
            .lock()
            .unwrap()
            .get(key)
            .cloned()
    }

    pub fn insert(&self, key: String, val: V) {
        let idx = shard_index(&key);
        self.shards[idx].lock().unwrap().put(key, val);
    }
}

/// Optional content-addressed disk cache (`~/.cache/gh-mount`).
/// Stores immutable Git trees (`trees/<aa>/<sha>.json`) and blobs (`blobs/<aa>/<sha>`).
/// Writes run asynchronously in bounded background tasks so disk I/O never adds latency to NFS RPCs.
#[derive(Clone)]
pub struct DiskCache {
    root: Option<PathBuf>,
    created_dirs: Arc<DashSet<PathBuf>>,
    write_sem: Arc<Semaphore>,
}

impl DiskCache {
    pub fn new(root: Option<PathBuf>) -> Self {
        Self {
            root,
            created_dirs: Arc::new(DashSet::new()),
            write_sem: Arc::new(Semaphore::new(64)),
        }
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

    async fn ensure_parent_dir(&self, path: &Path) {
        if let Some(parent) = path.parent()
            && !self.created_dirs.contains(parent)
                && tokio::fs::create_dir_all(parent).await.is_ok() {
                    self.created_dirs.insert(parent.to_path_buf());
                }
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
        self.ensure_parent_dir(&path).await;
        let tmp = path.with_extension(format!("tmp.{}", rand_suffix()));
        if tokio::fs::write(&tmp, data.as_ref()).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, &path).await;
        } else {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }

    /// Fire-and-forget bounded background blob write (off the NFS critical path).
    pub fn write_blob_bg(&self, sha: String, data: Bytes) {
        if self.root.is_none() {
            return;
        }
        let Ok(permit) = self.write_sem.clone().try_acquire_owned() else {
            return;
        };
        let this = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            this.write_blob(&sha, &data).await;
        });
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
        self.ensure_parent_dir(&path).await;
        let tmp = path.with_extension(format!("tmp.{}", rand_suffix()));
        if tokio::fs::write(&tmp, &bytes).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, &path).await;
        } else {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }

    /// Fire-and-forget bounded background JSON write (off the NFS critical path).
    pub fn write_json_bg<T: Serialize + Send + Sync + 'static>(
        &self,
        kind: &'static str,
        sha: String,
        value: Arc<T>,
    ) {
        if self.root.is_none() {
            return;
        }
        let Ok(permit) = self.write_sem.clone().try_acquire_owned() else {
            return;
        };
        let this = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            this.write_json(kind, &sha, value.as_ref()).await;
        });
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
            trees: EntryLruCache::new(16384),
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
        let cache = ByteLruCache::new(1024 * 1024); // 64 KiB per shard across 16 shards
        let chunk = Bytes::from(vec![0u8; 40 * 1024]);
        // Same first hex char -> same shard -> second insert evicts first.
        cache.insert("a001".into(), chunk.clone());
        cache.insert("a002".into(), chunk.clone());
        assert!(cache.total_bytes() <= 1024 * 1024);
        assert!(cache.get("a001").is_none());
        assert!(cache.get("a002").is_some());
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
