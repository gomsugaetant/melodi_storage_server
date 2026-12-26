use crate::cluster::types::{NodeInfo, PlacementEntry};
use crate::error::{MelodiError, Result};
use crate::storage::{BucketConfig, ListObjectsParams, ListObjectsResult, ListedObject};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::RwLock;

/// Central placement index mapping `(bucket, key) -> PlacementEntry` (which agent holds the object).
/// Also implements deterministic sharding with server & bucket quota enforcement.
#[derive(Debug)]
pub struct PlacementIndex {
    dir: PathBuf,
    buckets: RwLock<BTreeMap<String, BTreeMap<String, PlacementEntry>>>,
}

impl PlacementIndex {
    pub async fn new(sys_dir: &Path) -> Result<Self> {
        let dir = sys_dir.join("cluster").join("placement");
        fs::create_dir_all(&dir).await?;

        let mut loaded = BTreeMap::new();
        let mut rd = fs::read_dir(&dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            if entry.path().extension().and_then(|s| s.to_str()) == Some("json")
                && let Some(stem) = entry.path().file_stem().and_then(|s| s.to_str())
                && let Ok(raw) = fs::read(entry.path()).await
                && let Ok(map) = serde_json::from_slice::<BTreeMap<String, PlacementEntry>>(&raw)
            {
                loaded.insert(stem.to_string(), map);
            }
        }

        Ok(Self {
            dir,
            buckets: RwLock::new(loaded),
        })
    }

    fn bucket_file(&self, bucket: &str) -> PathBuf {
        self.dir.join(format!("{bucket}.json"))
    }

    async fn persist_bucket(
        &self,
        bucket: &str,
        map: &BTreeMap<String, PlacementEntry>,
    ) -> Result<()> {
        let path = self.bucket_file(bucket);
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(map)
            .map_err(|e| MelodiError::Internal(format!("Serialize placement failed: {e}")))?;
        fs::write(&tmp, bytes).await?;
        fs::rename(&tmp, &path).await?;
        Ok(())
    }

    pub async fn bucket_usage(&self, bucket: &str) -> (u64, u64) {
        let guard = self.buckets.read().await;
        let Some(map) = guard.get(bucket) else {
            return (0, 0);
        };
        let mut count = 0u64;
        let mut size = 0u64;
        for entry in map.values() {
            if !entry.is_delete_marker {
                count += 1;
                size += entry.size;
            }
        }
        (count, size)
    }

    pub async fn get(&self, bucket: &str, key: &str) -> Option<PlacementEntry> {
        self.buckets
            .read()
            .await
            .get(bucket)
            .and_then(|m| m.get(key))
            .cloned()
    }

    /// Returns all active (non-delete-marker) placement entries in a bucket.
    pub async fn bucket_entries(&self, bucket: &str) -> BTreeMap<String, PlacementEntry> {
        let guard = self.buckets.read().await;
        let Some(map) = guard.get(bucket) else {
            return BTreeMap::new();
        };
        map.iter()
            .filter(|(_, e)| !e.is_delete_marker)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub async fn record_put(&self, bucket: &str, key: &str, entry: PlacementEntry) -> Result<()> {
        let mut guard = self.buckets.write().await;
        let map = guard.entry(bucket.to_string()).or_default();
        map.insert(key.to_string(), entry);
        self.persist_bucket(bucket, map).await
    }

    pub async fn record_delete(
        &self,
        bucket: &str,
        key: &str,
        delete_marker: bool,
        version_id: Option<String>,
    ) -> Result<()> {
        let mut guard = self.buckets.write().await;
        let Some(map) = guard.get_mut(bucket) else {
            return Ok(());
        };
        if delete_marker {
            if let Some(existing) = map.get_mut(key) {
                existing.is_delete_marker = true;
                if let Some(vid) = version_id {
                    existing.version_id = vid;
                }
            }
        } else {
            map.remove(key);
        }
        self.persist_bucket(bucket, map).await
    }

    pub async fn remove_bucket(&self, bucket: &str) -> Result<()> {
        self.buckets.write().await.remove(bucket);
        let path = self.bucket_file(bucket);
        if path.exists() {
            let _ = fs::remove_file(path).await;
        }
        Ok(())
    }

    pub async fn is_bucket_empty(&self, bucket: &str) -> bool {
        let guard = self.buckets.read().await;
        guard.get(bucket).is_none_or(|m| m.is_empty())
    }

    /// Selects the target storage agent for `(bucket, key)` using deterministic sharding
    /// while strictly enforcing both bucket quota and per-server quotas / OS free disk space.
    pub async fn select_target_node(
        &self,
        bucket_cfg: &BucketConfig,
        key: &str,
        incoming_size: u64,
        online_nodes: &[NodeInfo],
    ) -> Result<NodeInfo> {
        // 1. Check bucket quota
        if let Some(bucket_quota) = bucket_cfg.quota_bytes {
            let (_, current_used) = self.bucket_usage(&bucket_cfg.name).await;
            let existing_key_size = self
                .get(&bucket_cfg.name, key)
                .await
                .filter(|e| !e.is_delete_marker)
                .map(|e| e.size)
                .unwrap_or(0);
            let projected = current_used
                .saturating_sub(existing_key_size)
                .saturating_add(incoming_size);
            if projected > bucket_quota {
                return Err(MelodiError::QuotaExceeded(format!(
                    "Bucket '{}' quota exceeded ({} / {} bytes)",
                    bucket_cfg.name, projected, bucket_quota
                )));
            }
        }

        // 2. Filter eligible online nodes according to bucket target_nodes pool
        let eligible: Vec<&NodeInfo> = if bucket_cfg.target_nodes.is_empty() {
            online_nodes.iter().collect()
        } else {
            online_nodes
                .iter()
                .filter(|n| bucket_cfg.target_nodes.contains(&n.node_id))
                .collect()
        };

        if eligible.is_empty() {
            return Err(MelodiError::ServiceUnavailable(
                "No online storage agents available for this bucket".to_string(),
            ));
        }

        // 3. Keep existing node for updates/versioning if it is still online and has room
        if let Some(existing) = self.get(&bucket_cfg.name, key).await
            && let Some(node) = eligible.iter().find(|n| n.node_id == existing.node_id)
            && node.available_bytes() >= incoming_size
        {
            return Ok((*node).clone());
        }

        // 4. Deterministic sharding: hash(bucket/key) selects starting index,
        // then walk the ring to find the first node with enough quota & free disk space.
        let mut hasher = Sha256::new();
        hasher.update(bucket_cfg.name.as_bytes());
        hasher.update(b"/");
        hasher.update(key.as_bytes());
        let digest = hasher.finalize();
        let hash_val = u64::from_be_bytes(digest[0..8].try_into().unwrap());
        let start = (hash_val as usize) % eligible.len();

        for offset in 0..eligible.len() {
            let candidate = eligible[(start + offset) % eligible.len()];
            if candidate.available_bytes() >= incoming_size {
                return Ok(candidate.clone());
            }
        }

        Err(MelodiError::QuotaExceeded(format!(
            "All storage agents for bucket '{}' have reached their storage quota or disk capacity",
            bucket_cfg.name
        )))
    }

    pub async fn list_objects(
        &self,
        bucket: &str,
        params: ListObjectsParams,
    ) -> ListObjectsResult {
        let guard = self.buckets.read().await;
        let Some(map) = guard.get(bucket) else {
            return ListObjectsResult {
                contents: Vec::new(),
                common_prefixes: Vec::new(),
                is_truncated: false,
                next_continuation_token: None,
                key_count: 0,
            };
        };

        let mut contents = Vec::new();
        let mut common_prefixes_set = BTreeSet::new();
        let mut is_truncated = false;
        let mut next_token = None;
        let max_keys = params.max_keys.min(1000);

        for (key, entry) in map {
            if entry.is_delete_marker || !key.starts_with(&params.prefix) {
                continue;
            }
            if let Some(ref start_after) = params.start_after
                && key <= start_after
            {
                continue;
            }

            if let Some(ref delim) = params.delimiter
                && !delim.is_empty()
            {
                let rest = &key[params.prefix.len()..];
                if let Some(pos) = rest.find(delim.as_str()) {
                    let cp = format!("{}{}", params.prefix, &rest[..pos + delim.len()]);
                    if !common_prefixes_set.contains(&cp) {
                        if contents.len() + common_prefixes_set.len() >= max_keys {
                            is_truncated = true;
                            break;
                        }
                        common_prefixes_set.insert(cp);
                    }
                    continue;
                }
            }

            if contents.len() + common_prefixes_set.len() >= max_keys {
                is_truncated = true;
                break;
            }
            next_token = Some(key.clone());
            contents.push(ListedObject {
                key: key.clone(),
                version_id: entry.version_id.clone(),
                etag: entry.etag.clone(),
                size: entry.size,
                last_modified: entry.last_modified,
                content_type: entry.content_type.clone(),
            });
        }

        let common_prefixes: Vec<String> = common_prefixes_set.into_iter().collect();
        let key_count = contents.len() + common_prefixes.len();

        ListObjectsResult {
            contents,
            common_prefixes,
            is_truncated,
            next_continuation_token: if is_truncated { next_token } else { None },
            key_count,
        }
    }
}
