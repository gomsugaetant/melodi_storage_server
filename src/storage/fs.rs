use crate::error::{MelodiError, Result};
use crate::storage::lock::LockManager;
use crate::storage::metadata::*;
use bytes::Bytes;
use chrono::Utc;
use futures::{Stream, StreamExt};
use md5::{Digest, Md5};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use tokio::fs::{self, File};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

pub const SYS_DIR: &str = ".melodi.sys";
pub const OBJ_DIR: &str = ".melodi.obj";
pub const META_FILE: &str = "meta.json";

#[derive(Debug)]
pub struct FsStorage {
    pub(crate) root: PathBuf,
    pub(crate) locks: LockManager,
}

impl FsStorage {
    pub async fn new(root: PathBuf) -> Result<Self> {
        let storage = Self {
            root,
            locks: LockManager::new(),
        };
        storage.init_dirs().await?;
        Ok(storage)
    }

    async fn init_dirs(&self) -> Result<()> {
        fs::create_dir_all(self.sys_dir().join("tmp")).await?;
        fs::create_dir_all(self.sys_dir().join("multipart")).await?;
        fs::create_dir_all(self.sys_dir().join("buckets")).await?;
        fs::create_dir_all(self.sys_dir().join("iam").join("users")).await?;
        fs::create_dir_all(self.sys_dir().join("iam").join("policies")).await?;
        Ok(())
    }

    pub fn root_dir(&self) -> &Path {
        &self.root
    }

    pub fn sys_dir(&self) -> PathBuf {
        self.root.join(SYS_DIR)
    }

    pub(crate) fn tmp_dir(&self) -> PathBuf {
        self.sys_dir().join("tmp")
    }

    pub(crate) fn multipart_dir(&self) -> PathBuf {
        self.sys_dir().join("multipart")
    }

    fn bucket_config_path(&self, bucket: &str) -> PathBuf {
        self.sys_dir()
            .join("buckets")
            .join(bucket)
            .join("config.json")
    }

    fn bucket_data_dir(&self, bucket: &str) -> PathBuf {
        self.root.join(bucket)
    }

    /// Resolves `<root>/<bucket>/<key>/.melodi.obj` safely after validation.
    pub(crate) fn object_meta_dir(&self, bucket: &str, key: &str) -> Result<PathBuf> {
        validate_bucket_name(bucket)?;
        validate_object_key(key)?;
        let mut path = self.bucket_data_dir(bucket);
        for seg in key.split('/') {
            if !seg.is_empty() {
                path.push(seg);
            }
        }
        path.push(OBJ_DIR);
        Ok(path)
    }

    pub(crate) fn version_data_path(obj_dir: &Path, version_id: &str) -> PathBuf {
        let safe_vid: String = version_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .collect();
        obj_dir.join(format!("v_{safe_vid}.data"))
    }

    pub(crate) async fn atomic_write_json<T: serde::Serialize>(
        &self,
        dest: &Path,
        value: &T,
    ) -> Result<()> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).await?;
        }
        let tmp_path = self.tmp_dir().join(format!("json_{}.tmp", Uuid::new_v4()));
        let bytes = serde_json::to_vec_pretty(value)
            .map_err(|e| MelodiError::Internal(format!("JSON serialize failed: {e}")))?;
        let mut f = File::create(&tmp_path).await?;
        f.write_all(&bytes).await?;
        f.flush().await?;
        f.sync_data().await?;
        drop(f);
        fs::rename(&tmp_path, dest).await?;
        Ok(())
    }

    // =========================================================================
    // Bucket Operations
    // =========================================================================

    pub async fn create_bucket(&self, bucket: &str) -> Result<BucketConfig> {
        validate_bucket_name(bucket)?;
        let _guard = self.locks.bucket_write_lock(bucket).await;

        let cfg_path = self.bucket_config_path(bucket);
        if cfg_path.exists() {
            return Err(MelodiError::BucketAlreadyOwnedByYou(bucket.to_string()));
        }

        let cfg = BucketConfig {
            name: bucket.to_string(),
            created_at: Utc::now(),
            versioning: VersioningStatus::Unversioned,
            policy: None,
            quota_bytes: None,
            target_nodes: Vec::new(),
            replica_buckets: Vec::new(),
            replicated_from: None,
        };
        fs::create_dir_all(self.bucket_data_dir(bucket)).await?;
        self.atomic_write_json(&cfg_path, &cfg).await?;
        Ok(cfg)
    }

    pub async fn head_bucket(&self, bucket: &str) -> Result<BucketConfig> {
        validate_bucket_name(bucket)?;
        let cfg_path = self.bucket_config_path(bucket);
        if !cfg_path.exists() {
            return Err(MelodiError::NoSuchBucket(bucket.to_string()));
        }
        let raw = fs::read(&cfg_path).await?;
        let cfg: BucketConfig = serde_json::from_slice(&raw)
            .map_err(|e| MelodiError::Internal(format!("Corrupt bucket config: {e}")))?;
        Ok(cfg)
    }

    pub async fn list_buckets(&self) -> Result<Vec<BucketConfig>> {
        let buckets_sys = self.sys_dir().join("buckets");
        let mut entries = fs::read_dir(&buckets_sys).await?;
        let mut result = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_dir() {
                let name = entry.file_name().to_string_lossy().to_string();
                if let Ok(cfg) = self.head_bucket(&name).await {
                    result.push(cfg);
                }
            }
        }
        result.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(result)
    }

    pub async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        validate_bucket_name(bucket)?;
        let _guard = self.locks.bucket_write_lock(bucket).await;

        if !self.bucket_config_path(bucket).exists() {
            return Err(MelodiError::NoSuchBucket(bucket.to_string()));
        }

        // Check if any objects or versions remain in the bucket
        let mut all_metas = Vec::new();
        self.collect_object_metas(&self.bucket_data_dir(bucket), &mut all_metas)
            .await?;
        if !all_metas.is_empty() {
            return Err(MelodiError::BucketNotEmpty(bucket.to_string()));
        }

        let data_dir = self.bucket_data_dir(bucket);
        if data_dir.exists() {
            fs::remove_dir_all(&data_dir).await?;
        }
        let cfg_dir = self.sys_dir().join("buckets").join(bucket);
        if cfg_dir.exists() {
            fs::remove_dir_all(&cfg_dir).await?;
        }
        Ok(())
    }

    pub async fn set_bucket_versioning(
        &self,
        bucket: &str,
        status: VersioningStatus,
    ) -> Result<BucketConfig> {
        validate_bucket_name(bucket)?;
        let _guard = self.locks.bucket_write_lock(bucket).await;
        let mut cfg = self.head_bucket(bucket).await?;
        cfg.versioning = status;
        self.atomic_write_json(&self.bucket_config_path(bucket), &cfg)
            .await?;
        Ok(cfg)
    }

    pub async fn set_bucket_policy(
        &self,
        bucket: &str,
        policy_json: Option<String>,
    ) -> Result<BucketConfig> {
        validate_bucket_name(bucket)?;
        let _guard = self.locks.bucket_write_lock(bucket).await;
        let mut cfg = self.head_bucket(bucket).await?;
        cfg.policy = policy_json;
        self.atomic_write_json(&self.bucket_config_path(bucket), &cfg)
            .await?;
        Ok(cfg)
    }

    pub async fn update_bucket_distribution(
        &self,
        bucket: &str,
        quota_bytes: Option<Option<u64>>,
        target_nodes: Option<Vec<String>>,
        replica_buckets: Option<Vec<ReplicationRule>>,
    ) -> Result<BucketConfig> {
        validate_bucket_name(bucket)?;
        let _guard = self.locks.bucket_write_lock(bucket).await;
        let mut cfg = self.head_bucket(bucket).await?;
        if let Some(q) = quota_bytes {
            cfg.quota_bytes = q;
        }
        if let Some(nodes) = target_nodes {
            cfg.target_nodes = nodes;
        }
        if let Some(reps) = replica_buckets {
            cfg.replica_buckets = reps;
        }
        self.atomic_write_json(&self.bucket_config_path(bucket), &cfg)
            .await?;
        Ok(cfg)
    }

    pub async fn set_bucket_replicated_from(
        &self,
        bucket: &str,
        source_bucket: Option<String>,
    ) -> Result<BucketConfig> {
        validate_bucket_name(bucket)?;
        let _guard = self.locks.bucket_write_lock(bucket).await;
        let mut cfg = self.head_bucket(bucket).await?;
        cfg.replicated_from = source_bucket;
        self.atomic_write_json(&self.bucket_config_path(bucket), &cfg)
            .await?;
        Ok(cfg)
    }

    /// Reconciles `replicated_from` locks across all buckets based on configured `replica_buckets`.
    pub async fn reconcile_replica_locks(&self) -> Result<()> {
        let all = self.list_buckets().await?;
        let mut desired_sources: BTreeMap<String, String> = BTreeMap::new();
        for b in &all {
            for rule in &b.replica_buckets {
                if rule.target_bucket != b.name {
                    desired_sources
                        .entry(rule.target_bucket.clone())
                        .or_insert_with(|| b.name.clone());
                }
            }
        }
        for b in &all {
            let expected = desired_sources.get(&b.name).cloned();
            if b.replicated_from != expected {
                let _ = self.set_bucket_replicated_from(&b.name, expected).await;
            }
        }
        Ok(())
    }

    // =========================================================================
    // Object Operations
    // =========================================================================

    pub async fn put_object_stream<S, E>(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        mut stream: S,
    ) -> Result<VersionEntry>
    where
        S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        let bucket_cfg = self.head_bucket(bucket).await?;
        let obj_dir = self.object_meta_dir(bucket, key)?;

        // Stream into temporary file first (atomic write + live MD5)
        let tmp_path = self.tmp_dir().join(format!("obj_{}.tmp", Uuid::new_v4()));
        let mut tmp_file = File::create(&tmp_path).await?;
        let mut hasher = Md5::new();
        let mut size: u64 = 0;

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res
                .map_err(|e| MelodiError::Internal(format!("Stream read error: {e}")))?;
            if !chunk.is_empty() {
                hasher.update(&chunk);
                tmp_file.write_all(&chunk).await?;
                size += chunk.len() as u64;
            }
        }
        tmp_file.flush().await?;
        tmp_file.sync_data().await?;
        drop(tmp_file);

        let etag = hex::encode(hasher.finalize());

        self.commit_object_file(
            &bucket_cfg,
            key,
            &obj_dir,
            &tmp_path,
            etag,
            size,
            content_type,
            user_metadata,
        )
        .await
    }

    pub async fn put_object_bytes(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        data: Bytes,
    ) -> Result<VersionEntry> {
        let stream = futures::stream::once(async move { Ok::<Bytes, std::io::Error>(data) });
        futures::pin_mut!(stream);
        self.put_object_stream(bucket, key, content_type, user_metadata, stream)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_object_file(
        &self,
        bucket_cfg: &BucketConfig,
        key: &str,
        obj_dir: &Path,
        tmp_path: &Path,
        etag: String,
        size: u64,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
    ) -> Result<VersionEntry> {
        let _guard = self.locks.write_lock(&bucket_cfg.name, key).await;
        fs::create_dir_all(obj_dir).await?;

        let version_id = match bucket_cfg.versioning {
            VersioningStatus::Enabled => Uuid::new_v4().to_string(),
            VersioningStatus::Unversioned | VersioningStatus::Suspended => "null".to_string(),
        };

        let data_dest = Self::version_data_path(obj_dir, &version_id);
        fs::rename(tmp_path, &data_dest).await?;

        let entry = VersionEntry {
            version_id: version_id.clone(),
            etag,
            size,
            content_type,
            user_metadata,
            last_modified: Utc::now(),
            is_delete_marker: false,
        };

        let meta_path = obj_dir.join(META_FILE);
        let mut meta = self.read_object_meta(&meta_path).await.unwrap_or_else(|_| {
            ObjectMeta {
                bucket: bucket_cfg.name.clone(),
                key: key.to_string(),
                versions: Vec::new(),
            }
        });

        match bucket_cfg.versioning {
            VersioningStatus::Enabled => {
                meta.versions.insert(0, entry.clone());
            }
            VersioningStatus::Unversioned | VersioningStatus::Suspended => {
                // Replace any existing "null" version entry while preserving older versioned entries
                meta.versions.retain(|v| v.version_id != "null");
                meta.versions.insert(0, entry.clone());
            }
        }

        self.atomic_write_json(&meta_path, &meta).await?;
        Ok(entry)
    }

    pub async fn head_object(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<VersionEntry> {
        self.head_bucket(bucket).await?;
        let obj_dir = self.object_meta_dir(bucket, key)?;
        let _guard = self.locks.read_lock(bucket, key).await;

        let meta_path = obj_dir.join(META_FILE);
        if !meta_path.exists() {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }
        let meta = self.read_object_meta(&meta_path).await?;
        let entry = match version_id {
            Some(vid) => meta
                .find_version(vid)
                .ok_or_else(|| MelodiError::NoSuchVersion(vid.to_string()))?,
            None => meta
                .latest()
                .ok_or_else(|| MelodiError::NoSuchKey(key.to_string()))?,
        };

        if entry.is_delete_marker {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }
        Ok(entry.clone())
    }

    pub async fn get_object_file(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<(VersionEntry, File)> {
        self.head_bucket(bucket).await?;
        let obj_dir = self.object_meta_dir(bucket, key)?;
        let _guard = self.locks.read_lock(bucket, key).await;

        let meta_path = obj_dir.join(META_FILE);
        if !meta_path.exists() {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }
        let meta = self.read_object_meta(&meta_path).await?;
        let entry = match version_id {
            Some(vid) => meta
                .find_version(vid)
                .ok_or_else(|| MelodiError::NoSuchVersion(vid.to_string()))?,
            None => meta
                .latest()
                .ok_or_else(|| MelodiError::NoSuchKey(key.to_string()))?,
        };

        if entry.is_delete_marker {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }

        let data_path = Self::version_data_path(&obj_dir, &entry.version_id);
        let file = File::open(&data_path)
            .await
            .map_err(|_| MelodiError::NoSuchKey(key.to_string()))?;
        Ok((entry.clone(), file))
    }

    pub async fn get_object_meta(&self, bucket: &str, key: &str) -> Result<ObjectMeta> {
        self.head_bucket(bucket).await?;
        let obj_dir = self.object_meta_dir(bucket, key)?;
        let _guard = self.locks.read_lock(bucket, key).await;
        let meta_path = obj_dir.join(META_FILE);
        if !meta_path.exists() {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }
        self.read_object_meta(&meta_path).await
    }

    pub async fn delete_object(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<DeleteResult> {
        let bucket_cfg = self.head_bucket(bucket).await?;
        let obj_dir = self.object_meta_dir(bucket, key)?;
        let _guard = self.locks.write_lock(bucket, key).await;
        let meta_path = obj_dir.join(META_FILE);

        // Case 1: Delete a specific version permanently
        if let Some(vid) = version_id {
            if !meta_path.exists() {
                return Ok(DeleteResult {
                    version_id: Some(vid.to_string()),
                    delete_marker: false,
                });
            }
            let mut meta = self.read_object_meta(&meta_path).await?;
            let mut was_delete_marker = false;
            if let Some(pos) = meta.versions.iter().position(|v| v.version_id == vid) {
                let removed = meta.versions.remove(pos);
                was_delete_marker = removed.is_delete_marker;
                if !removed.is_delete_marker {
                    let data_path = Self::version_data_path(&obj_dir, vid);
                    let _ = fs::remove_file(data_path).await;
                }
            }
            if meta.versions.is_empty() {
                let _ = fs::remove_dir_all(&obj_dir).await;
                self.cleanup_empty_parents(bucket, &obj_dir).await;
            } else {
                self.atomic_write_json(&meta_path, &meta).await?;
            }
            return Ok(DeleteResult {
                version_id: Some(vid.to_string()),
                delete_marker: was_delete_marker,
            });
        }

        // Case 2: Delete without versionId
        match bucket_cfg.versioning {
            VersioningStatus::Unversioned => {
                if obj_dir.exists() {
                    let _ = fs::remove_dir_all(&obj_dir).await;
                    self.cleanup_empty_parents(bucket, &obj_dir).await;
                }
                Ok(DeleteResult {
                    version_id: None,
                    delete_marker: false,
                })
            }
            VersioningStatus::Enabled => {
                fs::create_dir_all(&obj_dir).await?;
                let mut meta = self.read_object_meta(&meta_path).await.unwrap_or_else(|_| {
                    ObjectMeta {
                        bucket: bucket.to_string(),
                        key: key.to_string(),
                        versions: Vec::new(),
                    }
                });
                let marker_vid = Uuid::new_v4().to_string();
                meta.versions.insert(
                    0,
                    VersionEntry {
                        version_id: marker_vid.clone(),
                        etag: String::new(),
                        size: 0,
                        content_type: String::new(),
                        user_metadata: BTreeMap::new(),
                        last_modified: Utc::now(),
                        is_delete_marker: true,
                    },
                );
                self.atomic_write_json(&meta_path, &meta).await?;
                Ok(DeleteResult {
                    version_id: Some(marker_vid),
                    delete_marker: true,
                })
            }
            VersioningStatus::Suspended => {
                fs::create_dir_all(&obj_dir).await?;
                let mut meta = self.read_object_meta(&meta_path).await.unwrap_or_else(|_| {
                    ObjectMeta {
                        bucket: bucket.to_string(),
                        key: key.to_string(),
                        versions: Vec::new(),
                    }
                });
                meta.versions.retain(|v| v.version_id != "null");
                let _ = fs::remove_file(Self::version_data_path(&obj_dir, "null")).await;
                meta.versions.insert(
                    0,
                    VersionEntry {
                        version_id: "null".to_string(),
                        etag: String::new(),
                        size: 0,
                        content_type: String::new(),
                        user_metadata: BTreeMap::new(),
                        last_modified: Utc::now(),
                        is_delete_marker: true,
                    },
                );
                self.atomic_write_json(&meta_path, &meta).await?;
                Ok(DeleteResult {
                    version_id: Some("null".to_string()),
                    delete_marker: true,
                })
            }
        }
    }

    pub async fn copy_object(
        &self,
        src_bucket: &str,
        src_key: &str,
        src_version_id: Option<&str>,
        dst_bucket: &str,
        dst_key: &str,
        override_metadata: Option<(String, BTreeMap<String, String>)>,
    ) -> Result<VersionEntry> {
        let (src_entry, mut src_file) = self
            .get_object_file(src_bucket, src_key, src_version_id)
            .await?;
        let dst_bucket_cfg = self.head_bucket(dst_bucket).await?;
        let dst_obj_dir = self.object_meta_dir(dst_bucket, dst_key)?;

        let tmp_path = self.tmp_dir().join(format!("copy_{}.tmp", Uuid::new_v4()));
        let mut dst_tmp = File::create(&tmp_path).await?;
        tokio::io::copy(&mut src_file, &mut dst_tmp).await?;
        dst_tmp.flush().await?;
        dst_tmp.sync_data().await?;
        drop(dst_tmp);

        let (content_type, user_metadata) = match override_metadata {
            Some((ct, meta)) => (ct, meta),
            None => (src_entry.content_type, src_entry.user_metadata),
        };

        self.commit_object_file(
            &dst_bucket_cfg,
            dst_key,
            &dst_obj_dir,
            &tmp_path,
            src_entry.etag,
            src_entry.size,
            content_type,
            user_metadata,
        )
        .await
    }

    // =========================================================================
    // Listing & Stats
    // =========================================================================

    pub async fn list_objects(
        &self,
        bucket: &str,
        params: ListObjectsParams,
    ) -> Result<ListObjectsResult> {
        self.head_bucket(bucket).await?;
        let mut all_metas = Vec::new();
        self.collect_object_metas(&self.bucket_data_dir(bucket), &mut all_metas)
            .await?;

        // Filter to active (non-delete-marker) latest versions matching prefix
        let mut active: Vec<ListedObject> = all_metas
            .into_iter()
            .filter_map(|meta| {
                let latest = meta.versions.into_iter().next()?;
                if latest.is_delete_marker {
                    return None;
                }
                if !meta.key.starts_with(&params.prefix) {
                    return None;
                }
                Some(ListedObject {
                    key: meta.key,
                    version_id: latest.version_id,
                    etag: latest.etag,
                    size: latest.size,
                    last_modified: latest.last_modified,
                    content_type: latest.content_type,
                })
            })
            .collect();

        active.sort_by(|a, b| a.key.cmp(&b.key));

        let mut contents = Vec::new();
        let mut common_prefixes_set = BTreeSet::new();
        let mut is_truncated = false;
        let mut next_token = None;

        let max_keys = params.max_keys.min(1000);

        for obj in active {
            if let Some(ref start_after) = params.start_after
                && obj.key <= *start_after
            {
                continue;
            }

            if let Some(ref delim) = params.delimiter
                && !delim.is_empty()
            {
                let rest = &obj.key[params.prefix.len()..];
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
            next_token = Some(obj.key.clone());
            contents.push(obj);
        }

        let common_prefixes: Vec<String> = common_prefixes_set.into_iter().collect();
        let key_count = contents.len() + common_prefixes.len();

        Ok(ListObjectsResult {
            contents,
            common_prefixes,
            is_truncated,
            next_continuation_token: if is_truncated { next_token } else { None },
            key_count,
        })
    }

    pub async fn list_object_versions(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: usize,
    ) -> Result<ListVersionsResult> {
        self.head_bucket(bucket).await?;
        let mut all_metas = Vec::new();
        self.collect_object_metas(&self.bucket_data_dir(bucket), &mut all_metas)
            .await?;

        all_metas.sort_by(|a, b| a.key.cmp(&b.key));

        let mut versions = Vec::new();
        let mut common_prefixes_set = BTreeSet::new();
        let mut is_truncated = false;
        let max_keys = max_keys.min(1000);

        for meta in all_metas {
            if !meta.key.starts_with(prefix) {
                continue;
            }
            if let Some(delim) = delimiter
                && !delim.is_empty()
            {
                let rest = &meta.key[prefix.len()..];
                if let Some(pos) = rest.find(delim) {
                    let cp = format!("{}{}", prefix, &rest[..pos + delim.len()]);
                    common_prefixes_set.insert(cp);
                    continue;
                }
            }

            for (idx, v) in meta.versions.iter().enumerate() {
                if versions.len() >= max_keys {
                    is_truncated = true;
                    break;
                }
                versions.push(ListedVersion {
                    key: meta.key.clone(),
                    version_id: v.version_id.clone(),
                    etag: v.etag.clone(),
                    size: v.size,
                    last_modified: v.last_modified,
                    is_latest: idx == 0,
                    is_delete_marker: v.is_delete_marker,
                });
            }
            if is_truncated {
                break;
            }
        }

        let next_key_marker = if is_truncated {
            versions.last().map(|v| v.key.clone())
        } else {
            None
        };
        let next_version_id_marker = if is_truncated {
            versions.last().map(|v| v.version_id.clone())
        } else {
            None
        };

        Ok(ListVersionsResult {
            versions,
            common_prefixes: common_prefixes_set.into_iter().collect(),
            is_truncated,
            next_key_marker,
            next_version_id_marker,
        })
    }

    pub async fn get_stats(&self) -> Result<StorageStats> {
        let bucket_configs = self.list_buckets().await?;
        let mut total_objects = 0u64;
        let mut total_versions = 0u64;
        let mut total_size_bytes = 0u64;
        let mut buckets = Vec::with_capacity(bucket_configs.len());

        for cfg in bucket_configs {
            let mut metas = Vec::new();
            self.collect_object_metas(&self.bucket_data_dir(&cfg.name), &mut metas)
                .await?;
            let mut b_objects = 0u64;
            let mut b_size = 0u64;

            for m in &metas {
                if let Some(latest) = m.latest()
                    && !latest.is_delete_marker
                {
                    b_objects += 1;
                }
                for v in &m.versions {
                    total_versions += 1;
                    if !v.is_delete_marker {
                        b_size += v.size;
                    }
                }
            }

            total_objects += b_objects;
            total_size_bytes += b_size;
            buckets.push(BucketSummary {
                name: cfg.name,
                created_at: cfg.created_at,
                versioning: cfg.versioning,
                has_policy: cfg.policy.is_some(),
                object_count: b_objects,
                total_size: b_size,
                quota_bytes: cfg.quota_bytes,
                target_nodes: cfg.target_nodes,
                replica_buckets: cfg.replica_buckets,
                replicated_from: cfg.replicated_from,
            });
        }

        Ok(StorageStats {
            bucket_count: buckets.len(),
            total_objects,
            total_versions,
            total_size_bytes,
            buckets,
        })
    }

    // =========================================================================
    // Internal Helpers
    // =========================================================================

    async fn read_object_meta(&self, meta_path: &Path) -> Result<ObjectMeta> {
        let raw = fs::read(meta_path).await?;
        serde_json::from_slice(&raw)
            .map_err(|e| MelodiError::Internal(format!("Corrupt object meta: {e}")))
    }

    fn collect_object_metas<'a>(
        &'a self,
        dir: &'a Path,
        out: &'a mut Vec<ObjectMeta>,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if !dir.exists() {
                return Ok(());
            }
            let mut rd = fs::read_dir(dir).await?;
            while let Some(entry) = rd.next_entry().await? {
                let ft = entry.file_type().await?;
                if !ft.is_dir() {
                    continue;
                }
                let name = entry.file_name();
                let path = entry.path();
                if name == OBJ_DIR {
                    let meta_path = path.join(META_FILE);
                    if meta_path.exists()
                        && let Ok(meta) = self.read_object_meta(&meta_path).await
                    {
                        out.push(meta);
                    }
                } else if name != SYS_DIR {
                    self.collect_object_metas(&path, out).await?;
                }
            }
            Ok(())
        })
    }

    async fn cleanup_empty_parents(&self, bucket: &str, obj_dir: &Path) {
        let bucket_root = self.bucket_data_dir(bucket);
        let mut current = obj_dir.parent();
        while let Some(dir) = current {
            if dir == bucket_root || !dir.starts_with(&bucket_root) {
                break;
            }
            match fs::remove_dir(dir).await {
                Ok(()) => current = dir.parent(),
                Err(_) => break, // Directory not empty or other error
            }
        }
    }
}

pub fn validate_bucket_name(bucket: &str) -> Result<()> {
    if bucket.len() < 3 || bucket.len() > 63 {
        return Err(MelodiError::InvalidBucketName(bucket.to_string()));
    }
    if bucket == SYS_DIR || bucket.starts_with('.') || bucket.ends_with('.') {
        return Err(MelodiError::InvalidBucketName(bucket.to_string()));
    }
    if !bucket
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.')
    {
        return Err(MelodiError::InvalidBucketName(bucket.to_string()));
    }
    if bucket.starts_with('-') || bucket.ends_with('-') || bucket.contains("..") {
        return Err(MelodiError::InvalidBucketName(bucket.to_string()));
    }
    Ok(())
}

pub fn validate_object_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 1024 || key.contains('\0') {
        return Err(MelodiError::InvalidKey(key.to_string()));
    }
    for seg in key.split('/') {
        if seg == ".." || seg == "." || seg == OBJ_DIR || seg == SYS_DIR {
            return Err(MelodiError::InvalidKey(key.to_string()));
        }
    }
    Ok(())
}
