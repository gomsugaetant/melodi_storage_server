use crate::auth::sigv4::uri_encode_path;
use crate::cluster::{
    CLUSTER_TOKEN_HEADER, EnrollmentManager, NODE_TOKEN_HEADER, NodeRegistry, PlacementEntry,
    PlacementIndex, ReplicateFromRequest, ReplicationManager, ReplicationOp,
};
use crate::error::{MelodiError, Result};
use crate::storage::fs::{FsStorage, validate_bucket_name, validate_object_key};
use crate::storage::metadata::*;
use bytes::Bytes;
use dashmap::DashMap;
use futures::{Stream, TryStreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug)]
pub struct DistributedStorage {
    pub meta: Arc<FsStorage>,
    pub registry: Arc<NodeRegistry>,
    pub enrollment: Arc<EnrollmentManager>,
    pub placement: Arc<PlacementIndex>,
    pub replication: Arc<ReplicationManager>,
    pub http: reqwest::Client,
    pub cluster_token: String,
    multipart_nodes: DashMap<String, String>,
}

impl DistributedStorage {
    pub fn new(
        meta: Arc<FsStorage>,
        registry: Arc<NodeRegistry>,
        enrollment: Arc<EnrollmentManager>,
        placement: Arc<PlacementIndex>,
        replication: Arc<ReplicationManager>,
        cluster_token: String,
    ) -> Self {
        Self {
            meta,
            registry,
            enrollment,
            placement,
            replication,
            http: reqwest::Client::new(),
            cluster_token,
            multipart_nodes: DashMap::new(),
        }
    }

    async fn with_node_auth(
        &self,
        node_id: &str,
        mut req: reqwest::RequestBuilder,
    ) -> reqwest::RequestBuilder {
        req = req.header(CLUSTER_TOKEN_HEADER, &self.cluster_token);
        if let Some(secret) = self.enrollment.get_node_secret(node_id).await {
            req = req.header(NODE_TOKEN_HEADER, secret);
        }
        req
    }

    // =========================================================================
    // Bucket Operations
    // =========================================================================

    pub async fn create_bucket(&self, bucket: &str) -> Result<BucketConfig> {
        let online = self.registry.online_nodes().await;
        let default_nodes: Vec<String> = online.iter().map(|n| n.node_id.clone()).collect();
        self.create_bucket_with_options(bucket, default_nodes, None, false)
            .await
    }

    pub async fn create_bucket_with_options(
        &self,
        bucket: &str,
        target_nodes: Vec<String>,
        quota_bytes: Option<u64>,
        require_nodes: bool,
    ) -> Result<BucketConfig> {
        self.validate_bucket_allocation(&target_nodes, quota_bytes, require_nodes)
            .await?;
        let mut cfg = self.meta.create_bucket(bucket).await?;
        if !target_nodes.is_empty() || quota_bytes.is_some() {
            cfg = self
                .meta
                .update_bucket_distribution(bucket, Some(quota_bytes), Some(target_nodes), None)
                .await?;
        }
        for node in self.registry.online_nodes().await {
            let req = self
                .with_node_auth(
                    &node.node_id,
                    self.http
                        .put(format!("{}/internal/buckets/{bucket}", node.endpoint)),
                )
                .await;
            let _ = req.send().await;
        }
        Ok(cfg)
    }

    pub async fn validate_bucket_allocation(
        &self,
        target_nodes: &[String],
        quota_bytes: Option<u64>,
        require_nodes: bool,
    ) -> Result<()> {
        if require_nodes && target_nodes.is_empty() {
            return Err(MelodiError::InvalidArgument(
                "A bucket must be assigned to at least one storage server".to_string(),
            ));
        }

        let all_nodes = self.registry.list_nodes().await;
        let mut max_capacity = 0u64;

        if target_nodes.is_empty() {
            for n in &all_nodes {
                max_capacity = max_capacity.saturating_add(n.effective_limit_bytes());
            }
        } else {
            for id in target_nodes {
                let node = all_nodes.iter().find(|n| &n.node_id == id).ok_or_else(|| {
                    MelodiError::InvalidArgument(format!("Unknown storage server '{id}'"))
                })?;
                max_capacity = max_capacity.saturating_add(node.effective_limit_bytes());
            }
        }

        if let Some(q) = quota_bytes
            && max_capacity > 0
            && q > max_capacity
        {
            return Err(MelodiError::InvalidArgument(format!(
                "Bucket quota ({q} bytes) exceeds combined real capacity of assigned servers ({max_capacity} bytes)"
            )));
        }

        Ok(())
    }

    pub async fn head_bucket(&self, bucket: &str) -> Result<BucketConfig> {
        self.meta.head_bucket(bucket).await
    }

    pub async fn list_buckets(&self) -> Result<Vec<BucketConfig>> {
        self.meta.list_buckets().await
    }

    pub async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        validate_bucket_name(bucket)?;
        let cfg = self.meta.head_bucket(bucket).await?;
        if let Some(ref src) = cfg.replicated_from {
            return Err(MelodiError::ReplicaBucketLocked(format!(
                "{bucket} (replica of '{src}' — detach it from '{src}' first)"
            )));
        }
        if !self.placement.is_bucket_empty(bucket).await {
            return Err(MelodiError::BucketNotEmpty(bucket.to_string()));
        }
        for node in self.registry.online_nodes().await {
            let req = self
                .with_node_auth(
                    &node.node_id,
                    self.http
                        .delete(format!("{}/internal/buckets/{bucket}", node.endpoint)),
                )
                .await;
            let _ = req.send().await;
        }
        for rule in &cfg.replica_buckets {
            if let Ok(target_cfg) = self.meta.head_bucket(&rule.target_bucket).await
                && target_cfg.replicated_from.as_deref() == Some(bucket)
            {
                let _ = self
                    .meta
                    .set_bucket_replicated_from(&rule.target_bucket, None)
                    .await;
            }
        }
        self.placement.remove_bucket(bucket).await?;
        self.meta.delete_bucket(bucket).await
    }

    async fn ensure_not_replica_locked(&self, bucket: &str) -> Result<BucketConfig> {
        let cfg = self.meta.head_bucket(bucket).await?;
        if let Some(ref src) = cfg.replicated_from {
            return Err(MelodiError::ReplicaBucketLocked(format!(
                "{bucket} (replica of '{src}')"
            )));
        }
        Ok(cfg)
    }

    pub async fn set_bucket_versioning(
        &self,
        bucket: &str,
        status: VersioningStatus,
    ) -> Result<BucketConfig> {
        let cfg = self.meta.set_bucket_versioning(bucket, status).await?;
        for node in self.registry.online_nodes().await {
            let req = self
                .with_node_auth(
                    &node.node_id,
                    self.http
                        .put(format!(
                            "{}/internal/buckets/{bucket}/versioning",
                            node.endpoint
                        ))
                        .json(&serde_json::json!({ "status": status })),
                )
                .await;
            let _ = req.send().await;
        }
        Ok(cfg)
    }

    pub async fn set_bucket_policy(
        &self,
        bucket: &str,
        policy_json: Option<String>,
    ) -> Result<BucketConfig> {
        self.meta.set_bucket_policy(bucket, policy_json).await
    }

    pub async fn update_bucket_distribution(
        &self,
        bucket: &str,
        quota_bytes: Option<Option<u64>>,
        target_nodes: Option<Vec<String>>,
        replica_buckets: Option<Vec<ReplicationRule>>,
    ) -> Result<BucketConfig> {
        let existing = self.meta.head_bucket(bucket).await?;
        let effective_nodes = target_nodes
            .as_deref()
            .unwrap_or(&existing.target_nodes);
        let effective_quota = match quota_bytes {
            Some(q) => q,
            None => existing.quota_bytes,
        };
        let require_nodes = target_nodes.is_some();
        self.validate_bucket_allocation(effective_nodes, effective_quota, require_nodes)
            .await?;

        if let Some(ref rules) = replica_buckets {
            if existing.replicated_from.is_some() && !rules.is_empty() {
                return Err(MelodiError::InvalidArgument(format!(
                    "Bucket '{bucket}' is locked as a replica and cannot define its own replication targets"
                )));
            }
            for rule in rules {
                if rule.target_bucket == bucket {
                    return Err(MelodiError::InvalidArgument(
                        "A bucket cannot replicate to itself".to_string(),
                    ));
                }
                let target_cfg = self.meta.head_bucket(&rule.target_bucket).await?;
                if !target_cfg.replica_buckets.is_empty() {
                    return Err(MelodiError::InvalidArgument(format!(
                        "Bucket '{}' already has its own replication rules and cannot be used as a replica target",
                        rule.target_bucket
                    )));
                }
                if let Some(ref other_src) = target_cfg.replicated_from
                    && other_src != bucket
                {
                    return Err(MelodiError::InvalidArgument(format!(
                        "Bucket '{}' is already locked as a replica of '{}'",
                        rule.target_bucket, other_src
                    )));
                }
            }
        }

        let old_targets: std::collections::HashSet<String> = existing
            .replica_buckets
            .iter()
            .map(|r| r.target_bucket.clone())
            .collect();

        let updated = self
            .meta
            .update_bucket_distribution(bucket, quota_bytes, target_nodes, replica_buckets.clone())
            .await?;

        if let Some(rules) = replica_buckets {
            let new_targets: std::collections::HashSet<String> =
                rules.iter().map(|r| r.target_bucket.clone()).collect();
            for target in &new_targets {
                let _ = self
                    .meta
                    .set_bucket_replicated_from(target, Some(bucket.to_string()))
                    .await;
            }
            for removed in old_targets.difference(&new_targets) {
                if let Ok(t_cfg) = self.meta.head_bucket(removed).await
                    && t_cfg.replicated_from.as_deref() == Some(bucket)
                {
                    let _ = self.meta.set_bucket_replicated_from(removed, None).await;
                }
            }
        }

        Ok(updated)
    }

    // =========================================================================
    // Object Operations (Sharded across Agents + Async Bucket Replication)
    // =========================================================================

    pub async fn put_object_stream<S, E>(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        expected_size: Option<u64>,
        stream: S,
    ) -> Result<VersionEntry>
    where
        S: Stream<Item = std::result::Result<Bytes, E>> + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        validate_bucket_name(bucket)?;
        validate_object_key(key)?;
        let bucket_cfg = self.ensure_not_replica_locked(bucket).await?;
        let online = self.registry.online_nodes().await;
        let check_size = expected_size.unwrap_or(0);

        let target_node = self
            .placement
            .select_target_node(&bucket_cfg, key, check_size, &online)
            .await?;

        let url = format!(
            "{}/internal/buckets/{bucket}/objects/{}",
            target_node.endpoint,
            uri_encode_path(key)
        );
        let mut req = self
            .with_node_auth(
                &target_node.node_id,
                self.http
                    .put(&url)
                    .header(header::CONTENT_TYPE, &content_type),
            )
            .await;

        for (k, v) in &user_metadata {
            req = req.header(format!("x-amz-meta-{k}"), v);
        }

        let body = reqwest::Body::wrap_stream(stream);
        let resp = req
            .body(body)
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(format!("Agent PUT failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        let entry: VersionEntry = resp
            .json()
            .await
            .map_err(|e| MelodiError::Internal(format!("Invalid agent response: {e}")))?;

        // Post-upload quota enforcement (for chunked/unknown Content-Length uploads)
        if let Some(bucket_quota) = bucket_cfg.quota_bytes {
            let (_, current_used) = self.placement.bucket_usage(bucket).await;
            let existing_size = self
                .placement
                .get(bucket, key)
                .await
                .filter(|e| !e.is_delete_marker)
                .map(|e| e.size)
                .unwrap_or(0);
            let projected = current_used
                .saturating_sub(existing_size)
                .saturating_add(entry.size);
            if projected > bucket_quota {
                // Rollback on agent
                let _ = self
                    .http
                    .delete(&url)
                    .header(CLUSTER_TOKEN_HEADER, &self.cluster_token)
                    .send()
                    .await;
                return Err(MelodiError::QuotaExceeded(format!(
                    "Bucket '{bucket}' quota exceeded ({projected} / {bucket_quota} bytes)"
                )));
            }
        }
        if let Some(node_quota) = target_node.quota_bytes {
            if target_node.melodi_used_bytes.saturating_add(entry.size) > node_quota {
                let _ = self
                    .http
                    .delete(&url)
                    .header(CLUSTER_TOKEN_HEADER, &self.cluster_token)
                    .send()
                    .await;
                return Err(MelodiError::QuotaExceeded(format!(
                    "Server '{}' quota exceeded",
                    target_node.node_id
                )));
            }
        }

        let prev_size = self
            .placement
            .get(bucket, key)
            .await
            .filter(|e| !e.is_delete_marker)
            .map(|e| e.size);

        self.placement
            .record_put(
                bucket,
                key,
                PlacementEntry {
                    node_id: target_node.node_id.clone(),
                    size: entry.size,
                    etag: entry.etag.clone(),
                    content_type: entry.content_type.clone(),
                    version_id: entry.version_id.clone(),
                    last_modified: entry.last_modified,
                    is_delete_marker: false,
                },
            )
            .await?;

        let delta = match prev_size {
            Some(old) => entry.size as i64 - old as i64,
            None => entry.size as i64,
        };
        let obj_delta = if prev_size.is_some() { 0 } else { 1 };
        self.registry
            .adjust_usage(&target_node.node_id, delta, obj_delta)
            .await;

        // Trigger async replication to associated replica buckets
        for rule in &bucket_cfg.replica_buckets {
            if rule.enabled {
                let _ = self
                    .replication
                    .enqueue(
                        bucket,
                        &rule.target_bucket,
                        key,
                        ReplicationOp::Put,
                        Some(entry.version_id.clone()),
                    )
                    .await;
            }
        }

        Ok(entry)
    }

    pub async fn put_object_bytes(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        data: Bytes,
    ) -> Result<VersionEntry> {
        let len = data.len() as u64;
        let stream = futures::stream::once(async move { Ok::<Bytes, std::io::Error>(data) });
        self.put_object_stream(bucket, key, content_type, user_metadata, Some(len), stream)
            .await
    }

    pub async fn get_object_proxied(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
        range_header: Option<&str>,
    ) -> Result<reqwest::Response> {
        self.meta.head_bucket(bucket).await?;
        let entry = self
            .placement
            .get(bucket, key)
            .await
            .ok_or_else(|| MelodiError::NoSuchKey(key.to_string()))?;

        if version_id.is_none() && entry.is_delete_marker {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }

        let node = self
            .registry
            .get_node(&entry.node_id)
            .await
            .ok_or_else(|| {
                MelodiError::ServiceUnavailable(format!("Agent '{}' unavailable", entry.node_id))
            })?;

        let mut url = format!(
            "{}/internal/buckets/{bucket}/objects/{}",
            node.endpoint,
            uri_encode_path(key)
        );
        if let Some(vid) = version_id {
            url.push_str(&format!("?versionId={vid}"));
        }

        let mut req = self
            .with_node_auth(&node.node_id, self.http.get(&url))
            .await;
        if let Some(r) = range_header {
            req = req.header(header::RANGE, r);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(format!("Agent GET failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        Ok(resp)
    }

    pub async fn head_object_headers(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<HeaderMap> {
        self.meta.head_bucket(bucket).await?;
        let entry = self
            .placement
            .get(bucket, key)
            .await
            .ok_or_else(|| MelodiError::NoSuchKey(key.to_string()))?;

        if version_id.is_none() && entry.is_delete_marker {
            return Err(MelodiError::NoSuchKey(key.to_string()));
        }

        let node = self
            .registry
            .get_node(&entry.node_id)
            .await
            .ok_or_else(|| {
                MelodiError::ServiceUnavailable(format!("Agent '{}' unavailable", entry.node_id))
            })?;

        let mut url = format!(
            "{}/internal/buckets/{bucket}/objects/{}",
            node.endpoint,
            uri_encode_path(key)
        );
        if let Some(vid) = version_id {
            url.push_str(&format!("?versionId={vid}"));
        }

        let resp = self
            .with_node_auth(&node.node_id, self.http.head(&url))
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(format!("Agent HEAD failed: {e}")))?;

        if !resp.status().is_success() {
            return Err(map_agent_status(resp.status(), String::new()));
        }

        let mut out = HeaderMap::new();
        for (k, v) in resp.headers() {
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(k.as_str().as_bytes()),
                HeaderValue::from_bytes(v.as_bytes()),
            ) {
                out.insert(hn, hv);
            }
        }
        Ok(out)
    }

    pub async fn get_object_meta(&self, bucket: &str, key: &str) -> Result<ObjectMeta> {
        self.meta.head_bucket(bucket).await?;
        let entry = self
            .placement
            .get(bucket, key)
            .await
            .ok_or_else(|| MelodiError::NoSuchKey(key.to_string()))?;
        let node = self
            .registry
            .get_node(&entry.node_id)
            .await
            .ok_or_else(|| {
                MelodiError::ServiceUnavailable(format!("Agent '{}' unavailable", entry.node_id))
            })?;

        let url = format!(
            "{}/internal/buckets/{bucket}/meta/{}",
            node.endpoint,
            uri_encode_path(key)
        );
        let resp = self
            .with_node_auth(&node.node_id, self.http.get(&url))
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        resp.json::<ObjectMeta>()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))
    }

    pub async fn delete_object(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<DeleteResult> {
        let bucket_cfg = self.ensure_not_replica_locked(bucket).await?;
        let Some(entry) = self.placement.get(bucket, key).await else {
            return Ok(DeleteResult {
                version_id: version_id.map(|s| s.to_string()),
                delete_marker: false,
            });
        };

        let node = self
            .registry
            .get_node(&entry.node_id)
            .await
            .ok_or_else(|| {
                MelodiError::ServiceUnavailable(format!("Agent '{}' unavailable", entry.node_id))
            })?;

        let mut url = format!(
            "{}/internal/buckets/{bucket}/objects/{}",
            node.endpoint,
            uri_encode_path(key)
        );
        if let Some(vid) = version_id {
            url.push_str(&format!("?versionId={vid}"));
        }

        let resp = self
            .with_node_auth(&node.node_id, self.http.delete(&url))
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        let res: DeleteResult = resp
            .json()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))?;

        self.placement
            .record_delete(bucket, key, res.delete_marker, res.version_id.clone())
            .await?;
        if !res.delete_marker {
            self.registry
                .adjust_usage(&entry.node_id, -(entry.size as i64), -1)
                .await;
        }

        // Trigger async delete replication if enabled
        if version_id.is_none() {
            for rule in &bucket_cfg.replica_buckets {
                if rule.enabled && rule.replicate_deletes {
                    let _ = self
                        .replication
                        .enqueue(
                            bucket,
                            &rule.target_bucket,
                            key,
                            ReplicationOp::Delete,
                            None,
                        )
                        .await;
                }
            }
        }

        Ok(res)
    }

    pub async fn copy_object(
        &self,
        src_bucket: &str,
        src_key: &str,
        src_version_id: Option<&str>,
        dst_bucket: &str,
        dst_key: &str,
    ) -> Result<VersionEntry> {
        let src_entry = self
            .placement
            .get(src_bucket, src_key)
            .await
            .ok_or_else(|| MelodiError::NoSuchKey(src_key.to_string()))?;
        let src_node = self
            .registry
            .get_node(&src_entry.node_id)
            .await
            .ok_or_else(|| MelodiError::ServiceUnavailable("Source agent offline".into()))?;

        let dst_cfg = self.ensure_not_replica_locked(dst_bucket).await?;
        let online = self.registry.online_nodes().await;
        let dst_node = self
            .placement
            .select_target_node(&dst_cfg, dst_key, src_entry.size, &online)
            .await?;

        let src_token = self.enrollment.get_node_secret(&src_node.node_id).await;
        let req_body = ReplicateFromRequest {
            source_endpoint: src_node.endpoint,
            source_bucket: src_bucket.to_string(),
            source_key: src_key.to_string(),
            source_version_id: src_version_id.map(|s| s.to_string()),
            source_node_token: src_token,
            target_bucket: dst_bucket.to_string(),
            target_key: dst_key.to_string(),
        };

        let resp = self
            .with_node_auth(
                &dst_node.node_id,
                self.http
                    .post(format!("{}/internal/replicate-from", dst_node.endpoint))
                    .json(&req_body),
            )
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        let entry: VersionEntry = resp
            .json()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))?;

        self.placement
            .record_put(
                dst_bucket,
                dst_key,
                PlacementEntry {
                    node_id: dst_node.node_id.clone(),
                    size: entry.size,
                    etag: entry.etag.clone(),
                    content_type: entry.content_type.clone(),
                    version_id: entry.version_id.clone(),
                    last_modified: entry.last_modified,
                    is_delete_marker: false,
                },
            )
            .await?;
        self.registry
            .adjust_usage(&dst_node.node_id, entry.size as i64, 1)
            .await;

        for rule in &dst_cfg.replica_buckets {
            if rule.enabled {
                let _ = self
                    .replication
                    .enqueue(
                        dst_bucket,
                        &rule.target_bucket,
                        dst_key,
                        ReplicationOp::Put,
                        Some(entry.version_id.clone()),
                    )
                    .await;
            }
        }

        Ok(entry)
    }

    // =========================================================================
    // Listing & Aggregated Stats
    // =========================================================================

    pub async fn list_objects(
        &self,
        bucket: &str,
        params: ListObjectsParams,
    ) -> Result<ListObjectsResult> {
        self.meta.head_bucket(bucket).await?;
        Ok(self.placement.list_objects(bucket, params).await)
    }

    pub async fn list_object_versions(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: usize,
    ) -> Result<ListVersionsResult> {
        self.meta.head_bucket(bucket).await?;
        let mut all_versions = Vec::new();
        let mut common_prefixes = std::collections::BTreeSet::new();

        for node in self.registry.online_nodes().await {
            let mut url = format!(
                "{}/internal/buckets/{bucket}/versions?prefix={}&max_keys={max_keys}",
                node.endpoint,
                crate::auth::sigv4::uri_encode_component(prefix)
            );
            if let Some(d) = delimiter {
                url.push_str(&format!(
                    "&delimiter={}",
                    crate::auth::sigv4::uri_encode_component(d)
                ));
            }
            if let Ok(resp) = self
                .http
                .get(&url)
                .header(CLUSTER_TOKEN_HEADER, &self.cluster_token)
                .send()
                .await
                && resp.status().is_success()
                && let Ok(part) = resp.json::<ListVersionsResult>().await
            {
                all_versions.extend(part.versions);
                for cp in part.common_prefixes {
                    common_prefixes.insert(cp);
                }
            }
        }

        all_versions.sort_by(|a, b| a.key.cmp(&b.key).then(b.last_modified.cmp(&a.last_modified)));
        let is_truncated = all_versions.len() > max_keys;
        all_versions.truncate(max_keys);

        Ok(ListVersionsResult {
            versions: all_versions,
            common_prefixes: common_prefixes.into_iter().collect(),
            is_truncated,
            next_key_marker: None,
            next_version_id_marker: None,
        })
    }

    pub async fn get_stats(&self) -> Result<StorageStats> {
        let bucket_configs = self.meta.list_buckets().await?;
        let mut total_objects = 0u64;
        let mut total_size_bytes = 0u64;
        let mut buckets = Vec::with_capacity(bucket_configs.len());

        for cfg in bucket_configs {
            let (b_objects, b_size) = self.placement.bucket_usage(&cfg.name).await;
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
            total_versions: total_objects,
            total_size_bytes,
            buckets,
        })
    }

    // =========================================================================
    // Multipart Upload Operations (routed to chosen shard agent)
    // =========================================================================

    pub async fn create_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
    ) -> Result<MultipartMeta> {
        let bucket_cfg = self.ensure_not_replica_locked(bucket).await?;
        let online = self.registry.online_nodes().await;
        let target_node = self
            .placement
            .select_target_node(&bucket_cfg, key, 0, &online)
            .await?;

        let url = format!(
            "{}/internal/multipart/{bucket}/{}",
            target_node.endpoint,
            uri_encode_path(key)
        );
        let mut req = self
            .with_node_auth(
                &target_node.node_id,
                self.http
                    .post(&url)
                    .header(header::CONTENT_TYPE, &content_type),
            )
            .await;
        for (k, v) in &user_metadata {
            req = req.header(format!("x-amz-meta-{k}"), v);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        let meta: MultipartMeta = resp
            .json()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))?;
        self.multipart_nodes
            .insert(meta.upload_id.clone(), target_node.node_id);
        Ok(meta)
    }

    pub async fn upload_part_stream<S, E>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        stream: S,
    ) -> Result<PartMeta>
    where
        S: Stream<Item = std::result::Result<Bytes, E>> + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let node_id = self
            .multipart_nodes
            .get(upload_id)
            .map(|v| v.clone())
            .ok_or_else(|| MelodiError::NoSuchUpload(upload_id.to_string()))?;
        let node = self
            .registry
            .get_node(&node_id)
            .await
            .ok_or_else(|| MelodiError::ServiceUnavailable("Multipart agent offline".into()))?;

        let url = format!(
            "{}/internal/multipart/{bucket}/{}?uploadId={upload_id}&partNumber={part_number}",
            node.endpoint,
            uri_encode_path(key)
        );
        let resp = self
            .with_node_auth(
                &node.node_id,
                self.http
                    .put(&url)
                    .body(reqwest::Body::wrap_stream(stream)),
            )
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        resp.json::<PartMeta>()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))
    }

    pub async fn complete_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        requested_parts: &[(u32, String)],
    ) -> Result<VersionEntry> {
        let bucket_cfg = self.meta.head_bucket(bucket).await?;
        let node_id = self
            .multipart_nodes
            .get(upload_id)
            .map(|v| v.clone())
            .ok_or_else(|| MelodiError::NoSuchUpload(upload_id.to_string()))?;
        let node = self
            .registry
            .get_node(&node_id)
            .await
            .ok_or_else(|| MelodiError::ServiceUnavailable("Multipart agent offline".into()))?;

        let url = format!(
            "{}/internal/multipart-complete/{bucket}/{}",
            node.endpoint,
            uri_encode_path(key)
        );
        let resp = self
            .with_node_auth(
                &node.node_id,
                self.http.post(&url).json(&serde_json::json!({
                    "upload_id": upload_id,
                    "parts": requested_parts,
                })),
            )
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        let entry: VersionEntry = resp
            .json()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))?;
        self.multipart_nodes.remove(upload_id);

        self.placement
            .record_put(
                bucket,
                key,
                PlacementEntry {
                    node_id: node_id.clone(),
                    size: entry.size,
                    etag: entry.etag.clone(),
                    content_type: entry.content_type.clone(),
                    version_id: entry.version_id.clone(),
                    last_modified: entry.last_modified,
                    is_delete_marker: false,
                },
            )
            .await?;
        self.registry
            .adjust_usage(&node_id, entry.size as i64, 1)
            .await;

        for rule in &bucket_cfg.replica_buckets {
            if rule.enabled {
                let _ = self
                    .replication
                    .enqueue(
                        bucket,
                        &rule.target_bucket,
                        key,
                        ReplicationOp::Put,
                        Some(entry.version_id.clone()),
                    )
                    .await;
            }
        }

        Ok(entry)
    }

    pub async fn abort_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<()> {
        let Some((_, node_id)) = self.multipart_nodes.remove(upload_id) else {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        };
        if let Some(node) = self.registry.get_node(&node_id).await {
            let url = format!(
                "{}/internal/multipart/{bucket}/{}?uploadId={upload_id}",
                node.endpoint,
                uri_encode_path(key)
            );
            let _ = self
                .http
                .delete(&url)
                .header(CLUSTER_TOKEN_HEADER, &self.cluster_token)
                .send()
                .await;
        }
        Ok(())
    }

    pub async fn list_parts(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<MultipartMeta> {
        let node_id = self
            .multipart_nodes
            .get(upload_id)
            .map(|v| v.clone())
            .ok_or_else(|| MelodiError::NoSuchUpload(upload_id.to_string()))?;
        let node = self
            .registry
            .get_node(&node_id)
            .await
            .ok_or_else(|| MelodiError::ServiceUnavailable("Multipart agent offline".into()))?;

        let url = format!(
            "{}/internal/multipart-parts/{bucket}/{}?uploadId={upload_id}",
            node.endpoint,
            uri_encode_path(key)
        );
        let resp = self
            .with_node_auth(&node.node_id, self.http.get(&url))
            .await
            .send()
            .await
            .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(map_agent_status(status, txt));
        }

        resp.json::<MultipartMeta>()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))
    }

    pub async fn list_multipart_uploads(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> Result<Vec<MultipartMeta>> {
        self.meta.head_bucket(bucket).await?;
        let mut all = Vec::new();
        for node in self.registry.online_nodes().await {
            let url = format!(
                "{}/internal/multipart-uploads/{bucket}?prefix={}",
                node.endpoint,
                crate::auth::sigv4::uri_encode_component(prefix)
            );
            if let Ok(resp) = self
                .http
                .get(&url)
                .header(CLUSTER_TOKEN_HEADER, &self.cluster_token)
                .send()
                .await
                && resp.status().is_success()
                && let Ok(list) = resp.json::<Vec<MultipartMeta>>().await
            {
                all.extend(list);
            }
        }
        Ok(all)
    }
}

pub fn reqwest_to_axum_body(resp: reqwest::Response) -> axum::body::Body {
    let stream = resp
        .bytes_stream()
        .map_err(|e| std::io::Error::other(e.to_string()));
    axum::body::Body::from_stream(stream)
}

fn map_agent_status(status: StatusCode, body: String) -> MelodiError {
    match status {
        StatusCode::NOT_FOUND => MelodiError::NoSuchKey(body),
        StatusCode::RANGE_NOT_SATISFIABLE => MelodiError::InvalidRange,
        StatusCode::CONFLICT => MelodiError::BucketNotEmpty(body),
        StatusCode::INSUFFICIENT_STORAGE => MelodiError::QuotaExceeded(body),
        StatusCode::BAD_REQUEST => MelodiError::InvalidArgument(body),
        _ => MelodiError::Internal(format!("Agent HTTP {status}: {body}")),
    }
}
