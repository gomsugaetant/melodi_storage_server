use crate::cluster::types::{
    CLUSTER_TOKEN_HEADER, NODE_TOKEN_HEADER, PlacementEntry, ReplicateFromRequest, ReplicationJob,
    ReplicationJobStatus, ReplicationLinkStatus, ReplicationOp, ReplicationStats,
    ReplicationSyncResult,
};
use crate::cluster::{EnrollmentManager, NodeRegistry, PlacementIndex};
use crate::error::{MelodiError, Result};
use crate::storage::FsStorage;
use chrono::{Duration, Utc};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::fs;
use tokio::sync::RwLock;
use uuid::Uuid;

const MAX_ATTEMPTS: u32 = 5;

#[derive(Debug)]
pub struct ReplicationManager {
    queue_path: PathBuf,
    jobs: RwLock<Vec<ReplicationJob>>,
    completed_count: AtomicU64,
}

impl ReplicationManager {
    pub async fn new(sys_dir: &Path) -> Result<Self> {
        let cluster_dir = sys_dir.join("cluster");
        fs::create_dir_all(&cluster_dir).await?;
        let queue_path = cluster_dir.join("replication_queue.json");

        let mut jobs = Vec::new();
        if queue_path.exists()
            && let Ok(raw) = fs::read(&queue_path).await
            && let Ok(loaded) = serde_json::from_slice::<Vec<ReplicationJob>>(&raw)
        {
            jobs = loaded;
        }
        // Recover any jobs left InProgress across restarts
        for j in &mut jobs {
            if j.status == ReplicationJobStatus::InProgress {
                j.status = ReplicationJobStatus::Pending;
                j.next_retry_at = Utc::now();
            }
        }
        let completed_initial = jobs
            .iter()
            .filter(|j| j.status == ReplicationJobStatus::Completed)
            .count() as u64;

        Ok(Self {
            queue_path,
            jobs: RwLock::new(jobs),
            completed_count: AtomicU64::new(completed_initial),
        })
    }

    async fn persist(&self, jobs: &[ReplicationJob]) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(jobs)
            .map_err(|e| MelodiError::Internal(format!("Serialize replication queue: {e}")))?;
        let tmp = self.queue_path.with_extension("json.tmp");
        fs::write(&tmp, bytes).await?;
        fs::rename(&tmp, &self.queue_path).await?;
        Ok(())
    }

    pub async fn enqueue(
        &self,
        source_bucket: &str,
        target_bucket: &str,
        key: &str,
        op: ReplicationOp,
        version_id: Option<String>,
    ) -> Result<()> {
        if source_bucket == target_bucket {
            return Ok(());
        }
        let job = ReplicationJob {
            id: Uuid::new_v4().to_string(),
            source_bucket: source_bucket.to_string(),
            target_bucket: target_bucket.to_string(),
            key: key.to_string(),
            op,
            version_id,
            status: ReplicationJobStatus::Pending,
            attempts: 0,
            next_retry_at: Utc::now(),
            last_error: None,
            created_at: Utc::now(),
        };
        let mut jobs = self.jobs.write().await;
        jobs.push(job);
        // Keep history bounded
        if jobs.len() > 2000 {
            let excess = jobs.len() - 2000;
            jobs.drain(0..excess);
        }
        self.persist(&jobs).await
    }

    pub async fn stats(&self) -> ReplicationStats {
        let jobs = self.jobs.read().await;
        let pending = jobs
            .iter()
            .filter(|j| j.status == ReplicationJobStatus::Pending)
            .count();
        let in_progress = jobs
            .iter()
            .filter(|j| j.status == ReplicationJobStatus::InProgress)
            .count();
        let failed = jobs
            .iter()
            .filter(|j| j.status == ReplicationJobStatus::Failed)
            .count();
        let recent_jobs: Vec<ReplicationJob> = jobs.iter().rev().take(50).cloned().collect();
        ReplicationStats {
            pending,
            in_progress,
            completed: self.completed_count.load(Ordering::Relaxed),
            failed,
            recent_jobs,
            links: Vec::new(),
        }
    }

    pub async fn detailed_stats(
        &self,
        meta_storage: &FsStorage,
        placement: &PlacementIndex,
    ) -> ReplicationStats {
        let mut base = self.stats().await;
        let jobs = self.jobs.read().await;
        let all_buckets = meta_storage.list_buckets().await.unwrap_or_default();
        let mut links = Vec::new();

        for b in all_buckets {
            for rule in b.replica_buckets {
                let src_entries = placement.bucket_entries(&b.name).await;
                let dst_entries = placement.bucket_entries(&rule.target_bucket).await;

                let mut in_sync = 0usize;
                let mut missing = 0usize;
                for (k, src) in &src_entries {
                    if dst_entries
                        .get(k)
                        .is_some_and(|dst| is_object_in_sync(src, dst))
                    {
                        in_sync += 1;
                    } else {
                        missing += 1;
                    }
                }
                let extra = dst_entries
                    .keys()
                    .filter(|k| !src_entries.contains_key(*k))
                    .count();

                let mut pending_jobs = 0usize;
                let mut in_progress_jobs = 0usize;
                let mut failed_jobs = 0usize;
                let mut completed_jobs = 0usize;
                let mut last_sync_at = None;

                for j in jobs.iter() {
                    if j.source_bucket == b.name && j.target_bucket == rule.target_bucket {
                        match j.status {
                            ReplicationJobStatus::Pending => pending_jobs += 1,
                            ReplicationJobStatus::InProgress => in_progress_jobs += 1,
                            ReplicationJobStatus::Failed => failed_jobs += 1,
                            ReplicationJobStatus::Completed => {
                                completed_jobs += 1;
                                if last_sync_at.is_none_or(|prev| j.created_at > prev) {
                                    last_sync_at = Some(j.created_at);
                                }
                            }
                        }
                    }
                }

                let status = if !rule.enabled {
                    "Disabled"
                } else if pending_jobs > 0 || in_progress_jobs > 0 {
                    "Syncing"
                } else if failed_jobs > 0 {
                    "Error"
                } else if missing > 0 || (rule.replicate_deletes && extra > 0) {
                    "OutOfSync"
                } else {
                    "Synced"
                }
                .to_string();

                links.push(ReplicationLinkStatus {
                    source_bucket: b.name.clone(),
                    target_bucket: rule.target_bucket,
                    enabled: rule.enabled,
                    replicate_deletes: rule.replicate_deletes,
                    source_objects: src_entries.len(),
                    target_objects: dst_entries.len(),
                    in_sync_objects: in_sync,
                    missing_objects: missing,
                    extra_objects: extra,
                    pending_jobs,
                    in_progress_jobs,
                    failed_jobs,
                    completed_jobs,
                    last_sync_at,
                    status,
                });
            }
        }

        base.links = links;
        base
    }

    async fn enqueue_if_not_pending(
        &self,
        source_bucket: &str,
        target_bucket: &str,
        key: &str,
        op: ReplicationOp,
        version_id: Option<String>,
    ) -> Result<bool> {
        if source_bucket == target_bucket {
            return Ok(false);
        }
        let mut jobs = self.jobs.write().await;
        let already_queued = jobs.iter().any(|j| {
            j.source_bucket == source_bucket
                && j.target_bucket == target_bucket
                && j.key == key
                && j.op == op
                && matches!(
                    j.status,
                    ReplicationJobStatus::Pending | ReplicationJobStatus::InProgress
                )
        });
        if already_queued {
            return Ok(false);
        }
        let job = ReplicationJob {
            id: Uuid::new_v4().to_string(),
            source_bucket: source_bucket.to_string(),
            target_bucket: target_bucket.to_string(),
            key: key.to_string(),
            op,
            version_id,
            status: ReplicationJobStatus::Pending,
            attempts: 0,
            next_retry_at: Utc::now(),
            last_error: None,
            created_at: Utc::now(),
        };
        jobs.push(job);
        if jobs.len() > 2000 {
            let excess = jobs.len() - 2000;
            jobs.drain(0..excess);
        }
        self.persist(&jobs).await?;
        Ok(true)
    }

    /// Manually scans `source_bucket` and enqueues missing/outdated objects (and deletions if configured)
    /// to its configured replica buckets.
    pub async fn sync_bucket(
        &self,
        meta_storage: &FsStorage,
        placement: &PlacementIndex,
        source_bucket: &str,
        target_filter: Option<&str>,
    ) -> Result<ReplicationSyncResult> {
        let source_cfg = meta_storage.head_bucket(source_bucket).await?;
        let src_entries = placement.bucket_entries(source_bucket).await;
        let mut result = ReplicationSyncResult::default();

        for rule in &source_cfg.replica_buckets {
            if !rule.enabled {
                continue;
            }
            if let Some(tf) = target_filter
                && rule.target_bucket != tf
            {
                continue;
            }
            result.rules_checked += 1;
            let dst_entries = placement.bucket_entries(&rule.target_bucket).await;

            for (key, src) in &src_entries {
                if dst_entries
                    .get(key)
                    .is_some_and(|dst| is_object_in_sync(src, dst))
                {
                    result.already_synced += 1;
                    continue;
                }
                if self
                    .enqueue_if_not_pending(
                        source_bucket,
                        &rule.target_bucket,
                        key,
                        ReplicationOp::Put,
                        Some(src.version_id.clone()),
                    )
                    .await?
                {
                    result.enqueued_puts += 1;
                } else {
                    result.skipped_pending += 1;
                }
            }

            if rule.replicate_deletes {
                for key in dst_entries.keys() {
                    if !src_entries.contains_key(key) {
                        if self
                            .enqueue_if_not_pending(
                                source_bucket,
                                &rule.target_bucket,
                                key,
                                ReplicationOp::Delete,
                                None,
                            )
                            .await?
                        {
                            result.enqueued_deletes += 1;
                        } else {
                            result.skipped_pending += 1;
                        }
                    }
                }
            }
        }

        Ok(result)
    }

    /// Triggers manual synchronization across all buckets that have replication rules configured.
    pub async fn sync_all(
        &self,
        meta_storage: &FsStorage,
        placement: &PlacementIndex,
    ) -> Result<ReplicationSyncResult> {
        let all_buckets = meta_storage.list_buckets().await?;
        let mut total = ReplicationSyncResult::default();
        for b in all_buckets {
            if b.replica_buckets.is_empty() {
                continue;
            }
            let r = self
                .sync_bucket(meta_storage, placement, &b.name, None)
                .await?;
            total.enqueued_puts += r.enqueued_puts;
            total.enqueued_deletes += r.enqueued_deletes;
            total.already_synced += r.already_synced;
            total.skipped_pending += r.skipped_pending;
            total.rules_checked += r.rules_checked;
        }
        Ok(total)
    }

    /// Resets all Failed replication jobs back to Pending for immediate retry.
    pub async fn retry_failed(&self) -> Result<usize> {
        let mut jobs = self.jobs.write().await;
        let now = Utc::now();
        let mut count = 0usize;
        for j in jobs.iter_mut() {
            if j.status == ReplicationJobStatus::Failed {
                j.status = ReplicationJobStatus::Pending;
                j.attempts = 0;
                j.next_retry_at = now;
                j.last_error = None;
                count += 1;
            }
        }
        if count > 0 {
            self.persist(&jobs).await?;
        }
        Ok(count)
    }

    /// Spawns the background asynchronous replication worker.
    pub fn spawn_worker(
        self: &Arc<Self>,
        meta_storage: Arc<FsStorage>,
        registry: Arc<NodeRegistry>,
        enrollment: Arc<EnrollmentManager>,
        placement: Arc<PlacementIndex>,
        cluster_token: String,
    ) {
        let manager = Arc::clone(self);
        let http = reqwest::Client::new();

        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                let now = Utc::now();

                // Pick next due Pending job
                let next_job = {
                    let mut jobs = manager.jobs.write().await;
                    let mut picked = None;
                    for j in jobs.iter_mut() {
                        if j.status == ReplicationJobStatus::Pending && j.next_retry_at <= now {
                            j.status = ReplicationJobStatus::InProgress;
                            j.attempts += 1;
                            picked = Some(j.clone());
                            break;
                        }
                    }
                    picked
                };

                let Some(job) = next_job else {
                    continue;
                };

                let res = execute_replication_job(
                    &http,
                    &meta_storage,
                    &registry,
                    &enrollment,
                    &placement,
                    &cluster_token,
                    &job,
                )
                .await;

                let mut jobs = manager.jobs.write().await;
                if let Some(j) = jobs.iter_mut().find(|x| x.id == job.id) {
                    match res {
                        Ok(()) => {
                            j.status = ReplicationJobStatus::Completed;
                            j.last_error = None;
                            manager.completed_count.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(err) => {
                            j.last_error = Some(err.to_string());
                            if j.attempts >= MAX_ATTEMPTS {
                                j.status = ReplicationJobStatus::Failed;
                            } else {
                                j.status = ReplicationJobStatus::Pending;
                                let backoff = 2i64.pow(j.attempts.min(5));
                                j.next_retry_at = Utc::now() + Duration::seconds(backoff);
                            }
                        }
                    }
                }
                let _ = manager.persist(&jobs).await;
            }
        });
    }
}

fn is_object_in_sync(src: &PlacementEntry, dst: &PlacementEntry) -> bool {
    if dst.size != src.size {
        return false;
    }
    if dst.etag == src.etag {
        return true;
    }
    // Multipart uploads have a composite ETag (contains '-'), while direct agent-to-agent
    // streamed replicas compute a single-part MD5 ETag. Consider them in sync if size matches
    // and replica is at least as recent as the source object.
    src.etag.contains('-') && dst.last_modified >= src.last_modified
}

async fn execute_replication_job(
    http: &reqwest::Client,
    meta_storage: &FsStorage,
    registry: &NodeRegistry,
    enrollment: &EnrollmentManager,
    placement: &PlacementIndex,
    cluster_token: &str,
    job: &ReplicationJob,
) -> Result<()> {
    let target_cfg = meta_storage.head_bucket(&job.target_bucket).await?;
    let online_nodes = registry.online_nodes().await;

    match job.op {
        ReplicationOp::Put => {
            let src_entry = placement
                .get(&job.source_bucket, &job.key)
                .await
                .ok_or_else(|| MelodiError::NoSuchKey(job.key.clone()))?;
            let src_node = registry
                .get_node(&src_entry.node_id)
                .await
                .ok_or_else(|| {
                    MelodiError::ServiceUnavailable(format!(
                        "Source agent '{}' offline",
                        src_entry.node_id
                    ))
                })?;

            // Choose target agent for replica bucket (enforcing target bucket & server quotas)
            let dst_node = placement
                .select_target_node(&target_cfg, &job.key, src_entry.size, &online_nodes)
                .await?;

            let dst_secret = enrollment.get_node_secret(&dst_node.node_id).await;
            let src_secret = enrollment.get_node_secret(&src_node.node_id).await;

            // Ensure target bucket exists on destination agent
            let mut mk_req = http
                .put(format!(
                    "{}/internal/buckets/{}",
                    dst_node.endpoint, job.target_bucket
                ))
                .header(CLUSTER_TOKEN_HEADER, cluster_token);
            if let Some(ref s) = dst_secret {
                mk_req = mk_req.header(NODE_TOKEN_HEADER, s);
            }
            let _ = mk_req.send().await;

            // Instruct destination agent to stream directly from source agent (Agent-to-Agent!)
            let req_body = ReplicateFromRequest {
                source_endpoint: src_node.endpoint,
                source_bucket: job.source_bucket.clone(),
                source_key: job.key.clone(),
                source_version_id: job.version_id.clone(),
                source_node_token: src_secret,
                target_bucket: job.target_bucket.clone(),
                target_key: job.key.clone(),
            };

            let mut rep_req = http
                .post(format!("{}/internal/replicate-from", dst_node.endpoint))
                .header(CLUSTER_TOKEN_HEADER, cluster_token)
                .json(&req_body);
            if let Some(ref s) = dst_secret {
                rep_req = rep_req.header(NODE_TOKEN_HEADER, s);
            }
            let resp = rep_req
                .send()
                .await
                .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

            if !resp.status().is_success() {
                let txt = resp.text().await.unwrap_or_default();
                return Err(MelodiError::Internal(format!(
                    "Agent replication failed: {txt}"
                )));
            }

            let entry: crate::storage::VersionEntry = resp
                .json()
                .await
                .map_err(|e| MelodiError::Internal(e.to_string()))?;

            placement
                .record_put(
                    &job.target_bucket,
                    &job.key,
                    PlacementEntry {
                        node_id: dst_node.node_id.clone(),
                        size: entry.size,
                        etag: entry.etag,
                        content_type: entry.content_type,
                        version_id: entry.version_id,
                        last_modified: entry.last_modified,
                        is_delete_marker: false,
                    },
                )
                .await?;
            registry
                .adjust_usage(&dst_node.node_id, entry.size as i64, 1)
                .await;
            Ok(())
        }
        ReplicationOp::Delete => {
            if let Some(dst_entry) = placement.get(&job.target_bucket, &job.key).await
                && let Some(dst_node) = registry.get_node(&dst_entry.node_id).await
            {
                let url = format!(
                    "{}/internal/buckets/{}/objects/{}",
                    dst_node.endpoint,
                    job.target_bucket,
                    crate::auth::sigv4::uri_encode_path(&job.key)
                );
                let mut del_req = http
                    .delete(&url)
                    .header(CLUSTER_TOKEN_HEADER, cluster_token);
                if let Some(s) = enrollment.get_node_secret(&dst_node.node_id).await {
                    del_req = del_req.header(NODE_TOKEN_HEADER, s);
                }
                let resp = del_req
                    .send()
                    .await
                    .map_err(|e| MelodiError::ServiceUnavailable(e.to_string()))?;

                if resp.status().is_success() {
                    let del_res: crate::storage::DeleteResult = resp
                        .json()
                        .await
                        .unwrap_or(crate::storage::DeleteResult {
                            version_id: None,
                            delete_marker: false,
                        });
                    placement
                        .record_delete(
                            &job.target_bucket,
                            &job.key,
                            del_res.delete_marker,
                            del_res.version_id,
                        )
                        .await?;
                    registry
                        .adjust_usage(&dst_node.node_id, -(dst_entry.size as i64), -1)
                        .await;
                }
            }
            Ok(())
        }
    }
}
