use crate::cluster::types::{
    CLUSTER_TOKEN_HEADER, NODE_TOKEN_HEADER, PlacementEntry, ReplicateFromRequest, ReplicationJob,
    ReplicationJobStatus, ReplicationOp, ReplicationStats,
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

        Ok(Self {
            queue_path,
            jobs: RwLock::new(jobs),
            completed_count: AtomicU64::new(0),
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
        }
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
