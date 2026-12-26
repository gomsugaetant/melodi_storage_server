use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const CLUSTER_TOKEN_HEADER: &str = "x-melodi-cluster-token";
pub const INFRA_KEY_HEADER: &str = "x-melodi-infra-key";
pub const NODE_ID_HEADER: &str = "x-melodi-node-id";
pub const NODE_TOKEN_HEADER: &str = "x-melodi-node-token";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Online,
    Offline,
    Updating,
    Pending,
    Revoked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub node_id: String,
    pub endpoint: String,
    pub version: String,
    pub status: NodeStatus,
    /// Real OS filesystem metrics reported by the agent via statvfs
    pub disk_total_bytes: u64,
    pub disk_free_bytes: u64,
    pub disk_used_bytes: u64,
    /// Bytes stored by Melodi on this agent
    pub melodi_used_bytes: u64,
    pub object_count: u64,
    /// Optional administrator-configured storage quota for this server (in bytes)
    #[serde(default)]
    pub quota_bytes: Option<u64>,
    pub last_heartbeat: DateTime<Utc>,
    #[serde(default)]
    pub ota_status: Option<String>,
}

impl NodeInfo {
    /// Maximum storage bytes this server can physically host for Melodi
    /// (current Melodi usage + real OS free disk space, capped by disk total).
    pub fn physical_limit_bytes(&self) -> u64 {
        self.melodi_used_bytes
            .saturating_add(self.disk_free_bytes)
            .min(self.disk_total_bytes)
    }

    /// Maximum storage bytes allowed on this server considering both configured quota and physical disk.
    pub fn effective_limit_bytes(&self) -> u64 {
        let phys = self.physical_limit_bytes();
        match self.quota_bytes {
            Some(q) => q.min(phys),
            None => phys,
        }
    }

    /// Effective remaining capacity on this agent considering both OS free space and configured quota.
    pub fn available_bytes(&self) -> u64 {
        let quota_avail = match self.quota_bytes {
            Some(q) => q.saturating_sub(self.melodi_used_bytes),
            None => u64::MAX,
        };
        quota_avail.min(self.disk_free_bytes)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatPayload {
    pub node_id: String,
    pub endpoint: String,
    pub version: String,
    pub disk_total_bytes: u64,
    pub disk_free_bytes: u64,
    pub disk_used_bytes: u64,
    pub melodi_used_bytes: u64,
    pub object_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    pub ok: bool,
    pub approved: bool,
    pub ota_public_key_hex: String,
    pub buckets: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrollRequest {
    pub node_id: String,
    pub endpoint: String,
    pub version: String,
    pub disk_total_bytes: u64,
    pub disk_free_bytes: u64,
    pub disk_used_bytes: u64,
    pub melodi_used_bytes: u64,
    pub object_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrollResponse {
    pub ok: bool,
    pub node_id: String,
    pub node_secret: String,
    pub approved: bool,
    pub ota_public_key_hex: String,
    pub buckets: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementEntry {
    pub node_id: String,
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    pub version_id: String,
    pub last_modified: DateTime<Utc>,
    #[serde(default)]
    pub is_delete_marker: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicationOp {
    Put,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicationJobStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationJob {
    pub id: String,
    pub source_bucket: String,
    pub target_bucket: String,
    pub key: String,
    pub op: ReplicationOp,
    pub version_id: Option<String>,
    pub status: ReplicationJobStatus,
    pub attempts: u32,
    pub next_retry_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationLinkStatus {
    pub source_bucket: String,
    pub target_bucket: String,
    pub enabled: bool,
    pub replicate_deletes: bool,
    pub source_objects: usize,
    pub target_objects: usize,
    pub in_sync_objects: usize,
    pub missing_objects: usize,
    pub extra_objects: usize,
    pub pending_jobs: usize,
    pub in_progress_jobs: usize,
    pub failed_jobs: usize,
    pub completed_jobs: usize,
    pub last_sync_at: Option<DateTime<Utc>>,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReplicationSyncResult {
    pub enqueued_puts: usize,
    pub enqueued_deletes: usize,
    pub already_synced: usize,
    pub skipped_pending: usize,
    pub rules_checked: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationStats {
    pub pending: usize,
    pub in_progress: usize,
    pub completed: u64,
    pub failed: usize,
    pub recent_jobs: Vec<ReplicationJob>,
    #[serde(default)]
    pub links: Vec<ReplicationLinkStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OtaRelease {
    pub version: String,
    pub sha256: String,
    pub signature_hex: String,
    pub size_bytes: u64,
    pub uploaded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OtaApplyRequest {
    pub version: String,
    pub download_url: String,
    pub sha256: String,
    pub signature_hex: String,
    pub public_key_hex: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicateFromRequest {
    pub source_endpoint: String,
    pub source_bucket: String,
    pub source_key: String,
    pub source_version_id: Option<String>,
    #[serde(default)]
    pub source_node_token: Option<String>,
    pub target_bucket: String,
    pub target_key: String,
}
