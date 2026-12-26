use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum VersioningStatus {
    #[default]
    Unversioned,
    Enabled,
    Suspended,
}

impl VersioningStatus {
    pub fn as_s3_str(&self) -> Option<&'static str> {
        match self {
            Self::Unversioned => None,
            Self::Enabled => Some("Enabled"),
            Self::Suspended => Some("Suspended"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationRule {
    pub target_bucket: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub replicate_deletes: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BucketConfig {
    pub name: String,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub versioning: VersioningStatus,
    #[serde(default)]
    pub policy: Option<String>,
    /// Optional storage quota limit for this bucket (in bytes)
    #[serde(default)]
    pub quota_bytes: Option<u64>,
    /// Target agent node IDs for sharding (empty = all online agents)
    #[serde(default)]
    pub target_nodes: Vec<String>,
    /// Replica buckets associated with this bucket for async replication
    #[serde(default)]
    pub replica_buckets: Vec<ReplicationRule>,
    /// If set, this bucket is locked as a dedicated replication target for the named source bucket
    #[serde(default)]
    pub replicated_from: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionEntry {
    pub version_id: String,
    pub etag: String,
    pub size: u64,
    pub content_type: String,
    #[serde(default)]
    pub user_metadata: BTreeMap<String, String>,
    pub last_modified: DateTime<Utc>,
    #[serde(default)]
    pub is_delete_marker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub bucket: String,
    pub key: String,
    /// Ordered newest-first (index 0 is always the latest version / delete marker)
    pub versions: Vec<VersionEntry>,
}

impl ObjectMeta {
    pub fn latest(&self) -> Option<&VersionEntry> {
        self.versions.first()
    }

    pub fn find_version(&self, version_id: &str) -> Option<&VersionEntry> {
        self.versions.iter().find(|v| v.version_id == version_id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListedObject {
    pub key: String,
    pub version_id: String,
    pub etag: String,
    pub size: u64,
    pub last_modified: DateTime<Utc>,
    pub content_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListedVersion {
    pub key: String,
    pub version_id: String,
    pub etag: String,
    pub size: u64,
    pub last_modified: DateTime<Utc>,
    pub is_latest: bool,
    pub is_delete_marker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListObjectsParams {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub start_after: Option<String>,
    pub max_keys: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListObjectsResult {
    pub contents: Vec<ListedObject>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_continuation_token: Option<String>,
    pub key_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListVersionsResult {
    pub versions: Vec<ListedVersion>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_key_marker: Option<String>,
    pub next_version_id_marker: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteResult {
    pub version_id: Option<String>,
    pub delete_marker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartMeta {
    pub part_number: u32,
    pub etag: String,
    pub size: u64,
    pub last_modified: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultipartMeta {
    pub upload_id: String,
    pub bucket: String,
    pub key: String,
    pub content_type: String,
    #[serde(default)]
    pub user_metadata: BTreeMap<String, String>,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub parts: BTreeMap<u32, PartMeta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BucketSummary {
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub versioning: VersioningStatus,
    pub has_policy: bool,
    pub object_count: u64,
    pub total_size: u64,
    #[serde(default)]
    pub quota_bytes: Option<u64>,
    #[serde(default)]
    pub target_nodes: Vec<String>,
    #[serde(default)]
    pub replica_buckets: Vec<ReplicationRule>,
    #[serde(default)]
    pub replicated_from: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageStats {
    pub bucket_count: usize,
    pub total_objects: u64,
    pub total_versions: u64,
    pub total_size_bytes: u64,
    pub buckets: Vec<BucketSummary>,
}
