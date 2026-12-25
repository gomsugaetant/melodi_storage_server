use crate::cluster::types::{HeartbeatPayload, NodeInfo, NodeStatus};
use crate::error::{MelodiError, Result};
use chrono::Utc;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::RwLock;

const HEARTBEAT_TIMEOUT_SECS: i64 = 20;

#[derive(Debug)]
pub struct NodeRegistry {
    store_path: PathBuf,
    nodes: RwLock<BTreeMap<String, NodeInfo>>,
}

impl NodeRegistry {
    pub async fn new(sys_dir: &Path) -> Result<Self> {
        let cluster_dir = sys_dir.join("cluster");
        fs::create_dir_all(&cluster_dir).await?;
        let store_path = cluster_dir.join("nodes.json");

        let mut initial = BTreeMap::new();
        if store_path.exists()
            && let Ok(raw) = fs::read(&store_path).await
            && let Ok(loaded) = serde_json::from_slice::<BTreeMap<String, NodeInfo>>(&raw)
        {
            initial = loaded;
        }

        Ok(Self {
            store_path,
            nodes: RwLock::new(initial),
        })
    }

    async fn persist(&self, map: &BTreeMap<String, NodeInfo>) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(map)
            .map_err(|e| MelodiError::Internal(format!("Serialize nodes failed: {e}")))?;
        let tmp = self.store_path.with_extension("json.tmp");
        fs::write(&tmp, bytes).await?;
        fs::rename(&tmp, &self.store_path).await?;
        Ok(())
    }

    pub async fn record_heartbeat(&self, hb: HeartbeatPayload) -> Result<NodeInfo> {
        self.record_heartbeat_with_status(hb, NodeStatus::Online).await
    }

    pub async fn record_heartbeat_with_status(
        &self,
        hb: HeartbeatPayload,
        status: NodeStatus,
    ) -> Result<NodeInfo> {
        let mut nodes = self.nodes.write().await;
        let existing_quota = nodes.get(&hb.node_id).and_then(|n| n.quota_bytes);

        let info = NodeInfo {
            node_id: hb.node_id.clone(),
            endpoint: hb.endpoint,
            version: hb.version,
            status,
            disk_total_bytes: hb.disk_total_bytes,
            disk_free_bytes: hb.disk_free_bytes,
            disk_used_bytes: hb.disk_used_bytes,
            melodi_used_bytes: hb.melodi_used_bytes,
            object_count: hb.object_count,
            quota_bytes: existing_quota,
            last_heartbeat: Utc::now(),
            ota_status: None,
        };

        nodes.insert(hb.node_id, info.clone());
        self.persist(&nodes).await?;
        Ok(info)
    }

    pub async fn list_nodes(&self) -> Vec<NodeInfo> {
        let now = Utc::now();
        let nodes = self.nodes.read().await;
        nodes
            .values()
            .cloned()
            .map(|mut n| {
                if n.status == NodeStatus::Online
                    && now.signed_duration_since(n.last_heartbeat).num_seconds()
                        > HEARTBEAT_TIMEOUT_SECS
                {
                    n.status = NodeStatus::Offline;
                }
                n
            })
            .collect()
    }

    pub async fn online_nodes(&self) -> Vec<NodeInfo> {
        self.list_nodes()
            .await
            .into_iter()
            .filter(|n| n.status == NodeStatus::Online)
            .collect()
    }

    pub async fn get_node(&self, node_id: &str) -> Option<NodeInfo> {
        self.list_nodes()
            .await
            .into_iter()
            .find(|n| n.node_id == node_id)
    }

    pub async fn set_node_quota(&self, node_id: &str, quota_bytes: Option<u64>) -> Result<NodeInfo> {
        let mut nodes = self.nodes.write().await;
        let node = nodes.get_mut(node_id).ok_or_else(|| {
            MelodiError::InvalidArgument(format!("Unknown agent node '{node_id}'"))
        })?;
        if let Some(q) = quota_bytes {
            let phys_max = node.physical_limit_bytes();
            if phys_max > 0 && q > phys_max {
                return Err(MelodiError::InvalidArgument(format!(
                    "Server quota ({q} bytes) exceeds real physical disk limit of '{}' ({phys_max} bytes)",
                    node.node_id
                )));
            }
        }
        node.quota_bytes = quota_bytes;
        let cloned = node.clone();
        self.persist(&nodes).await?;
        Ok(cloned)
    }

    pub async fn set_node_ota_status(
        &self,
        node_id: &str,
        status: NodeStatus,
        msg: Option<String>,
    ) -> Result<()> {
        let mut nodes = self.nodes.write().await;
        if let Some(node) = nodes.get_mut(node_id) {
            node.status = status;
            node.ota_status = msg;
            self.persist(&nodes).await?;
        }
        Ok(())
    }

    pub async fn remove_node(&self, node_id: &str) -> Result<()> {
        let mut nodes = self.nodes.write().await;
        if nodes.remove(node_id).is_none() {
            return Err(MelodiError::InvalidArgument(format!(
                "Unknown agent node '{node_id}'"
            )));
        }
        self.persist(&nodes).await?;
        Ok(())
    }

    /// Immediately updates cached usage after a Put/Delete so rapid uploads respect quotas
    /// even before the next periodic heartbeat arrives.
    pub async fn adjust_usage(&self, node_id: &str, size_delta: i64, object_delta: i64) {
        let mut nodes = self.nodes.write().await;
        if let Some(node) = nodes.get_mut(node_id) {
            if size_delta >= 0 {
                let d = size_delta as u64;
                node.melodi_used_bytes = node.melodi_used_bytes.saturating_add(d);
                node.disk_free_bytes = node.disk_free_bytes.saturating_sub(d);
            } else {
                let d = (-size_delta) as u64;
                node.melodi_used_bytes = node.melodi_used_bytes.saturating_sub(d);
                node.disk_free_bytes = node.disk_free_bytes.saturating_add(d);
            }
            if object_delta >= 0 {
                node.object_count = node.object_count.saturating_add(object_delta as u64);
            } else {
                node.object_count = node.object_count.saturating_sub((-object_delta) as u64);
            }
        }
    }
}
