use crate::error::{MelodiError, Result};
use chrono::{DateTime, Duration, Utc};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use subtle::ConstantTimeEq;
use tokio::fs;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfraApiKey {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    #[serde(skip_serializing)]
    pub key_hash: String,
    #[serde(default = "default_true")]
    pub auto_approve: bool,
    #[serde(default)]
    pub max_uses: Option<u32>,
    #[serde(default)]
    pub uses: u32,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub revoked: bool,
    pub created_at: DateTime<Utc>,
}

/// Internal persisted representation (includes `key_hash` on disk, unlike public API view).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredInfraApiKey {
    id: String,
    name: String,
    key_prefix: String,
    key_hash: String,
    #[serde(default = "default_true")]
    auto_approve: bool,
    #[serde(default)]
    max_uses: Option<u32>,
    #[serde(default)]
    uses: u32,
    #[serde(default)]
    expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    revoked: bool,
    created_at: DateTime<Utc>,
}

impl From<&StoredInfraApiKey> for InfraApiKey {
    fn from(s: &StoredInfraApiKey) -> Self {
        Self {
            id: s.id.clone(),
            name: s.name.clone(),
            key_prefix: s.key_prefix.clone(),
            key_hash: s.key_hash.clone(),
            auto_approve: s.auto_approve,
            max_uses: s.max_uses,
            uses: s.uses,
            expires_at: s.expires_at,
            revoked: s.revoked,
            created_at: s.created_at,
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeCredential {
    pub node_id: String,
    pub node_secret: String,
    pub enrolled_by_key_id: String,
    pub approved: bool,
    pub revoked: bool,
    pub enrolled_at: DateTime<Utc>,
}

#[derive(Debug)]
pub struct EnrollmentManager {
    keys_path: PathBuf,
    creds_path: PathBuf,
    keys: RwLock<BTreeMap<String, StoredInfraApiKey>>,
    creds: RwLock<BTreeMap<String, NodeCredential>>,
}

impl EnrollmentManager {
    pub async fn new(sys_dir: &Path) -> Result<Self> {
        let cluster_dir = sys_dir.join("cluster");
        fs::create_dir_all(&cluster_dir).await?;
        let keys_path = cluster_dir.join("infra_keys.json");
        let creds_path = cluster_dir.join("node_credentials.json");

        let mut keys = BTreeMap::new();
        if keys_path.exists()
            && let Ok(raw) = fs::read(&keys_path).await
            && let Ok(loaded) = serde_json::from_slice::<BTreeMap<String, StoredInfraApiKey>>(&raw)
        {
            keys = loaded;
        }

        let mut creds = BTreeMap::new();
        if creds_path.exists()
            && let Ok(raw) = fs::read(&creds_path).await
            && let Ok(loaded) = serde_json::from_slice::<BTreeMap<String, NodeCredential>>(&raw)
        {
            creds = loaded;
        }

        Ok(Self {
            keys_path,
            creds_path,
            keys: RwLock::new(keys),
            creds: RwLock::new(creds),
        })
    }

    async fn persist_keys(&self, map: &BTreeMap<String, StoredInfraApiKey>) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(map)
            .map_err(|e| MelodiError::Internal(format!("Serialize infra keys failed: {e}")))?;
        let tmp = self.keys_path.with_extension("json.tmp");
        fs::write(&tmp, bytes).await?;
        fs::rename(&tmp, &self.keys_path).await?;
        Ok(())
    }

    async fn persist_creds(&self, map: &BTreeMap<String, NodeCredential>) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(map)
            .map_err(|e| MelodiError::Internal(format!("Serialize node creds failed: {e}")))?;
        let tmp = self.creds_path.with_extension("json.tmp");
        fs::write(&tmp, bytes).await?;
        fs::rename(&tmp, &self.creds_path).await?;
        Ok(())
    }

    /// Creates a new Infrastructure API Key. Returns `(metadata, plaintext_key)`.
    /// The plaintext key is never stored; only its SHA-256 hash is persisted.
    pub async fn create_key(
        &self,
        name: String,
        auto_approve: bool,
        max_uses: Option<u32>,
        expires_in_hours: Option<u64>,
    ) -> Result<(InfraApiKey, String)> {
        let clean_name = name.trim().to_string();
        if clean_name.is_empty() {
            return Err(MelodiError::InvalidArgument(
                "Infrastructure key name cannot be empty".into(),
            ));
        }

        let mut raw_bytes = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut raw_bytes);
        let plaintext = format!("mld_infra_{}", hex::encode(raw_bytes));
        let key_prefix = format!("{}...", &plaintext[..18]);
        let key_hash = hash_secret(&plaintext);

        let mut id_bytes = [0u8; 6];
        rand::thread_rng().fill_bytes(&mut id_bytes);
        let id = format!("key_{}", hex::encode(id_bytes));

        let now = Utc::now();
        let expires_at = expires_in_hours
            .filter(|&h| h > 0)
            .map(|h| now + Duration::hours(h as i64));

        let stored = StoredInfraApiKey {
            id: id.clone(),
            name: clean_name,
            key_prefix,
            key_hash,
            auto_approve,
            max_uses: max_uses.filter(|&m| m > 0),
            uses: 0,
            expires_at,
            revoked: false,
            created_at: now,
        };

        let public_view = InfraApiKey::from(&stored);
        let mut keys = self.keys.write().await;
        keys.insert(id, stored);
        self.persist_keys(&keys).await?;
        Ok((public_view, plaintext))
    }

    pub async fn list_keys(&self) -> Vec<InfraApiKey> {
        let mut list: Vec<InfraApiKey> = self
            .keys
            .read()
            .await
            .values()
            .map(InfraApiKey::from)
            .collect();
        list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        list
    }

    pub async fn revoke_key(&self, id: &str) -> Result<InfraApiKey> {
        let mut keys = self.keys.write().await;
        let key = keys
            .get_mut(id)
            .ok_or_else(|| MelodiError::InvalidArgument(format!("Unknown infra key '{id}'")))?;
        key.revoked = true;
        let view = InfraApiKey::from(&*key);
        self.persist_keys(&keys).await?;
        Ok(view)
    }

    pub async fn delete_key(&self, id: &str) -> Result<()> {
        let mut keys = self.keys.write().await;
        if keys.remove(id).is_none() {
            return Err(MelodiError::InvalidArgument(format!(
                "Unknown infra key '{id}'"
            )));
        }
        self.persist_keys(&keys).await
    }

    /// Enrolls a node using an Infrastructure API Key and issues a unique per-node secret.
    pub async fn enroll_node(
        &self,
        api_key_plaintext: &str,
        node_id: &str,
    ) -> Result<NodeCredential> {
        if node_id.trim().is_empty() || node_id.len() > 128 {
            return Err(MelodiError::InvalidArgument("Invalid node_id".into()));
        }

        let provided_hash = hash_secret(api_key_plaintext);
        let now = Utc::now();

        let (key_id, auto_approve) = {
            let mut keys = self.keys.write().await;
            let found = keys.values_mut().find(|k| {
                bool::from(k.key_hash.as_bytes().ct_eq(provided_hash.as_bytes()))
            });

            let Some(key) = found else {
                return Err(MelodiError::AccessDenied);
            };

            if key.revoked {
                return Err(MelodiError::AccessDenied);
            }
            if let Some(exp) = key.expires_at
                && now > exp
            {
                return Err(MelodiError::RequestExpired);
            }
            if let Some(max) = key.max_uses
                && key.uses >= max
            {
                return Err(MelodiError::AccessDenied);
            }

            key.uses += 1;
            let info = (key.id.clone(), key.auto_approve);
            self.persist_keys(&keys).await?;
            info
        };

        let mut sec_bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut sec_bytes);
        let node_secret = format!("mld_node_{}", hex::encode(sec_bytes));

        let cred = NodeCredential {
            node_id: node_id.to_string(),
            node_secret,
            enrolled_by_key_id: key_id,
            approved: auto_approve,
            revoked: false,
            enrolled_at: now,
        };

        let mut creds = self.creds.write().await;
        creds.insert(node_id.to_string(), cred.clone());
        self.persist_creds(&creds).await?;
        Ok(cred)
    }

    /// Verifies a per-node token on heartbeat. Returns `Ok(approved)` or `Err(AccessDenied)`.
    pub async fn verify_node_token(&self, node_id: &str, token: &str) -> Result<bool> {
        let creds = self.creds.read().await;
        let Some(cred) = creds.get(node_id) else {
            return Err(MelodiError::AccessDenied);
        };
        if cred.revoked {
            return Err(MelodiError::AccessDenied);
        }
        if !bool::from(cred.node_secret.as_bytes().ct_eq(token.as_bytes())) {
            return Err(MelodiError::AccessDenied);
        }
        Ok(cred.approved)
    }

    pub async fn get_node_secret(&self, node_id: &str) -> Option<String> {
        self.creds
            .read()
            .await
            .get(node_id)
            .filter(|c| !c.revoked)
            .map(|c| c.node_secret.clone())
    }

    pub async fn approve_node(&self, node_id: &str) -> Result<()> {
        let mut creds = self.creds.write().await;
        if let Some(cred) = creds.get_mut(node_id) {
            cred.approved = true;
            cred.revoked = false;
            self.persist_creds(&creds).await?;
        }
        Ok(())
    }

    pub async fn revoke_node(&self, node_id: &str) -> Result<()> {
        let mut creds = self.creds.write().await;
        if let Some(cred) = creds.get_mut(node_id) {
            cred.revoked = true;
            cred.approved = false;
            self.persist_creds(&creds).await?;
        }
        Ok(())
    }
}

fn hash_secret(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}
