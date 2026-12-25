use crate::cluster::types::OtaRelease;
use crate::error::{MelodiError, Result};
use chrono::Utc;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::RwLock;

#[derive(Serialize, Deserialize)]
struct StoredKeypair {
    secret_hex: String,
    public_hex: String,
}

#[derive(Debug)]
pub struct OtaManager {
    ota_dir: PathBuf,
    signing_key: SigningKey,
    public_key_hex: String,
    releases: RwLock<BTreeMap<String, OtaRelease>>,
}

impl OtaManager {
    pub async fn new(sys_dir: &Path) -> Result<Self> {
        let ota_dir = sys_dir.join("ota");
        fs::create_dir_all(&ota_dir).await?;

        let key_path = ota_dir.join("ota_key.json");
        let signing_key = if key_path.exists() {
            let raw = fs::read(&key_path).await?;
            let stored: StoredKeypair = serde_json::from_slice(&raw)
                .map_err(|e| MelodiError::Internal(format!("Corrupt OTA key: {e}")))?;
            let bytes: [u8; 32] = hex::decode(&stored.secret_hex)
                .map_err(|e| MelodiError::Internal(format!("Invalid OTA key hex: {e}")))?
                .try_into()
                .map_err(|_| MelodiError::Internal("Invalid OTA key length".into()))?;
            SigningKey::from_bytes(&bytes)
        } else {
            let sk = SigningKey::generate(&mut OsRng);
            let stored = StoredKeypair {
                secret_hex: hex::encode(sk.to_bytes()),
                public_hex: hex::encode(sk.verifying_key().to_bytes()),
            };
            let bytes = serde_json::to_vec_pretty(&stored)
                .map_err(|e| MelodiError::Internal(e.to_string()))?;
            fs::write(&key_path, bytes).await?;
            sk
        };

        let public_key_hex = hex::encode(signing_key.verifying_key().to_bytes());

        let mut releases = BTreeMap::new();
        let meta_path = ota_dir.join("releases.json");
        if meta_path.exists()
            && let Ok(raw) = fs::read(&meta_path).await
            && let Ok(loaded) = serde_json::from_slice::<BTreeMap<String, OtaRelease>>(&raw)
        {
            releases = loaded;
        }

        Ok(Self {
            ota_dir,
            signing_key,
            public_key_hex,
            releases: RwLock::new(releases),
        })
    }

    pub fn public_key_hex(&self) -> &str {
        &self.public_key_hex
    }

    pub fn binary_path(&self, version: &str) -> PathBuf {
        let safe: String = version
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '.' || *c == '-' || *c == '_')
            .collect();
        self.ota_dir.join(safe).join("melodi_agent")
    }

    pub async fn save_release(&self, version: &str, binary_bytes: &[u8]) -> Result<OtaRelease> {
        if version.is_empty() || version.len() > 64 {
            return Err(MelodiError::InvalidArgument("Invalid version string".into()));
        }
        if binary_bytes.is_empty() {
            return Err(MelodiError::InvalidArgument("Empty agent binary".into()));
        }

        let sha256 = hex::encode(Sha256::digest(binary_bytes));
        let signature = self.signing_key.sign(binary_bytes);
        let signature_hex = hex::encode(signature.to_bytes());

        let dest = self.binary_path(version);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::write(&dest, binary_bytes).await?;

        let rel = OtaRelease {
            version: version.to_string(),
            sha256,
            signature_hex,
            size_bytes: binary_bytes.len() as u64,
            uploaded_at: Utc::now(),
        };

        let mut map = self.releases.write().await;
        map.insert(version.to_string(), rel.clone());
        let bytes = serde_json::to_vec_pretty(&*map)
            .map_err(|e| MelodiError::Internal(e.to_string()))?;
        fs::write(self.ota_dir.join("releases.json"), bytes).await?;
        Ok(rel)
    }

    pub async fn list_releases(&self) -> Vec<OtaRelease> {
        self.releases.read().await.values().cloned().collect()
    }

    pub async fn get_release(&self, version: &str) -> Option<OtaRelease> {
        self.releases.read().await.get(version).cloned()
    }

    pub async fn read_binary(&self, version: &str) -> Result<Vec<u8>> {
        let path = self.binary_path(version);
        fs::read(&path)
            .await
            .map_err(|_| MelodiError::NoSuchKey(format!("OTA release '{version}'")))
    }
}

/// Verifies both SHA-256 digest and Ed25519 signature of an OTA agent binary.
pub fn verify_ota_signature(
    public_key_hex: &str,
    binary_bytes: &[u8],
    expected_sha256: &str,
    signature_hex: &str,
) -> Result<()> {
    let actual_sha = hex::encode(Sha256::digest(binary_bytes));
    if actual_sha != expected_sha256 {
        return Err(MelodiError::InvalidArgument(format!(
            "OTA SHA-256 mismatch: expected {expected_sha256}, got {actual_sha}"
        )));
    }

    let pk_bytes: [u8; 32] = hex::decode(public_key_hex)
        .map_err(|e| MelodiError::InvalidArgument(format!("Invalid public key hex: {e}")))?
        .try_into()
        .map_err(|_| MelodiError::InvalidArgument("Invalid public key length".into()))?;
    let verifying_key = VerifyingKey::from_bytes(&pk_bytes)
        .map_err(|e| MelodiError::InvalidArgument(format!("Invalid Ed25519 key: {e}")))?;

    let sig_bytes: [u8; 64] = hex::decode(signature_hex)
        .map_err(|e| MelodiError::InvalidArgument(format!("Invalid signature hex: {e}")))?
        .try_into()
        .map_err(|_| MelodiError::InvalidArgument("Invalid signature length".into()))?;
    let signature = Signature::from_bytes(&sig_bytes);

    verifying_key
        .verify(binary_bytes, &signature)
        .map_err(|_| MelodiError::AccessDenied)?;

    Ok(())
}
