pub mod policy;
pub mod types;

pub use policy::{evaluate_access, parse_and_validate_policy, wildcard_match};
pub use types::*;

use crate::error::{MelodiError, Result};
use chrono::Utc;
use rand::Rng;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::RwLock;

#[derive(Debug)]
pub struct IamStore {
    iam_dir: PathBuf,
    root_user: String,
    root_password: String,
    users: RwLock<BTreeMap<String, IamUser>>,
    policies: RwLock<BTreeMap<String, StoredPolicy>>,
}

impl IamStore {
    pub async fn new(sys_dir: &Path, root_user: String, root_password: String) -> Result<Self> {
        let iam_dir = sys_dir.join("iam");
        fs::create_dir_all(iam_dir.join("users")).await?;
        fs::create_dir_all(iam_dir.join("policies")).await?;

        let store = Self {
            iam_dir,
            root_user,
            root_password,
            users: RwLock::new(BTreeMap::new()),
            policies: RwLock::new(BTreeMap::new()),
        };

        store.ensure_builtin_policies().await?;
        store.load_all().await?;
        Ok(store)
    }

    pub fn root_user(&self) -> &str {
        &self.root_user
    }

    pub fn root_password(&self) -> &str {
        &self.root_password
    }

    async fn ensure_builtin_policies(&self) -> Result<()> {
        let builtins = vec![
            (
                "readwrite",
                r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:*"],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}"#,
            ),
            (
                "readonly",
                r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:GetObject", "s3:ListAllMyBuckets", "s3:ListBucket", "s3:ListBucketVersions", "s3:GetObjectVersion"],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}"#,
            ),
            (
                "writeonly",
                r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}"#,
            ),
            (
                "consoleAdmin",
                r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:*", "admin:*"],
      "Resource": ["arn:aws:s3:::*", "*"]
    }
  ]
}"#,
            ),
        ];

        for (name, doc_json) in builtins {
            let path = self.policy_path(name);
            if !path.exists() {
                let doc: PolicyDocument = serde_json::from_str(doc_json)
                    .map_err(|e| MelodiError::Internal(format!("Builtin policy error: {e}")))?;
                let sp = StoredPolicy {
                    name: name.to_string(),
                    document: doc,
                    builtin: true,
                    created_at: Utc::now(),
                };
                let bytes = serde_json::to_vec_pretty(&sp)
                    .map_err(|e| MelodiError::Internal(e.to_string()))?;
                fs::write(&path, bytes).await?;
            }
        }
        Ok(())
    }

    async fn load_all(&self) -> Result<()> {
        // Load policies
        let mut pol_map = BTreeMap::new();
        let mut rd = fs::read_dir(self.iam_dir.join("policies")).await?;
        while let Some(entry) = rd.next_entry().await? {
            if entry.path().extension().and_then(|s| s.to_str()) == Some("json")
                && let Ok(raw) = fs::read(entry.path()).await
                && let Ok(pol) = serde_json::from_slice::<StoredPolicy>(&raw)
            {
                pol_map.insert(pol.name.clone(), pol);
            }
        }
        *self.policies.write().await = pol_map;

        // Load users
        let mut user_map = BTreeMap::new();
        let mut rd = fs::read_dir(self.iam_dir.join("users")).await?;
        while let Some(entry) = rd.next_entry().await? {
            if entry.path().extension().and_then(|s| s.to_str()) == Some("json")
                && let Ok(raw) = fs::read(entry.path()).await
                && let Ok(u) = serde_json::from_slice::<IamUser>(&raw)
            {
                user_map.insert(u.access_key.clone(), u);
            }
        }
        *self.users.write().await = user_map;
        Ok(())
    }

    fn user_path(&self, access_key: &str) -> PathBuf {
        self.iam_dir
            .join("users")
            .join(format!("{access_key}.json"))
    }

    fn policy_path(&self, name: &str) -> PathBuf {
        self.iam_dir.join("policies").join(format!("{name}.json"))
    }

    pub async fn get_secret_key(&self, access_key: &str) -> Option<(String, Principal)> {
        if access_key == self.root_user {
            return Some((self.root_password.clone(), Principal::Root));
        }
        let users = self.users.read().await;
        if let Some(u) = users.get(access_key)
            && u.enabled
        {
            return Some((u.secret_key.clone(), Principal::User(u.clone())));
        }
        None
    }

    pub async fn authenticate_password(&self, access_key: &str, secret_key: &str) -> Option<Principal> {
        use subtle::ConstantTimeEq;
        if let Some((expected_secret, principal)) = self.get_secret_key(access_key).await
            && expected_secret.as_bytes().ct_eq(secret_key.as_bytes()).into()
        {
            return Some(principal);
        }
        None
    }

    pub async fn list_users(&self) -> Vec<IamUser> {
        self.users.read().await.values().cloned().collect()
    }

    pub async fn create_user(
        &self,
        access_key: Option<String>,
        secret_key: Option<String>,
        policies: Vec<String>,
    ) -> Result<IamUser> {
        let ak = access_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| generate_random_key(20, true));
        let sk = secret_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| generate_random_key(40, false));

        if ak == self.root_user {
            return Err(MelodiError::InvalidArgument(
                "Cannot create IAM user with same access key as root".to_string(),
            ));
        }
        validate_iam_name(&ak)?;

        // Validate referenced policies exist
        {
            let pols = self.policies.read().await;
            for p in &policies {
                if !pols.contains_key(p) {
                    return Err(MelodiError::InvalidArgument(format!(
                        "Policy '{p}' does not exist"
                    )));
                }
            }
        }

        let user = IamUser {
            access_key: ak.clone(),
            secret_key: sk,
            enabled: true,
            policies,
            created_at: Utc::now(),
        };

        let bytes =
            serde_json::to_vec_pretty(&user).map_err(|e| MelodiError::Internal(e.to_string()))?;
        fs::write(self.user_path(&ak), bytes).await?;
        self.users.write().await.insert(ak, user.clone());
        Ok(user)
    }

    pub async fn update_user(
        &self,
        access_key: &str,
        enabled: Option<bool>,
        policies: Option<Vec<String>>,
    ) -> Result<IamUser> {
        let mut users = self.users.write().await;
        let user = users.get_mut(access_key).ok_or(MelodiError::InvalidAccessKeyId)?;

        if let Some(en) = enabled {
            user.enabled = en;
        }
        if let Some(pols) = policies {
            let existing = self.policies.read().await;
            for p in &pols {
                if !existing.contains_key(p) {
                    return Err(MelodiError::InvalidArgument(format!(
                        "Policy '{p}' does not exist"
                    )));
                }
            }
            user.policies = pols;
        }

        let updated = user.clone();
        let bytes = serde_json::to_vec_pretty(&updated)
            .map_err(|e| MelodiError::Internal(e.to_string()))?;
        fs::write(self.user_path(access_key), bytes).await?;
        Ok(updated)
    }

    pub async fn delete_user(&self, access_key: &str) -> Result<()> {
        let removed = self.users.write().await.remove(access_key);
        if removed.is_none() {
            return Err(MelodiError::InvalidAccessKeyId);
        }
        let path = self.user_path(access_key);
        if path.exists() {
            fs::remove_file(path).await?;
        }
        Ok(())
    }

    pub async fn list_policies(&self) -> Vec<StoredPolicy> {
        self.policies.read().await.values().cloned().collect()
    }

    pub async fn put_policy(&self, name: &str, document_json: &str) -> Result<StoredPolicy> {
        validate_iam_name(name)?;
        let doc = parse_and_validate_policy(document_json)?;
        let pol = StoredPolicy {
            name: name.to_string(),
            document: doc,
            builtin: false,
            created_at: Utc::now(),
        };
        let bytes =
            serde_json::to_vec_pretty(&pol).map_err(|e| MelodiError::Internal(e.to_string()))?;
        fs::write(self.policy_path(name), bytes).await?;
        self.policies
            .write()
            .await
            .insert(name.to_string(), pol.clone());
        Ok(pol)
    }

    pub async fn delete_policy(&self, name: &str) -> Result<()> {
        let mut pols = self.policies.write().await;
        if let Some(existing) = pols.get(name) {
            if existing.builtin {
                return Err(MelodiError::InvalidArgument(
                    "Cannot delete built-in policy".to_string(),
                ));
            }
        } else {
            return Err(MelodiError::InvalidArgument(format!(
                "Policy '{name}' not found"
            )));
        }
        pols.remove(name);
        let path = self.policy_path(name);
        if path.exists() {
            fs::remove_file(path).await?;
        }
        Ok(())
    }

    pub async fn get_user_policies(&self, user: &IamUser) -> Vec<PolicyDocument> {
        let pols = self.policies.read().await;
        user.policies
            .iter()
            .filter_map(|name| pols.get(name).map(|sp| sp.document.clone()))
            .collect()
    }

    pub async fn authorize(
        &self,
        principal: &Principal,
        action: &str,
        bucket: Option<&str>,
        key: Option<&str>,
        bucket_policy_json: Option<&str>,
    ) -> Result<()> {
        let user_policies = match principal {
            Principal::Root => return Ok(()),
            Principal::User(u) => self.get_user_policies(u).await,
            Principal::Anonymous => Vec::new(),
        };

        let bucket_policy = match bucket_policy_json {
            Some(raw) => serde_json::from_str::<PolicyDocument>(raw).ok(),
            None => None,
        };

        if evaluate_access(principal, &user_policies, bucket_policy.as_ref(), action, bucket, key) {
            Ok(())
        } else {
            Err(MelodiError::AccessDenied)
        }
    }
}

fn validate_iam_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' || c == '@')
    {
        return Err(MelodiError::InvalidArgument(format!(
            "Invalid IAM identifier: '{name}'"
        )));
    }
    Ok(())
}

fn generate_random_key(len: usize, uppercase_alnum: bool) -> String {
    const UPPER: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    const MIXED: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let alphabet = if uppercase_alnum { UPPER } else { MIXED };
    let mut rng = rand::thread_rng();
    (0..len)
        .map(|_| alphabet[rng.gen_range(0..alphabet.len())] as char)
        .collect()
}
