use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IamUser {
    pub access_key: String,
    pub secret_key: String,
    pub enabled: bool,
    #[serde(default)]
    pub policies: Vec<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum Principal {
    Root,
    User(IamUser),
    Anonymous,
}

impl Principal {
    pub fn display_name(&self) -> String {
        match self {
            Self::Root => "root".to_string(),
            Self::User(u) => u.access_key.clone(),
            Self::Anonymous => "anonymous".to_string(),
        }
    }

    pub fn is_root(&self) -> bool {
        matches!(self, Self::Root)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredPolicy {
    pub name: String,
    pub document: PolicyDocument,
    #[serde(default)]
    pub builtin: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct PolicyDocument {
    #[serde(default = "default_version")]
    pub version: String,
    pub statement: Vec<Statement>,
}

fn default_version() -> String {
    "2012-10-17".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Statement {
    #[serde(default)]
    pub sid: Option<String>,
    pub effect: Effect,
    #[serde(default)]
    pub principal: Option<PrincipalSpec>,
    pub action: StringOrVec,
    pub resource: StringOrVec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Effect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StringOrVec {
    One(String),
    Many(Vec<String>),
}

impl StringOrVec {
    pub fn as_slice(&self) -> Vec<&str> {
        match self {
            Self::One(s) => vec![s.as_str()],
            Self::Many(v) => v.iter().map(|s| s.as_str()).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PrincipalSpec {
    Wildcard(String),
    AwsMap {
        #[serde(rename = "AWS")]
        aws: StringOrVec,
    },
}

impl PrincipalSpec {
    pub fn matches_anonymous(&self) -> bool {
        match self {
            Self::Wildcard(s) => s == "*",
            Self::AwsMap { aws } => aws.as_slice().iter().any(|p| *p == "*"),
        }
    }

    pub fn matches_user(&self, access_key: &str) -> bool {
        match self {
            Self::Wildcard(s) => s == "*",
            Self::AwsMap { aws } => aws
                .as_slice()
                .iter()
                .any(|p| *p == "*" || *p == access_key || p.ends_with(&format!(":{access_key}"))),
        }
    }
}
