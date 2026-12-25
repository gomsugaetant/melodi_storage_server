use crate::error::{MelodiError, Result};
use crate::iam::types::{Effect, PolicyDocument, Principal, Statement};

pub fn parse_and_validate_policy(raw_json: &str) -> Result<PolicyDocument> {
    let doc: PolicyDocument = serde_json::from_str(raw_json)
        .map_err(|e| MelodiError::MalformedPolicy(format!("Invalid JSON policy: {e}")))?;
    if doc.statement.is_empty() {
        return Err(MelodiError::MalformedPolicy(
            "Policy must contain at least one Statement".to_string(),
        ));
    }
    Ok(doc)
}

/// Evaluates AWS S3-style IAM & Bucket policies.
/// Rule: Explicit Deny > Explicit Allow > Default Deny.
pub fn evaluate_access(
    principal: &Principal,
    user_policies: &[PolicyDocument],
    bucket_policy: Option<&PolicyDocument>,
    action: &str,
    bucket: Option<&str>,
    key: Option<&str>,
) -> bool {
    if principal.is_root() {
        return true;
    }

    let resource_arn = build_resource_arn(bucket, key);
    let mut allowed = false;

    // 1. Evaluate IAM policies attached to the authenticated user
    if let Principal::User(_) = principal {
        for doc in user_policies {
            for stmt in &doc.statement {
                if statement_matches(stmt, action, &resource_arn) {
                    match stmt.effect {
                        Effect::Deny => return false,
                        Effect::Allow => allowed = true,
                    }
                }
            }
        }
    }

    // 2. Evaluate Bucket Policy (applies to both Anonymous and IAM Users)
    if let Some(bpol) = bucket_policy {
        for stmt in &bpol.statement {
            let principal_ok = match (&stmt.principal, principal) {
                (None, Principal::User(_)) => true,
                (None, Principal::Anonymous) => false,
                (Some(spec), Principal::Anonymous) => spec.matches_anonymous(),
                (Some(spec), Principal::User(u)) => spec.matches_user(&u.access_key),
                (_, Principal::Root) => true,
            };
            if principal_ok && statement_matches(stmt, action, &resource_arn) {
                match stmt.effect {
                    Effect::Deny => return false,
                    Effect::Allow => allowed = true,
                }
            }
        }
    }

    allowed
}

pub fn build_resource_arn(bucket: Option<&str>, key: Option<&str>) -> String {
    match (bucket, key) {
        (Some(b), Some(k)) if !k.is_empty() => format!("arn:aws:s3:::{b}/{k}"),
        (Some(b), _) => format!("arn:aws:s3:::{b}"),
        (None, _) => "arn:aws:s3:::*".to_string(),
    }
}

fn statement_matches(stmt: &Statement, action: &str, resource_arn: &str) -> bool {
    let action_ok = stmt
        .action
        .as_slice()
        .iter()
        .any(|pat| wildcard_match(&pat.to_ascii_lowercase(), &action.to_ascii_lowercase()));

    if !action_ok {
        return false;
    }

    stmt.resource
        .as_slice()
        .iter()
        .any(|pat| wildcard_match(pat, resource_arn))
}

/// Glob-style wildcard matcher supporting `*` (any sequence) and `?` (single char).
pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_idx = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}
