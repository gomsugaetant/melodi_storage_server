use chrono::Utc;
use melodi_storage_server::iam::{
    IamUser, Principal, evaluate_access, parse_and_validate_policy, wildcard_match,
};

fn dummy_user(ak: &str) -> Principal {
    Principal::User(IamUser {
        access_key: ak.to_string(),
        secret_key: "secret".to_string(),
        enabled: true,
        policies: vec![],
        created_at: Utc::now(),
    })
}

#[test]
fn test_wildcard_matching() {
    assert!(wildcard_match("s3:*", "s3:GetObject"));
    assert!(wildcard_match("s3:Get*", "s3:GetObjectVersion"));
    assert!(!wildcard_match("s3:Get*", "s3:PutObject"));
    assert!(wildcard_match("arn:aws:s3:::photos/*", "arn:aws:s3:::photos/2026/a.jpg"));
    assert!(!wildcard_match("arn:aws:s3:::photos/*", "arn:aws:s3:::docs/a.pdf"));
}

#[test]
fn test_explicit_deny_overrides_allow() {
    let allow_all = parse_and_validate_policy(
        r#"{
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"] }
            ]
        }"#,
    )
    .unwrap();

    let deny_secrets = parse_and_validate_policy(
        r#"{
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Deny", "Action": ["s3:GetObject", "s3:DeleteObject"], "Resource": ["arn:aws:s3:::prod/secrets/*"] }
            ]
        }"#,
    )
    .unwrap();

    let user = dummy_user("alice");

    assert!(evaluate_access(
        &user,
        &[allow_all.clone(), deny_secrets.clone()],
        None,
        "s3:GetObject",
        Some("prod"),
        Some("public/readme.txt"),
    ));

    assert!(!evaluate_access(
        &user,
        &[allow_all, deny_secrets],
        None,
        "s3:GetObject",
        Some("prod"),
        Some("secrets/keys.json"),
    ));
}

#[test]
fn test_anonymous_bucket_policy() {
    let public_read = parse_and_validate_policy(
        r#"{
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": ["s3:GetObject"],
                    "Resource": ["arn:aws:s3:::public-assets/*"]
                }
            ]
        }"#,
    )
    .unwrap();

    assert!(evaluate_access(
        &Principal::Anonymous,
        &[],
        Some(&public_read),
        "s3:GetObject",
        Some("public-assets"),
        Some("logo.png"),
    ));

    assert!(!evaluate_access(
        &Principal::Anonymous,
        &[],
        Some(&public_read),
        "s3:PutObject",
        Some("public-assets"),
        Some("logo.png"),
    ));
}
