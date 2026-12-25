use crate::auth::sigv4::{build_canonical_request, compute_sigv4_signature, uri_encode_component, uri_encode_path};
use chrono::Utc;
use http::{HeaderMap, HeaderValue};

/// Generates an AWS Signature V4 presigned URL for S3 operations (GET, PUT, DELETE).
#[allow(clippy::too_many_arguments)]
pub fn generate_presigned_url(
    scheme: &str,
    host: &str,
    method: &str,
    bucket: &str,
    key: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
    expires_secs: u64,
    version_id: Option<&str>,
) -> String {
    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let credential = format!("{access_key}/{date_stamp}/{region}/s3/aws4_request");

    let raw_path = format!("/{bucket}/{key}");
    let mut query_params = vec![
        ("X-Amz-Algorithm".to_string(), "AWS4-HMAC-SHA256".to_string()),
        ("X-Amz-Credential".to_string(), credential),
        ("X-Amz-Date".to_string(), amz_date.clone()),
        ("X-Amz-Expires".to_string(), expires_secs.to_string()),
        ("X-Amz-SignedHeaders".to_string(), "host".to_string()),
    ];
    if let Some(vid) = version_id {
        query_params.push(("versionId".to_string(), vid.to_string()));
    }

    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::HOST,
        HeaderValue::from_str(host).unwrap_or_else(|_| HeaderValue::from_static("localhost")),
    );

    let canonical_request = build_canonical_request(
        method,
        &raw_path,
        &query_params,
        &headers,
        &["host"],
        "UNSIGNED-PAYLOAD",
        None,
    );

    let signature = compute_sigv4_signature(
        secret_key,
        &date_stamp,
        region,
        "s3",
        &amz_date,
        &canonical_request,
    );

    query_params.push(("X-Amz-Signature".to_string(), signature));

    let qs = query_params
        .into_iter()
        .map(|(k, v)| format!("{}={}", uri_encode_component(&k), uri_encode_component(&v)))
        .collect::<Vec<_>>()
        .join("&");

    format!("{scheme}://{host}{}?{qs}", uri_encode_path(&raw_path))
}
