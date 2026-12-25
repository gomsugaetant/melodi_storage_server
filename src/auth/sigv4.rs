use crate::error::{MelodiError, Result};
use crate::iam::{IamStore, Principal};
use bytes::Bytes;
use chrono::{DateTime, NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use http::{HeaderMap, Method, Uri};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone)]
pub struct AuthResult {
    pub principal: Principal,
    pub is_aws_chunked: bool,
}

/// Verifies an incoming HTTP request using AWS Signature Version 4
/// (either Authorization header or Presigned URL query parameters).
/// Returns `Principal::Anonymous` if no credentials were supplied.
pub async fn verify_request(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    iam: &IamStore,
    default_region: &str,
) -> Result<AuthResult> {
    let query_params = parse_query_params(uri.query().unwrap_or(""));

    // 1. Check Presigned URL (X-Amz-Algorithm in query string)
    if let Some((_, algo)) = query_params
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("X-Amz-Algorithm"))
    {
        if algo != "AWS4-HMAC-SHA256" {
            return Err(MelodiError::AuthorizationHeaderMalformed(format!(
                "Unsupported algorithm: {algo}"
            )));
        }
        return verify_presigned(method, uri, headers, &query_params, iam).await;
    }

    // 2. Check Authorization header
    let Some(auth_val) = headers.get(http::header::AUTHORIZATION) else {
        return Ok(AuthResult {
            principal: Principal::Anonymous,
            is_aws_chunked: false,
        });
    };

    let auth_str = auth_val
        .to_str()
        .map_err(|_| MelodiError::AuthorizationHeaderMalformed("Non-UTF8 header".into()))?;

    if !auth_str.starts_with("AWS4-HMAC-SHA256 ") {
        return Err(MelodiError::AuthorizationHeaderMalformed(
            "Only AWS4-HMAC-SHA256 is supported".into(),
        ));
    }

    verify_header_sigv4(method, uri, headers, &query_params, auth_str, iam, default_region).await
}

async fn verify_header_sigv4(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    query_params: &[(String, String)],
    auth_str: &str,
    iam: &IamStore,
    _default_region: &str,
) -> Result<AuthResult> {
    let rest = auth_str.trim_start_matches("AWS4-HMAC-SHA256 ").trim();
    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;

    for part in rest.split(',') {
        let part = part.trim();
        if let Some((k, v)) = part.split_once('=') {
            match k.trim() {
                "Credential" => credential = Some(v.trim().to_string()),
                "SignedHeaders" => signed_headers = Some(v.trim().to_string()),
                "Signature" => signature = Some(v.trim().to_string()),
                _ => {}
            }
        }
    }

    let credential = credential
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing Credential".into()))?;
    let signed_headers_str = signed_headers.ok_or_else(|| {
        MelodiError::AuthorizationHeaderMalformed("Missing SignedHeaders".into())
    })?;
    let provided_sig = signature
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing Signature".into()))?;

    let (access_key, date_stamp, region, service) = parse_credential(&credential)?;
    if service != "s3" {
        return Err(MelodiError::AuthorizationHeaderMalformed(format!(
            "Invalid service '{service}', expected 's3'"
        )));
    }

    let (secret_key, principal) = iam
        .get_secret_key(&access_key)
        .await
        .ok_or(MelodiError::InvalidAccessKeyId)?;

    let amz_date = headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing x-amz-date".into()))?;

    validate_timestamp_skew(amz_date, 900)?;

    let payload_hash = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("UNSIGNED-PAYLOAD");

    let is_aws_chunked = payload_hash == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
        || headers
            .get(http::header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("aws-chunked"));

    let signed_headers: Vec<&str> = signed_headers_str.split(';').collect();
    let canonical_request = build_canonical_request(
        method.as_str(),
        uri.path(),
        query_params,
        headers,
        &signed_headers,
        payload_hash,
        None,
    );

    let expected_sig = compute_sigv4_signature(
        &secret_key,
        &date_stamp,
        &region,
        &service,
        amz_date,
        &canonical_request,
    );

    if !bool::from(
        expected_sig
            .as_bytes()
            .ct_eq(provided_sig.to_ascii_lowercase().as_bytes()),
    ) {
        return Err(MelodiError::SignatureDoesNotMatch);
    }

    Ok(AuthResult {
        principal,
        is_aws_chunked,
    })
}

async fn verify_presigned(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    query_params: &[(String, String)],
    iam: &IamStore,
) -> Result<AuthResult> {
    let get_q = |name: &str| -> Option<String> {
        query_params
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    };

    let credential = get_q("X-Amz-Credential")
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing X-Amz-Credential".into()))?;
    let amz_date = get_q("X-Amz-Date")
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing X-Amz-Date".into()))?;
    let expires_str = get_q("X-Amz-Expires")
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing X-Amz-Expires".into()))?;
    let signed_headers_str = get_q("X-Amz-SignedHeaders").ok_or_else(|| {
        MelodiError::AuthorizationHeaderMalformed("Missing X-Amz-SignedHeaders".into())
    })?;
    let provided_sig = get_q("X-Amz-Signature")
        .ok_or_else(|| MelodiError::AuthorizationHeaderMalformed("Missing X-Amz-Signature".into()))?;

    let expires: i64 = expires_str
        .parse()
        .map_err(|_| MelodiError::AuthorizationHeaderMalformed("Invalid X-Amz-Expires".into()))?;
    if !(1..=604800).contains(&expires) {
        return Err(MelodiError::AuthorizationHeaderMalformed(
            "X-Amz-Expires must be between 1 and 604800".into(),
        ));
    }

    let req_time = parse_amz_date(&amz_date)?;
    let now = Utc::now();
    if now.signed_duration_since(req_time).num_seconds() > expires {
        return Err(MelodiError::RequestExpired);
    }

    let (access_key, date_stamp, region, service) = parse_credential(&credential)?;
    let (secret_key, principal) = iam
        .get_secret_key(&access_key)
        .await
        .ok_or(MelodiError::InvalidAccessKeyId)?;

    let signed_headers: Vec<&str> = signed_headers_str.split(';').collect();
    let canonical_request = build_canonical_request(
        method.as_str(),
        uri.path(),
        query_params,
        headers,
        &signed_headers,
        "UNSIGNED-PAYLOAD",
        Some("X-Amz-Signature"),
    );

    let expected_sig = compute_sigv4_signature(
        &secret_key,
        &date_stamp,
        &region,
        &service,
        &amz_date,
        &canonical_request,
    );

    if !bool::from(
        expected_sig
            .as_bytes()
            .ct_eq(provided_sig.to_ascii_lowercase().as_bytes()),
    ) {
        return Err(MelodiError::SignatureDoesNotMatch);
    }

    Ok(AuthResult {
        principal,
        is_aws_chunked: false,
    })
}

pub fn build_canonical_request(
    method: &str,
    raw_path: &str,
    query_params: &[(String, String)],
    headers: &HeaderMap,
    signed_headers: &[&str],
    payload_hash: &str,
    exclude_query_param: Option<&str>,
) -> String {
    // 1. Canonical URI (decode first then re-encode cleanly per AWS rules)
    let decoded_path = percent_encoding::percent_decode_str(raw_path).decode_utf8_lossy();
    let canonical_uri = if decoded_path.is_empty() {
        "/".to_string()
    } else {
        uri_encode_path(&decoded_path)
    };

    // 2. Canonical Query String
    let mut encoded_pairs: Vec<(String, String)> = query_params
        .iter()
        .filter(|(k, _)| {
            exclude_query_param.is_none_or(|ex| !k.eq_ignore_ascii_case(ex))
        })
        .map(|(k, v)| (uri_encode_component(k), uri_encode_component(v)))
        .collect();
    encoded_pairs.sort();
    let canonical_query = encoded_pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    // 3. Canonical Headers & Signed Headers
    let mut canonical_headers = String::new();
    let mut lower_signed: Vec<String> = signed_headers
        .iter()
        .map(|h| h.trim().to_ascii_lowercase())
        .collect();
    lower_signed.sort();
    lower_signed.dedup();

    for name in &lower_signed {
        let mut vals: Vec<String> = headers
            .get_all(name.as_str())
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(collapse_whitespace)
            .collect();
        if vals.is_empty() && name == "host"
            && let Some(h) = headers.get(http::header::HOST).and_then(|v| v.to_str().ok())
        {
            vals.push(collapse_whitespace(h));
        }
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(&vals.join(","));
        canonical_headers.push('\n');
    }

    let signed_headers_joined = lower_signed.join(";");

    format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers_joined}\n{payload_hash}"
    )
}

pub fn compute_sigv4_signature(
    secret_key: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    amz_date: &str,
    canonical_request: &str,
) -> String {
    let hashed_canonical = sha256_hex(canonical_request.as_bytes());
    let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashed_canonical}");

    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");

    hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()))
}

pub fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC can take key of any size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

pub fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn parse_credential(cred: &str) -> Result<(String, String, String, String)> {
    let parts: Vec<&str> = cred.split('/').collect();
    if parts.len() != 5 || parts[4] != "aws4_request" {
        return Err(MelodiError::AuthorizationHeaderMalformed(format!(
            "Invalid credential scope: {cred}"
        )));
    }
    Ok((
        parts[0].to_string(),
        parts[1].to_string(),
        parts[2].to_string(),
        parts[3].to_string(),
    ))
}

fn parse_amz_date(amz_date: &str) -> Result<DateTime<Utc>> {
    let naive = NaiveDateTime::parse_from_str(amz_date, "%Y%m%dT%H%M%SZ").map_err(|_| {
        MelodiError::AuthorizationHeaderMalformed(format!("Invalid X-Amz-Date: {amz_date}"))
    })?;
    Ok(naive.and_utc())
}

fn validate_timestamp_skew(amz_date: &str, max_skew_secs: i64) -> Result<()> {
    let req_time = parse_amz_date(amz_date)?;
    let diff = (Utc::now() - req_time).num_seconds().abs();
    if diff > max_skew_secs {
        return Err(MelodiError::RequestTimeTooSkewed);
    }
    Ok(())
}

pub fn parse_query_params(query: &str) -> Vec<(String, String)> {
    if query.is_empty() {
        return Vec::new();
    }
    query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let dk = percent_encoding::percent_decode_str(&k.replace('+', "%20"))
                .decode_utf8_lossy()
                .to_string();
            let dv = percent_encoding::percent_decode_str(&v.replace('+', "%20"))
                .decode_utf8_lossy()
                .to_string();
            (dk, dv)
        })
        .collect()
}

pub fn uri_encode_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub fn uri_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn collapse_whitespace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_space = false;
    for ch in s.trim().chars() {
        if ch.is_ascii_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out
}

/// Decodes AWS `aws-chunked` streaming payload (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`).
/// Format: `<hex-len>;chunk-signature=<sig>\r\n<payload>\r\n...0;chunk-signature=<sig>\r\n\r\n`
pub fn decode_aws_chunked(input: &[u8]) -> Result<Bytes> {
    let mut pos = 0usize;
    let mut out = Vec::with_capacity(input.len());

    while pos < input.len() {
        let Some(crlf_rel) = input[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Err(MelodiError::InvalidArgument(
                "Malformed aws-chunked header".into(),
            ));
        };
        let header_line = std::str::from_utf8(&input[pos..pos + crlf_rel])
            .map_err(|_| MelodiError::InvalidArgument("Non-UTF8 aws-chunked header".into()))?;
        let size_hex = header_line.split(';').next().unwrap_or("").trim();
        let chunk_size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| MelodiError::InvalidArgument(format!("Invalid chunk size: {size_hex}")))?;

        pos += crlf_rel + 2;
        if chunk_size == 0 {
            break;
        }
        if pos + chunk_size > input.len() {
            return Err(MelodiError::InvalidArgument(
                "Truncated aws-chunked payload".into(),
            ));
        }
        out.extend_from_slice(&input[pos..pos + chunk_size]);
        pos += chunk_size;

        if input[pos..].starts_with(b"\r\n") {
            pos += 2;
        }
    }

    Ok(Bytes::from(out))
}
