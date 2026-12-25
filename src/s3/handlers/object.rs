use crate::auth::decode_aws_chunked;
use crate::error::{MelodiError, Result, xml_escape};
use crate::s3::{AppState, xml};
use crate::storage::reqwest_to_axum_body;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use http_body_util::BodyExt;
use std::collections::BTreeMap;

pub fn extract_user_metadata(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut meta = BTreeMap::new();
    for (name, val) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if let Some(k) = lower.strip_prefix("x-amz-meta-")
            && let Ok(v) = val.to_str()
        {
            meta.insert(k.to_string(), v.to_string());
        }
    }
    meta
}

pub fn infer_content_type(headers: &HeaderMap, key: &str) -> String {
    if let Some(ct) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
    {
        return ct.to_string();
    }
    mime_guess::from_path(key)
        .first_or_octet_stream()
        .to_string()
}

pub async fn put_object(
    state: &AppState,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    is_aws_chunked: bool,
    body: Body,
) -> Result<Response> {
    let content_type = infer_content_type(headers, key);
    let user_meta = extract_user_metadata(headers);
    let expected_size = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    let entry = if is_aws_chunked {
        let raw = body
            .collect()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))?
            .to_bytes();
        let decoded = decode_aws_chunked(&raw)?;
        state
            .storage
            .put_object_bytes(bucket, key, content_type, user_meta, decoded)
            .await?
    } else {
        let stream = body.into_data_stream();
        state
            .storage
            .put_object_stream(bucket, key, content_type, user_meta, expected_size, stream)
            .await?
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::ETAG, format!("\"{}\"", entry.etag));
    if entry.version_id != "null" {
        builder = builder.header("x-amz-version-id", &entry.version_id);
    }
    Ok(builder.body(Body::empty()).unwrap())
}

pub async fn head_object(
    state: &AppState,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    headers: &HeaderMap,
) -> Result<Response> {
    let agent_headers = state
        .storage
        .head_object_headers(bucket, key, version_id)
        .await?;

    let etag_clean = agent_headers
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim_matches('"');
    check_conditionals(headers, etag_clean)?;

    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::ACCEPT_RANGES, "bytes")
        .body(Body::empty())
        .unwrap();
    copy_agent_headers(&agent_headers, resp.headers_mut());
    Ok(resp)
}

pub async fn get_object(
    state: &AppState,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    headers: &HeaderMap,
) -> Result<Response> {
    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let agent_resp = state
        .storage
        .get_object_proxied(bucket, key, version_id, range_hdr)
        .await?;

    let etag_clean = agent_resp
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim_matches('"')
        .to_string();
    check_conditionals(headers, &etag_clean)?;

    let status = agent_resp.status();
    let mut agent_headers = HeaderMap::new();
    for (k, v) in agent_resp.headers() {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_str().as_bytes()),
            HeaderValue::from_bytes(v.as_bytes()),
        ) {
            agent_headers.insert(hn, hv);
        }
    }

    let mut resp = Response::builder()
        .status(status)
        .header(header::ACCEPT_RANGES, "bytes")
        .body(reqwest_to_axum_body(agent_resp))
        .unwrap();
    copy_agent_headers(&agent_headers, resp.headers_mut());
    Ok(resp)
}

pub async fn delete_object(
    state: &AppState,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> Result<Response> {
    let res = state.storage.delete_object(bucket, key, version_id).await?;
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    if let Some(ref vid) = res.version_id {
        builder = builder.header("x-amz-version-id", vid);
    }
    if res.delete_marker {
        builder = builder.header("x-amz-delete-marker", "true");
    }
    Ok(builder.body(Body::empty()).unwrap())
}

pub async fn delete_objects_batch(
    state: &AppState,
    bucket: &str,
    body: Body,
) -> Result<Response> {
    let bytes = body
        .collect()
        .await
        .map_err(|e| MelodiError::Internal(e.to_string()))?
        .to_bytes();
    let req = xml::parse_delete_objects_xml(&bytes)?;

    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );

    for item in req.objects {
        match state
            .storage
            .delete_object(bucket, &item.key, item.version_id.as_deref())
            .await
        {
            Ok(res) => {
                if !req.quiet {
                    out.push_str("<Deleted>");
                    out.push_str(&format!("<Key>{}</Key>", xml_escape(&item.key)));
                    if let Some(vid) = item.version_id {
                        out.push_str(&format!("<VersionId>{}</VersionId>", xml_escape(&vid)));
                    }
                    if res.delete_marker {
                        out.push_str("<DeleteMarker>true</DeleteMarker>");
                        if let Some(dm_vid) = res.version_id {
                            out.push_str(&format!(
                                "<DeleteMarkerVersionId>{}</DeleteMarkerVersionId>",
                                xml_escape(&dm_vid)
                            ));
                        }
                    }
                    out.push_str("</Deleted>");
                }
            }
            Err(e) => {
                out.push_str(&format!(
                    "<Error><Key>{}</Key><Code>{}</Code><Message>{}</Message></Error>",
                    xml_escape(&item.key),
                    e.s3_code(),
                    xml_escape(&e.to_string())
                ));
            }
        }
    }
    out.push_str("</DeleteResult>");

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(out))
        .unwrap())
}

pub async fn copy_object(
    state: &AppState,
    dst_bucket: &str,
    dst_key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let raw_src = headers
        .get("x-amz-copy-source")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| MelodiError::InvalidArgument("Missing x-amz-copy-source".into()))?;

    let (path_part, src_version_id) = match raw_src.split_once("?versionId=") {
        Some((p, v)) => (p, Some(v.to_string())),
        None => (raw_src, None),
    };
    let decoded = percent_encoding::percent_decode_str(path_part)
        .decode_utf8_lossy()
        .to_string();
    let trimmed = decoded.trim_start_matches('/');
    let (src_bucket, src_key) = trimmed
        .split_once('/')
        .ok_or_else(|| MelodiError::InvalidArgument(format!("Invalid copy source: {raw_src}")))?;

    let entry = state
        .storage
        .copy_object(
            src_bucket,
            src_key,
            src_version_id.as_deref(),
            dst_bucket,
            dst_key,
        )
        .await?;

    let xml_body = xml::copy_object_result_xml(&entry);
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml");
    if entry.version_id != "null" {
        builder = builder.header("x-amz-version-id", &entry.version_id);
    }
    Ok(builder.body(Body::from(xml_body)).unwrap())
}

fn copy_agent_headers(src: &HeaderMap, dst: &mut HeaderMap) {
    let forward = [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ETAG,
        header::LAST_MODIFIED,
    ];
    for h in &forward {
        if let Some(v) = src.get(h) {
            dst.insert(h.clone(), v.clone());
        }
    }
    if let Some(vid) = src.get("x-melodi-version-id")
        && vid.to_str().is_ok_and(|s| s != "null")
    {
        dst.insert("x-amz-version-id", vid.clone());
    }
    for (k, v) in src {
        if k.as_str().starts_with("x-amz-meta-") {
            dst.insert(k.clone(), v.clone());
        }
    }
}

fn check_conditionals(headers: &HeaderMap, etag: &str) -> Result<()> {
    if let Some(if_match) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        let clean = if_match.trim().trim_matches('"');
        if clean != "*" && clean != etag {
            return Err(MelodiError::PreconditionFailed);
        }
    }
    if let Some(if_none_match) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        let clean = if_none_match.trim().trim_matches('"');
        if clean == "*" || clean == etag {
            return Err(MelodiError::NotModified);
        }
    }
    Ok(())
}
