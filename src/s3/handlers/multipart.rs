use crate::auth::decode_aws_chunked;
use crate::error::{MelodiError, Result};
use crate::s3::handlers::object::{extract_user_metadata, infer_content_type};
use crate::s3::{AppState, xml};
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use http_body_util::BodyExt;
use std::collections::HashMap;

pub async fn create_multipart_upload(
    state: &AppState,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let content_type = infer_content_type(headers, key);
    let user_meta = extract_user_metadata(headers);
    let meta = state
        .storage
        .create_multipart_upload(bucket, key, content_type, user_meta)
        .await?;

    let body = xml::initiate_multipart_xml(bucket, key, &meta.upload_id);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}

pub async fn upload_part(
    state: &AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    is_aws_chunked: bool,
    body: Body,
) -> Result<Response> {
    let part = if is_aws_chunked {
        let raw = body
            .collect()
            .await
            .map_err(|e| MelodiError::Internal(e.to_string()))?
            .to_bytes();
        let decoded = decode_aws_chunked(&raw)?;
        let stream = futures::stream::once(async move { Ok::<_, std::io::Error>(decoded) });
        state
            .storage
            .upload_part_stream(bucket, key, upload_id, part_number, stream)
            .await?
    } else {
        let stream = body.into_data_stream();
        state
            .storage
            .upload_part_stream(bucket, key, upload_id, part_number, stream)
            .await?
    };

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::ETAG, format!("\"{}\"", part.etag))
        .body(Body::empty())
        .unwrap())
}

pub async fn complete_multipart_upload(
    state: &AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let bytes = body
        .collect()
        .await
        .map_err(|e| MelodiError::Internal(e.to_string()))?
        .to_bytes();
    let requested_parts = xml::parse_complete_multipart_xml(&bytes)?;

    let entry = state
        .storage
        .complete_multipart_upload(bucket, key, upload_id, &requested_parts)
        .await?;

    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let location = format!("http://{host}/{bucket}/{key}");
    let xml_body = xml::complete_multipart_xml(&location, bucket, key, &entry.etag);

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml");
    if entry.version_id != "null" {
        builder = builder.header("x-amz-version-id", &entry.version_id);
    }
    Ok(builder.body(Body::from(xml_body)).unwrap())
}

pub async fn abort_multipart_upload(
    state: &AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<Response> {
    state
        .storage
        .abort_multipart_upload(bucket, key, upload_id)
        .await?;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap())
}

pub async fn list_parts(
    state: &AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<Response> {
    let meta = state.storage.list_parts(bucket, key, upload_id).await?;
    let body = xml::list_parts_xml(&meta);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}

pub async fn list_multipart_uploads(
    state: &AppState,
    bucket: &str,
    query: &HashMap<String, String>,
) -> Result<Response> {
    let prefix = query.get("prefix").map(|s| s.as_str()).unwrap_or("");
    let uploads = state
        .storage
        .list_multipart_uploads(bucket, prefix)
        .await?;
    let body = xml::list_multipart_uploads_xml(bucket, &uploads);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}
