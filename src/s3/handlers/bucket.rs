use crate::error::{MelodiError, Result};
use crate::iam::parse_and_validate_policy;
use crate::s3::{AppState, xml};
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;
use http_body_util::BodyExt;

pub async fn create_bucket(state: &AppState, bucket: &str) -> Result<Response> {
    state.storage.create_bucket(bucket).await?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::LOCATION, format!("/{bucket}"))
        .body(Body::empty())
        .unwrap())
}

pub async fn delete_bucket(state: &AppState, bucket: &str) -> Result<Response> {
    state.storage.delete_bucket(bucket).await?;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap())
}

pub async fn head_bucket(state: &AppState, bucket: &str) -> Result<Response> {
    state.storage.head_bucket(bucket).await?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("x-amz-bucket-region", &state.config.region)
        .body(Body::empty())
        .unwrap())
}

pub async fn get_bucket_location(state: &AppState, bucket: &str) -> Result<Response> {
    state.storage.head_bucket(bucket).await?;
    let body = xml::bucket_location_xml(&state.config.region);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}

pub async fn get_bucket_versioning(state: &AppState, bucket: &str) -> Result<Response> {
    let cfg = state.storage.head_bucket(bucket).await?;
    let body = xml::bucket_versioning_xml(cfg.versioning);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}

pub async fn put_bucket_versioning(
    state: &AppState,
    bucket: &str,
    body: Body,
) -> Result<Response> {
    let bytes = body
        .collect()
        .await
        .map_err(|e| MelodiError::Internal(e.to_string()))?
        .to_bytes();
    let status = xml::parse_versioning_xml(&bytes)?;
    state.storage.set_bucket_versioning(bucket, status).await?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .body(Body::empty())
        .unwrap())
}

pub async fn get_bucket_policy(state: &AppState, bucket: &str) -> Result<Response> {
    let cfg = state.storage.head_bucket(bucket).await?;
    let policy = cfg
        .policy
        .ok_or_else(|| MelodiError::NoSuchBucketPolicy(bucket.to_string()))?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(policy))
        .unwrap())
}

pub async fn put_bucket_policy(state: &AppState, bucket: &str, body: Body) -> Result<Response> {
    let bytes = body
        .collect()
        .await
        .map_err(|e| MelodiError::Internal(e.to_string()))?
        .to_bytes();
    let raw = std::str::from_utf8(&bytes)
        .map_err(|_| MelodiError::MalformedPolicy("Policy must be valid UTF-8".into()))?;
    parse_and_validate_policy(raw)?;
    state
        .storage
        .set_bucket_policy(bucket, Some(raw.to_string()))
        .await?;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap())
}

pub async fn delete_bucket_policy(state: &AppState, bucket: &str) -> Result<Response> {
    state.storage.set_bucket_policy(bucket, None).await?;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap())
}
