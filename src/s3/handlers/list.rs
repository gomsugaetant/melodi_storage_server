use crate::error::Result;
use crate::s3::{AppState, xml};
use crate::storage::ListObjectsParams;
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;
use std::collections::HashMap;

pub async fn list_objects(
    state: &AppState,
    bucket: &str,
    query: &HashMap<String, String>,
) -> Result<Response> {
    let is_v2 = query.get("list-type").is_some_and(|v| v == "2");
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let delimiter = query
        .get("delimiter")
        .cloned()
        .filter(|d| !d.is_empty());
    let max_keys: usize = query
        .get("max-keys")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000)
        .min(1000);

    let start_after = if is_v2 {
        query
            .get("continuation-token")
            .cloned()
            .or_else(|| query.get("start-after").cloned())
    } else {
        query.get("marker").cloned()
    };

    let res = state
        .storage
        .list_objects(
            bucket,
            ListObjectsParams {
                prefix: prefix.clone(),
                delimiter: delimiter.clone(),
                start_after: start_after.clone(),
                max_keys,
            },
        )
        .await?;

    let body = if is_v2 {
        xml::list_objects_v2_xml(
            bucket,
            &prefix,
            delimiter.as_deref(),
            max_keys,
            query.get("continuation-token").map(|s| s.as_str()),
            &res,
        )
    } else {
        xml::list_objects_v1_xml(
            bucket,
            &prefix,
            delimiter.as_deref(),
            query.get("marker").map(|s| s.as_str()),
            max_keys,
            &res,
        )
    };

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}

pub async fn list_object_versions(
    state: &AppState,
    bucket: &str,
    query: &HashMap<String, String>,
) -> Result<Response> {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let delimiter = query
        .get("delimiter")
        .cloned()
        .filter(|d| !d.is_empty());
    let max_keys: usize = query
        .get("max-keys")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000)
        .min(1000);

    let res = state
        .storage
        .list_object_versions(bucket, &prefix, delimiter.as_deref(), max_keys)
        .await?;

    let body = xml::list_versions_xml(bucket, &prefix, delimiter.as_deref(), max_keys, &res);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}
