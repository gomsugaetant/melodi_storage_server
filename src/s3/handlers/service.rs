use crate::error::Result;
use crate::iam::Principal;
use crate::s3::{AppState, xml};
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;

pub async fn list_buckets(state: &AppState, principal: &Principal) -> Result<Response> {
    let buckets = state.storage.list_buckets().await?;
    let body = xml::list_buckets_xml(&principal.display_name(), &buckets);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap())
}
