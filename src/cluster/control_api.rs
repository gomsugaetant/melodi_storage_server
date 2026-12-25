use crate::cluster::types::{
    CLUSTER_TOKEN_HEADER, EnrollRequest, EnrollResponse, HeartbeatPayload, HeartbeatResponse,
    INFRA_KEY_HEADER, NODE_ID_HEADER, NODE_TOKEN_HEADER, NodeStatus,
};
use crate::s3::AppState;
use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use axum::routing::{get, post};
use subtle::ConstantTimeEq;

pub fn build_control_router(state: AppState) -> Router {
    Router::new()
        .route("/control/v1/enroll", post(handle_enroll))
        .route("/control/v1/heartbeat", post(handle_heartbeat))
        .route("/control/v1/ota/{version}/binary", get(handle_ota_download))
        .with_state(state)
}

async fn authenticate_agent(
    state: &AppState,
    headers: &HeaderMap,
    fallback_node_id: Option<&str>,
) -> Result<bool /* approved */, StatusCode> {
    // 1. Prefer per-node secret issued during enrollment
    if let Some(node_tok) = headers.get(NODE_TOKEN_HEADER).and_then(|v| v.to_str().ok()) {
        let node_id = headers
            .get(NODE_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .or(fallback_node_id)
            .unwrap_or("");
        if !node_id.is_empty() {
            return state
                .enrollment
                .verify_node_token(node_id, node_tok)
                .await
                .map_err(|_| StatusCode::FORBIDDEN);
        }
    }

    // 2. Fallback to legacy shared cluster token (used by embedded local agent)
    let provided = headers
        .get(CLUSTER_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if bool::from(
        provided
            .as_bytes()
            .ct_eq(state.config.cluster_token.as_bytes()),
    ) {
        Ok(true)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn handle_enroll(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<EnrollRequest>,
) -> Result<Json<EnrollResponse>, (StatusCode, String)> {
    let api_key = headers
        .get(INFRA_KEY_HEADER)
        .and_then(|v| v.to_str().ok())
        .ok_or((StatusCode::UNAUTHORIZED, "Missing X-Melodi-Infra-Key".into()))?;

    let cred = state
        .enrollment
        .enroll_node(api_key, &req.node_id)
        .await
        .map_err(|e| (e.status_code(), e.to_string()))?;

    let initial_status = if cred.approved {
        NodeStatus::Online
    } else {
        NodeStatus::Pending
    };

    state
        .registry
        .record_heartbeat_with_status(
            HeartbeatPayload {
                node_id: req.node_id.clone(),
                endpoint: req.endpoint,
                version: req.version,
                disk_total_bytes: req.disk_total_bytes,
                disk_free_bytes: req.disk_free_bytes,
                disk_used_bytes: req.disk_used_bytes,
                melodi_used_bytes: req.melodi_used_bytes,
                object_count: req.object_count,
            },
            initial_status,
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let buckets = state
        .meta_storage
        .list_buckets()
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|b| b.name)
        .collect();

    Ok(Json(EnrollResponse {
        ok: true,
        node_id: cred.node_id,
        node_secret: cred.node_secret,
        approved: cred.approved,
        ota_public_key_hex: state.ota.public_key_hex().to_string(),
        buckets,
    }))
}

async fn handle_heartbeat(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<HeartbeatPayload>,
) -> Result<Json<HeartbeatResponse>, StatusCode> {
    let approved = authenticate_agent(&state, &headers, Some(&payload.node_id)).await?;

    let status = if approved {
        NodeStatus::Online
    } else {
        NodeStatus::Pending
    };

    state
        .registry
        .record_heartbeat_with_status(payload, status)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let buckets = state
        .meta_storage
        .list_buckets()
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|b| b.name)
        .collect();

    Ok(Json(HeartbeatResponse {
        ok: true,
        approved,
        ota_public_key_hex: state.ota.public_key_hex().to_string(),
        buckets,
    }))
}

async fn handle_ota_download(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(version): Path<String>,
) -> Result<Response, StatusCode> {
    let _ = authenticate_agent(&state, &headers, None).await?;
    let bytes = state
        .ota
        .read_binary(&version)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .body(Body::from(bytes))
        .unwrap())
}
