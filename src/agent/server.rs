use crate::agent::disk::query_disk_space;
use crate::cluster::types::{
    CLUSTER_TOKEN_HEADER, EnrollRequest, EnrollResponse, HeartbeatPayload, HeartbeatResponse,
    INFRA_KEY_HEADER, NODE_ID_HEADER, NODE_TOKEN_HEADER, OtaApplyRequest, ReplicateFromRequest,
};
use crate::cluster::verify_ota_signature;
use crate::error::MelodiError;
use crate::s3::handlers::object::{extract_user_metadata, infer_content_type};
use crate::s3::xml;
use crate::storage::{FsStorage, VersioningStatus};
use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::{get, post, put};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_util::io::ReaderStream;

#[derive(Debug, Clone)]
pub struct AgentConfig {
    /// Optional explicit Node ID. If empty, auto-generated and persisted in `<data_dir>/.melodi-node.json`.
    pub node_id: String,
    pub central_url: String,
    /// Infrastructure API Key used for automatic enrollment (`mld_infra_...`)
    pub api_key: Option<String>,
    /// Legacy shared cluster token (used when `api_key` is not set, e.g. embedded local agent)
    pub cluster_token: String,
    pub bind_addr: SocketAddr,
    pub advertise_url: Option<String>,
    pub data_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedNodeIdentity {
    node_id: String,
    node_secret: Option<String>,
}

#[derive(Clone)]
pub struct AgentState {
    pub config: Arc<AgentConfig>,
    pub node_id: Arc<String>,
    pub node_secret: Arc<RwLock<Option<String>>>,
    pub storage: Arc<FsStorage>,
    pub http: reqwest::Client,
    pub effective_endpoint: Arc<String>,
    pub ota_public_key: Arc<RwLock<Option<String>>>,
}

async fn check_auth(state: &AgentState, headers: &HeaderMap) -> Result<(), (StatusCode, String)> {
    // 1. Check per-node secret if this agent was enrolled
    if let Some(ref secret) = *state.node_secret.read().await
        && let Some(provided) = headers.get(NODE_TOKEN_HEADER).and_then(|v| v.to_str().ok())
        && bool::from(provided.as_bytes().ct_eq(secret.as_bytes()))
    {
        return Ok(());
    }

    // 2. Fallback to cluster token (if configured)
    if !state.config.cluster_token.is_empty()
        && let Some(provided) = headers.get(CLUSTER_TOKEN_HEADER).and_then(|v| v.to_str().ok())
        && bool::from(
            provided
                .as_bytes()
                .ct_eq(state.config.cluster_token.as_bytes()),
        )
    {
        return Ok(());
    }

    Err((StatusCode::UNAUTHORIZED, "Invalid node or cluster token".into()))
}

fn map_err(e: MelodiError) -> (StatusCode, String) {
    (e.status_code(), e.to_string())
}

pub fn build_agent_router(state: AgentState) -> Router {
    Router::new()
        .route("/internal/health", get(health))
        .route(
            "/internal/buckets/{bucket}",
            put(create_bucket).delete(delete_bucket),
        )
        .route(
            "/internal/buckets/{bucket}/versioning",
            put(set_versioning),
        )
        .route(
            "/internal/buckets/{bucket}/objects/{*key}",
            put(put_object)
                .get(get_object)
                .head(head_object)
                .delete(delete_object),
        )
        .route("/internal/buckets/{bucket}/meta/{*key}", get(get_object_meta))
        .route("/internal/buckets/{bucket}/versions", get(list_versions))
        .route("/internal/replicate-from", post(replicate_from))
        .route(
            "/internal/multipart/{bucket}/{*key}",
            post(create_multipart)
                .put(upload_part)
                .delete(abort_multipart),
        )
        .route(
            "/internal/multipart-complete/{bucket}/{*key}",
            post(complete_multipart),
        )
        .route(
            "/internal/multipart-parts/{bucket}/{*key}",
            get(list_parts),
        )
        .route(
            "/internal/multipart-uploads/{bucket}",
            get(list_multipart_uploads),
        )
        .route("/internal/ota/apply", post(apply_ota))
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

/// Starts an agent HTTP server, handles automatic identity & enrollment (if `api_key` is set),
/// and spawns the heartbeat loop. Returns `(bound_addr, effective_node_id)`.
pub async fn start_agent_background(
    config: AgentConfig,
) -> crate::error::Result<(SocketAddr, String)> {
    let storage = Arc::new(FsStorage::new(config.data_dir.clone()).await?);
    let listener = TcpListener::bind(config.bind_addr).await?;
    let bound_addr = listener.local_addr()?;

    // Load or generate persistent Node Identity (`<data_dir>/.melodi-node.json`)
    let id_file = config.data_dir.join(".melodi-node.json");
    let mut persisted = if id_file.exists() {
        tokio::fs::read(&id_file)
            .await
            .ok()
            .and_then(|b| serde_json::from_slice::<PersistedNodeIdentity>(&b).ok())
    } else {
        None
    };

    let effective_node_id = if !config.node_id.trim().is_empty() {
        config.node_id.trim().to_string()
    } else if let Some(ref p) = persisted {
        p.node_id.clone()
    } else {
        generate_auto_node_id()
    };

    let initial_secret = persisted.as_ref().and_then(|p| p.node_secret.clone());
    if persisted.is_none() {
        let p = PersistedNodeIdentity {
            node_id: effective_node_id.clone(),
            node_secret: None,
        };
        if let Ok(bytes) = serde_json::to_vec_pretty(&p) {
            let _ = tokio::fs::write(&id_file, bytes).await;
        }
        persisted = Some(p);
    }
    let _ = persisted;

    let endpoint = config.advertise_url.clone().unwrap_or_else(|| {
        let host = if config.bind_addr.ip().is_loopback() {
            "127.0.0.1".to_string()
        } else {
            detect_local_ip().unwrap_or_else(|| "127.0.0.1".to_string())
        };
        format!("http://{host}:{}", bound_addr.port())
    });

    let state = AgentState {
        config: Arc::new(config),
        node_id: Arc::new(effective_node_id.clone()),
        node_secret: Arc::new(RwLock::new(initial_secret)),
        storage,
        http: reqwest::Client::new(),
        effective_endpoint: Arc::new(endpoint),
        ota_public_key: Arc::new(RwLock::new(None)),
    };

    let router = build_agent_router(state.clone());
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router).await {
            tracing::error!("Melodi agent server error: {e}");
        }
    });

    // If an Infrastructure API Key is provided and we don't have a per-node secret yet, enroll!
    if let Some(ref api_key) = state.config.api_key
        && state.node_secret.read().await.is_none()
    {
        enroll_with_central(&state, api_key, &id_file)
            .await
            .map_err(|_| MelodiError::AccessDenied)?;
    } else {
        // Already enrolled or using legacy cluster token -> send initial heartbeat
        let _ = send_heartbeat(&state).await;
    }

    // Periodic heartbeat loop
    let hb_state = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            if let Err(e) = send_heartbeat(&hb_state).await {
                tracing::warn!(
                    "Agent '{}' heartbeat to {} failed: {e}",
                    hb_state.node_id,
                    hb_state.config.central_url
                );
            }
        }
    });

    Ok((bound_addr, effective_node_id))
}

async fn enroll_with_central(
    state: &AgentState,
    api_key: &str,
    id_file: &std::path::Path,
) -> Result<(), String> {
    let disk = query_disk_space(state.storage.root_dir());
    let stats = state
        .storage
        .get_stats()
        .await
        .map_err(|e| e.to_string())?;

    let req_body = EnrollRequest {
        node_id: (*state.node_id).clone(),
        endpoint: (*state.effective_endpoint).clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        disk_total_bytes: disk.total_bytes,
        disk_free_bytes: disk.free_bytes,
        disk_used_bytes: disk.used_bytes,
        melodi_used_bytes: stats.total_size_bytes,
        object_count: stats.total_objects,
    };

    let url = format!(
        "{}/control/v1/enroll",
        state.config.central_url.trim_end_matches('/')
    );
    let resp = state
        .http
        .post(&url)
        .header(INFRA_KEY_HEADER, api_key)
        .json(&req_body)
        .send()
        .await
        .map_err(|e| format!("Enroll request failed: {e}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let txt = resp.text().await.unwrap_or_default();
        return Err(format!("Enrollment rejected (HTTP {status}): {txt}"));
    }

    let enrolled: EnrollResponse = resp
        .json()
        .await
        .map_err(|e| format!("Invalid enroll response: {e}"))?;

    *state.node_secret.write().await = Some(enrolled.node_secret.clone());
    *state.ota_public_key.write().await = Some(enrolled.ota_public_key_hex);

    // Persist per-node secret so future restarts don't need the enrollment API key again
    let persisted = PersistedNodeIdentity {
        node_id: enrolled.node_id,
        node_secret: Some(enrolled.node_secret),
    };
    if let Ok(bytes) = serde_json::to_vec_pretty(&persisted) {
        let _ = tokio::fs::write(id_file, bytes).await;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(id_file, std::fs::Permissions::from_mode(0o600));
        }
    }

    for b in enrolled.buckets {
        let _ = state.storage.create_bucket(&b).await;
    }

    tracing::info!(
        "Agent '{}' enrolled automatically (approved={})",
        state.node_id,
        enrolled.approved
    );
    Ok(())
}

fn generate_auto_node_id() -> String {
    let raw_host = std::fs::read_to_string("/etc/hostname")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "node".to_string());
    let clean_host: String = raw_host
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(24)
        .collect();
    let prefix = if clean_host.is_empty() {
        "node".to_string()
    } else {
        clean_host.to_ascii_lowercase()
    };
    let short_id = &uuid::Uuid::new_v4().to_string()[..8];
    format!("{prefix}-{short_id}")
}

fn detect_local_ip() -> Option<String> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    let addr = sock.local_addr().ok()?;
    Some(addr.ip().to_string())
}

pub async fn send_heartbeat(state: &AgentState) -> Result<(), String> {
    let disk = query_disk_space(state.storage.root_dir());
    let stats = state
        .storage
        .get_stats()
        .await
        .map_err(|e| e.to_string())?;

    let payload = HeartbeatPayload {
        node_id: (*state.node_id).clone(),
        endpoint: (*state.effective_endpoint).clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        disk_total_bytes: disk.total_bytes,
        disk_free_bytes: disk.free_bytes,
        disk_used_bytes: disk.used_bytes,
        melodi_used_bytes: stats.total_size_bytes,
        object_count: stats.total_objects,
    };

    let url = format!(
        "{}/control/v1/heartbeat",
        state.config.central_url.trim_end_matches('/')
    );
    let mut req = state.http.post(&url).json(&payload);
    if let Some(ref secret) = *state.node_secret.read().await {
        req = req
            .header(NODE_ID_HEADER, state.node_id.as_str())
            .header(NODE_TOKEN_HEADER, secret);
    } else {
        req = req.header(CLUSTER_TOKEN_HEADER, &state.config.cluster_token);
    }

    let resp = req.send().await.map_err(|e| e.to_string())?;

    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }

    if let Ok(hb_resp) = resp.json::<HeartbeatResponse>().await {
        *state.ota_public_key.write().await = Some(hb_resp.ota_public_key_hex);
        for b in hb_resp.buckets {
            let _ = state.storage.create_bucket(&b).await;
        }
    }
    Ok(())
}

// =============================================================================
// Internal Handlers
// =============================================================================

async fn health(State(state): State<AgentState>) -> Json<serde_json::Value> {
    let disk = query_disk_space(state.storage.root_dir());
    Json(json!({
        "status": "ok",
        "node_id": *state.node_id,
        "version": env!("CARGO_PKG_VERSION"),
        "disk_total_bytes": disk.total_bytes,
        "disk_free_bytes": disk.free_bytes,
    }))
}

async fn create_bucket(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path(bucket): Path<String>,
) -> Result<StatusCode, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    match state.storage.create_bucket(&bucket).await {
        Ok(_) | Err(MelodiError::BucketAlreadyOwnedByYou(_)) => Ok(StatusCode::OK),
        Err(e) => Err(map_err(e)),
    }
}

async fn delete_bucket(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path(bucket): Path<String>,
) -> Result<StatusCode, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    match state.storage.delete_bucket(&bucket).await {
        Ok(_) | Err(MelodiError::NoSuchBucket(_)) => Ok(StatusCode::NO_CONTENT),
        Err(e) => Err(map_err(e)),
    }
}

#[derive(Deserialize)]
struct SetVerReq {
    status: VersioningStatus,
}

async fn set_versioning(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path(bucket): Path<String>,
    Json(req): Json<SetVerReq>,
) -> Result<StatusCode, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let _ = state.storage.create_bucket(&bucket).await;
    state
        .storage
        .set_bucket_versioning(&bucket, req.status)
        .await
        .map_err(map_err)?;
    Ok(StatusCode::OK)
}

async fn put_object(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    body: Body,
) -> Result<Json<crate::storage::VersionEntry>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let _ = state.storage.create_bucket(&bucket).await;
    let content_type = infer_content_type(&headers, &key);
    let user_meta = extract_user_metadata(&headers);
    let stream = body.into_data_stream();
    futures::pin_mut!(stream);
    let entry = state
        .storage
        .put_object_stream(&bucket, &key, content_type, user_meta, stream)
        .await
        .map_err(map_err)?;
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct VersionQuery {
    #[serde(rename = "versionId")]
    version_id: Option<String>,
}

async fn head_object(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<VersionQuery>,
) -> Result<Response, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let entry = state
        .storage
        .head_object(&bucket, &key, q.version_id.as_deref())
        .await
        .map_err(map_err)?;
    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, &entry.content_type)
        .header(header::CONTENT_LENGTH, entry.size.to_string())
        .header(header::ETAG, format!("\"{}\"", entry.etag))
        .header(header::LAST_MODIFIED, xml::http_date(&entry.last_modified))
        .header("x-melodi-version-id", &entry.version_id)
        .body(Body::empty())
        .unwrap();
    for (k, v) in &entry.user_metadata {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes()),
            HeaderValue::from_str(v),
        ) {
            resp.headers_mut().insert(hn, hv);
        }
    }
    Ok(resp)
}

async fn get_object(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<VersionQuery>,
) -> Result<Response, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let (entry, mut file) = state
        .storage
        .get_object_file(&bucket, &key, q.version_id.as_deref())
        .await
        .map_err(map_err)?;

    // Support Range forwarding
    if let Some(range_hdr) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(spec) = range_hdr.trim().strip_prefix("bytes=")
        && let Some((start_s, end_s)) = spec.split(',').next().and_then(|s| s.trim().split_once('-'))
        && entry.size > 0
    {
        let range = if start_s.is_empty() {
            end_s
                .parse::<u64>()
                .ok()
                .filter(|&n| n > 0)
                .map(|s| (entry.size.saturating_sub(s), entry.size - 1))
        } else {
            start_s.parse::<u64>().ok().and_then(|start| {
                if start >= entry.size {
                    return None;
                }
                let end = if end_s.is_empty() {
                    entry.size - 1
                } else {
                    end_s.parse::<u64>().ok()?.min(entry.size - 1)
                };
                (end >= start).then_some((start, end))
            })
        };

        if let Some((start, end)) = range {
            let len = end - start + 1;
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(|e| map_err(MelodiError::Io(e)))?;
            let stream = ReaderStream::new(file.take(len));
            let mut resp = Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_TYPE, &entry.content_type)
                .header(header::CONTENT_LENGTH, len.to_string())
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{end}/{}", entry.size),
                )
                .header(header::ETAG, format!("\"{}\"", entry.etag))
                .header(header::LAST_MODIFIED, xml::http_date(&entry.last_modified))
                .header(header::ACCEPT_RANGES, "bytes")
                .header("x-melodi-version-id", &entry.version_id)
                .body(Body::from_stream(stream))
                .unwrap();
            for (k, v) in &entry.user_metadata {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    resp.headers_mut().insert(hn, hv);
                }
            }
            return Ok(resp);
        } else {
            return Err((StatusCode::RANGE_NOT_SATISFIABLE, "Invalid Range".into()));
        }
    }

    let stream = ReaderStream::new(file);
    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, &entry.content_type)
        .header(header::CONTENT_LENGTH, entry.size.to_string())
        .header(header::ETAG, format!("\"{}\"", entry.etag))
        .header(header::LAST_MODIFIED, xml::http_date(&entry.last_modified))
        .header(header::ACCEPT_RANGES, "bytes")
        .header("x-melodi-version-id", &entry.version_id)
        .body(Body::from_stream(stream))
        .unwrap();
    for (k, v) in &entry.user_metadata {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes()),
            HeaderValue::from_str(v),
        ) {
            resp.headers_mut().insert(hn, hv);
        }
    }
    Ok(resp)
}

async fn delete_object(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<VersionQuery>,
) -> Result<Json<crate::storage::DeleteResult>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let res = state
        .storage
        .delete_object(&bucket, &key, q.version_id.as_deref())
        .await
        .map_err(map_err)?;
    Ok(Json(res))
}

async fn get_object_meta(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
) -> Result<Json<crate::storage::ObjectMeta>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let meta = state
        .storage
        .get_object_meta(&bucket, &key)
        .await
        .map_err(map_err)?;
    Ok(Json(meta))
}

#[derive(Deserialize)]
struct ListVerQuery {
    #[serde(default)]
    prefix: String,
    delimiter: Option<String>,
    #[serde(default = "default_max")]
    max_keys: usize,
}
fn default_max() -> usize {
    1000
}

async fn list_versions(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path(bucket): Path<String>,
    Query(q): Query<ListVerQuery>,
) -> Result<Json<crate::storage::ListVersionsResult>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let res = state
        .storage
        .list_object_versions(&bucket, &q.prefix, q.delimiter.as_deref(), q.max_keys)
        .await
        .map_err(map_err)?;
    Ok(Json(res))
}

/// Direct Agent-to-Agent streaming replication handler!
async fn replicate_from(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<ReplicateFromRequest>,
) -> Result<Json<crate::storage::VersionEntry>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let _ = state.storage.create_bucket(&req.target_bucket).await;

    let mut url = format!(
        "{}/internal/buckets/{}/objects/{}",
        req.source_endpoint.trim_end_matches('/'),
        req.source_bucket,
        crate::auth::sigv4::uri_encode_path(&req.source_key)
    );
    if let Some(ref vid) = req.source_version_id
        && vid != "null"
    {
        url.push_str(&format!("?versionId={vid}"));
    }

    let mut req_builder = state.http.get(&url);
    if let Some(ref src_tok) = req.source_node_token {
        req_builder = req_builder.header(NODE_TOKEN_HEADER, src_tok);
    }
    if !state.config.cluster_token.is_empty() {
        req_builder = req_builder.header(CLUSTER_TOKEN_HEADER, &state.config.cluster_token);
    }
    let resp = req_builder
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Source agent unreachable: {e}")))?;

    if !resp.status().is_success() {
        return Err((
            StatusCode::BAD_GATEWAY,
            format!("Source agent returned HTTP {}", resp.status()),
        ));
    }

    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let mut user_meta = BTreeMap::new();
    for (k, v) in resp.headers() {
        if let Some(mk) = k.as_str().to_ascii_lowercase().strip_prefix("x-amz-meta-")
            && let Ok(mv) = v.to_str()
        {
            user_meta.insert(mk.to_string(), mv.to_string());
        }
    }

    let stream = resp
        .bytes_stream()
        .map_err(|e| std::io::Error::other(e.to_string()));
    futures::pin_mut!(stream);

    let entry = state
        .storage
        .put_object_stream(
            &req.target_bucket,
            &req.target_key,
            content_type,
            user_meta,
            stream,
        )
        .await
        .map_err(map_err)?;

    Ok(Json(entry))
}

// Multipart internal handlers
async fn create_multipart(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
) -> Result<Json<crate::storage::MultipartMeta>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let _ = state.storage.create_bucket(&bucket).await;
    let ct = infer_content_type(&headers, &key);
    let um = extract_user_metadata(&headers);
    let meta = state
        .storage
        .create_multipart_upload(&bucket, &key, ct, um)
        .await
        .map_err(map_err)?;
    Ok(Json(meta))
}

#[derive(Deserialize)]
struct PartQuery {
    #[serde(rename = "uploadId")]
    upload_id: String,
    #[serde(rename = "partNumber")]
    part_number: Option<u32>,
}

async fn upload_part(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<PartQuery>,
    body: Body,
) -> Result<Json<crate::storage::PartMeta>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let pn = q
        .part_number
        .ok_or((StatusCode::BAD_REQUEST, "Missing partNumber".into()))?;
    let stream = body.into_data_stream();
    futures::pin_mut!(stream);
    let part = state
        .storage
        .upload_part_stream(&bucket, &key, &q.upload_id, pn, stream)
        .await
        .map_err(map_err)?;
    Ok(Json(part))
}

#[derive(Deserialize)]
struct CompleteMpReq {
    upload_id: String,
    parts: Vec<(u32, String)>,
}

async fn complete_multipart(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Json(req): Json<CompleteMpReq>,
) -> Result<Json<crate::storage::VersionEntry>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let entry = state
        .storage
        .complete_multipart_upload(&bucket, &key, &req.upload_id, &req.parts)
        .await
        .map_err(map_err)?;
    Ok(Json(entry))
}

async fn abort_multipart(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<PartQuery>,
) -> Result<StatusCode, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    state
        .storage
        .abort_multipart_upload(&bucket, &key, &q.upload_id)
        .await
        .map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_parts(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<PartQuery>,
) -> Result<Json<crate::storage::MultipartMeta>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let meta = state
        .storage
        .list_parts(&bucket, &key, &q.upload_id)
        .await
        .map_err(map_err)?;
    Ok(Json(meta))
}

#[derive(Deserialize)]
struct PrefixQuery {
    #[serde(default)]
    prefix: String,
}

async fn list_multipart_uploads(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Path(bucket): Path<String>,
    Query(q): Query<PrefixQuery>,
) -> Result<Json<Vec<crate::storage::MultipartMeta>>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;
    let list = state
        .storage
        .list_multipart_uploads(&bucket, &q.prefix)
        .await
        .map_err(map_err)?;
    Ok(Json(list))
}

/// Applies a cryptographically signed OTA binary update from the central server.
async fn apply_ota(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<OtaApplyRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    check_auth(&state, &headers).await?;

    let mut req_builder = state.http.get(&req.download_url);
    if let Some(ref secret) = *state.node_secret.read().await {
        req_builder = req_builder
            .header(NODE_ID_HEADER, state.node_id.as_str())
            .header(NODE_TOKEN_HEADER, secret);
    } else {
        req_builder = req_builder.header(CLUSTER_TOKEN_HEADER, &state.config.cluster_token);
    }
    let resp = req_builder
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Failed to download OTA binary: {e}")))?;

    if !resp.status().is_success() {
        return Err((
            StatusCode::BAD_GATEWAY,
            format!("Central returned HTTP {} for OTA binary", resp.status()),
        ));
    }

    let bytes = resp
        .bytes()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;

    // Verify SHA-256 + Ed25519 signature using trusted key from heartbeat (or request fallback)
    let trusted_pk = state
        .ota_public_key
        .read()
        .await
        .clone()
        .unwrap_or(req.public_key_hex);

    verify_ota_signature(&trusted_pk, &bytes, &req.sha256, &req.signature_hex)
        .map_err(|e| (StatusCode::FORBIDDEN, format!("OTA signature verification failed: {e}")))?;

    // Stage verified binary atomically
    let stage_path = state
        .storage
        .sys_dir()
        .join("tmp")
        .join(format!("melodi_agent_{}.bin", req.version));
    tokio::fs::write(&stage_path, &bytes)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&stage_path, std::fs::Permissions::from_mode(0o755));
    }

    // If running as standalone `melodi_agent` binary, atomically replace executable
    let mut replaced = false;
    if let Ok(current_exe) = std::env::current_exe()
        && current_exe
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n.contains("melodi_agent"))
    {
        let backup = current_exe.with_extension("old");
        let _ = std::fs::copy(&current_exe, &backup);
        if std::fs::rename(&stage_path, &current_exe).is_ok() {
            replaced = true;
            // Schedule graceful restart in background so HTTP response is returned first
            let exe = current_exe.clone();
            let args: Vec<String> = std::env::args().skip(1).collect();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                tracing::info!("Restarting melodi_agent after OTA update...");
                let _ = std::process::Command::new(exe).args(args).spawn();
                std::process::exit(0);
            });
        }
    }

    Ok(Json(json!({
        "ok": true,
        "version": req.version,
        "verified": true,
        "replaced": replaced,
    })))
}
