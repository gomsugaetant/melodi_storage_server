use crate::auth::generate_presigned_url;
use crate::cluster::{CLUSTER_TOKEN_HEADER, NODE_TOKEN_HEADER, NodeStatus, OtaApplyRequest};
use crate::console::auth::{ConsoleSession, SESSION_COOKIE, create_session_token};
use crate::error::MelodiError;
use crate::iam::parse_and_validate_policy;
use crate::s3::AppState;
use crate::storage::{
    ListObjectsParams, ReplicationRule, VersioningStatus, reqwest_to_axum_body,
};
use axum::Json;
use axum::body::Body;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

type ApiResult<T> = std::result::Result<T, (StatusCode, Json<Value>)>;

fn api_err(err: MelodiError) -> (StatusCode, Json<Value>) {
    (
        err.status_code(),
        Json(json!({ "error": err.to_string(), "code": err.s3_code() })),
    )
}

fn require_admin(session: &ConsoleSession) -> ApiResult<()> {
    if session.is_root {
        return Ok(());
    }
    if let crate::iam::Principal::User(ref u) = session.principal
        && u.policies.iter().any(|p| p == "consoleAdmin")
    {
        return Ok(());
    }
    Err((
        StatusCode::FORBIDDEN,
        Json(json!({ "error": "Administrator privileges required" })),
    ))
}

#[derive(Deserialize)]
pub struct LoginRequest {
    pub access_key: String,
    pub secret_key: String,
}

pub async fn login(
    State(state): State<AppState>,
    Json(req): Json<LoginRequest>,
) -> ApiResult<Response> {
    let principal = state
        .iam
        .authenticate_password(&req.access_key, &req.secret_key)
        .await
        .ok_or_else(|| {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Invalid access key or secret key" })),
            )
        })?;

    let is_root = principal.is_root();
    let token = create_session_token(&state.config.jwt_secret, &req.access_key, is_root).map_err(
        |e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e })),
            )
        },
    )?;

    let cookie = format!("{SESSION_COOKIE}={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age=43200");
    let body = serde_json::to_string(&json!({
        "access_key": req.access_key,
        "is_root": is_root,
        "token": token,
    }))
    .unwrap();

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::SET_COOKIE, cookie)
        .body(Body::from(body))
        .unwrap())
}

pub async fn logout() -> Response {
    let cookie = format!("{SESSION_COOKIE}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0");
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::SET_COOKIE, cookie)
        .body(Body::from(r#"{"ok":true}"#))
        .unwrap()
}

pub async fn me(State(state): State<AppState>, session: ConsoleSession) -> Json<Value> {
    Json(json!({
        "access_key": session.access_key,
        "is_root": session.is_root,
        "region": state.config.region,
        "s3_address": state.config.address.to_string(),
        "console_address": state.config.console_address.to_string(),
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

pub async fn stats(
    State(state): State<AppState>,
    _session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    let stats = state.storage.get_stats().await.map_err(api_err)?;
    let users_count = state.iam.list_users().await.len();
    let policies_count = state.iam.list_policies().await.len();
    let nodes = state.registry.list_nodes().await;
    let online_nodes = nodes.iter().filter(|n| n.status == NodeStatus::Online).count();
    let cluster_disk_total: u64 = nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Online)
        .map(|n| n.disk_total_bytes)
        .sum();
    let cluster_disk_free: u64 = nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Online)
        .map(|n| n.disk_free_bytes)
        .sum();
    let repl_stats = state.replication.stats().await;

    Ok(Json(json!({
        "storage": stats,
        "iam_users": users_count,
        "iam_policies": policies_count,
        "region": state.config.region,
        "s3_address": state.config.address.to_string(),
        "control_address": state.config.control_address.to_string(),
        "cluster": {
            "total_nodes": nodes.len(),
            "online_nodes": online_nodes,
            "disk_total_bytes": cluster_disk_total,
            "disk_free_bytes": cluster_disk_free,
            "replication_pending": repl_stats.pending,
            "replication_completed": repl_stats.completed,
            "replication_failed": repl_stats.failed,
        }
    })))
}

// =========================================================================
// Buckets
// =========================================================================

pub async fn list_buckets(
    State(state): State<AppState>,
    _session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    let stats = state.storage.get_stats().await.map_err(api_err)?;
    Ok(Json(json!({ "buckets": stats.buckets })))
}

#[derive(Deserialize)]
pub struct CreateBucketReq {
    pub name: String,
    #[serde(default)]
    pub versioning: bool,
    #[serde(default)]
    pub target_nodes: Vec<String>,
    pub quota_bytes: Option<u64>,
}

pub async fn create_bucket(
    State(state): State<AppState>,
    session: ConsoleSession,
    Json(req): Json<CreateBucketReq>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(&session.principal, "s3:CreateBucket", Some(&req.name), None, None)
        .await
        .map_err(api_err)?;

    let mut cfg = state
        .storage
        .create_bucket_with_options(&req.name, req.target_nodes, req.quota_bytes, true)
        .await
        .map_err(api_err)?;
    if req.versioning {
        cfg = state
            .storage
            .set_bucket_versioning(&req.name, VersioningStatus::Enabled)
            .await
            .map_err(api_err)?;
    }
    Ok(Json(json!(cfg)))
}

pub async fn delete_bucket(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(&session.principal, "s3:DeleteBucket", Some(&bucket), None, None)
        .await
        .map_err(api_err)?;
    state.storage.delete_bucket(&bucket).await.map_err(api_err)?;
    Ok(Json(json!({ "deleted": bucket })))
}

pub async fn get_bucket_config(
    State(state): State<AppState>,
    _session: ConsoleSession,
    Path(bucket): Path<String>,
) -> ApiResult<Json<Value>> {
    let cfg = state.storage.head_bucket(&bucket).await.map_err(api_err)?;
    Ok(Json(json!(cfg)))
}

#[derive(Deserialize)]
pub struct SetVersioningReq {
    pub status: VersioningStatus,
}

pub async fn set_bucket_versioning(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    Json(req): Json<SetVersioningReq>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(&session.principal, "s3:PutBucketVersioning", Some(&bucket), None, None)
        .await
        .map_err(api_err)?;
    let cfg = state
        .storage
        .set_bucket_versioning(&bucket, req.status)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(cfg)))
}

#[derive(Deserialize)]
pub struct SetPolicyReq {
    pub policy: Option<String>,
}

pub async fn set_bucket_policy(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    Json(req): Json<SetPolicyReq>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(&session.principal, "s3:PutBucketPolicy", Some(&bucket), None, None)
        .await
        .map_err(api_err)?;
    let cleaned = req.policy.filter(|p| !p.trim().is_empty());
    if let Some(ref raw) = cleaned {
        parse_and_validate_policy(raw).map_err(api_err)?;
    }
    let cfg = state
        .storage
        .set_bucket_policy(&bucket, cleaned)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(cfg)))
}

// =========================================================================
// Objects
// =========================================================================

#[derive(Deserialize)]
pub struct ListObjectsQuery {
    #[serde(default)]
    pub prefix: String,
    #[serde(default = "default_delim")]
    pub delimiter: String,
}

fn default_delim() -> String {
    "/".to_string()
}

pub async fn list_objects(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    Query(q): Query<ListObjectsQuery>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(&session.principal, "s3:ListBucket", Some(&bucket), None, None)
        .await
        .map_err(api_err)?;

    let res = state
        .storage
        .list_objects(
            &bucket,
            ListObjectsParams {
                prefix: q.prefix,
                delimiter: if q.delimiter.is_empty() {
                    None
                } else {
                    Some(q.delimiter)
                },
                start_after: None,
                max_keys: 1000,
            },
        )
        .await
        .map_err(api_err)?;
    Ok(Json(json!(res)))
}

pub async fn upload_objects(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    mut multipart: Multipart,
) -> ApiResult<Json<Value>> {
    let mut prefix = String::new();
    let mut uploaded = Vec::new();

    while let Some(field) = multipart.next_field().await.map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("Multipart error: {e}") })),
        )
    })? {
        let field_name = field.name().unwrap_or("").to_string();
        if field_name == "prefix" {
            if let Ok(p) = field.text().await {
                prefix = p;
            }
            continue;
        }
        let filename = field
            .file_name()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "unnamed".to_string());
        let content_type = field
            .content_type()
            .map(|s| s.to_string())
            .unwrap_or_else(|| {
                mime_guess::from_path(&filename)
                    .first_or_octet_stream()
                    .to_string()
            });

        let key = if prefix.is_empty() {
            filename
        } else if prefix.ends_with('/') {
            format!("{prefix}{filename}")
        } else {
            format!("{prefix}/{filename}")
        };

        state
            .iam
            .authorize(
                &session.principal,
                "s3:PutObject",
                Some(&bucket),
                Some(&key),
                None,
            )
            .await
            .map_err(api_err)?;

        // Stream directly to target shard agent without buffering in RAM
        let (tx, rx) =
            tokio::sync::mpsc::channel::<std::result::Result<bytes::Bytes, std::io::Error>>(8);
        let mut field = field;
        let pump_fut = async move {
            while let Some(res) = futures::StreamExt::next(&mut field).await {
                let mapped = res.map_err(|e| std::io::Error::other(e.to_string()));
                if tx.send(mapped).await.is_err() {
                    break;
                }
            }
        };
        let stream = futures::stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|item| (item, rx))
        });

        let put_fut = state.storage.put_object_stream(
            &bucket,
            &key,
            content_type,
            BTreeMap::new(),
            None,
            stream,
        );
        let ((), put_res) = tokio::join!(pump_fut, put_fut);
        let entry = put_res.map_err(api_err)?;
        uploaded.push(json!({ "key": key, "entry": entry }));
    }

    Ok(Json(json!({ "uploaded": uploaded })))
}

#[derive(Deserialize)]
pub struct ObjectKeyQuery {
    pub key: String,
    pub version_id: Option<String>,
}

pub async fn download_object(
    State(state): State<AppState>,
    session: ConsoleSession,
    headers: HeaderMap,
    Path(bucket): Path<String>,
    Query(q): Query<ObjectKeyQuery>,
) -> ApiResult<Response> {
    state
        .iam
        .authorize(
            &session.principal,
            "s3:GetObject",
            Some(&bucket),
            Some(&q.key),
            None,
        )
        .await
        .map_err(api_err)?;

    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let agent_resp = state
        .storage
        .get_object_proxied(&bucket, &q.key, q.version_id.as_deref(), range_hdr)
        .await
        .map_err(api_err)?;

    let filename = q.key.rsplit('/').next().unwrap_or(&q.key);
    let status = agent_resp.status();
    let content_type = agent_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let content_length = agent_resp
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let content_range = agent_resp
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(
            header::CONTENT_DISPOSITION,
            format!("inline; filename=\"{filename}\""),
        );
    if let Some(cl) = content_length {
        builder = builder.header(header::CONTENT_LENGTH, cl);
    }
    if let Some(cr) = content_range {
        builder = builder.header(header::CONTENT_RANGE, cr);
    }
    Ok(builder.body(reqwest_to_axum_body(agent_resp)).unwrap())
}

pub async fn object_versions(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    Query(q): Query<ObjectKeyQuery>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(
            &session.principal,
            "s3:ListBucketVersions",
            Some(&bucket),
            Some(&q.key),
            None,
        )
        .await
        .map_err(api_err)?;

    let meta = state
        .storage
        .get_object_meta(&bucket, &q.key)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(meta)))
}

pub async fn delete_object(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    Query(q): Query<ObjectKeyQuery>,
) -> ApiResult<Json<Value>> {
    state
        .iam
        .authorize(
            &session.principal,
            "s3:DeleteObject",
            Some(&bucket),
            Some(&q.key),
            None,
        )
        .await
        .map_err(api_err)?;

    let res = state
        .storage
        .delete_object(&bucket, &q.key, q.version_id.as_deref())
        .await
        .map_err(api_err)?;
    Ok(Json(json!(res)))
}

#[derive(Deserialize)]
pub struct PresignReq {
    pub key: String,
    #[serde(default = "default_expires")]
    pub expires_secs: u64,
    pub version_id: Option<String>,
}

fn default_expires() -> u64 {
    3600
}

pub async fn presign_object(
    State(state): State<AppState>,
    session: ConsoleSession,
    headers: HeaderMap,
    Path(bucket): Path<String>,
    Json(req): Json<PresignReq>,
) -> ApiResult<Json<Value>> {
    let (secret_key, _) = state
        .iam
        .get_secret_key(&session.access_key)
        .await
        .ok_or_else(|| api_err(MelodiError::AccessDenied))?;

    // Derive S3 host from incoming console Host header + configured S3 port
    let console_host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let hostname = console_host.split(':').next().unwrap_or("localhost");
    let s3_host = format!("{hostname}:{}", state.config.address.port());

    let url = generate_presigned_url(
        "http",
        &s3_host,
        "GET",
        &bucket,
        &req.key,
        &session.access_key,
        &secret_key,
        &state.config.region,
        req.expires_secs.clamp(60, 604800),
        req.version_id.as_deref(),
    );

    Ok(Json(json!({ "url": url, "expires_secs": req.expires_secs })))
}

// =========================================================================
// IAM Users & Policies (Admin only)
// =========================================================================

#[derive(Serialize)]
struct SafeUserView {
    access_key: String,
    enabled: bool,
    policies: Vec<String>,
    created_at: chrono::DateTime<chrono::Utc>,
}

pub async fn list_iam_users(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let users: Vec<SafeUserView> = state
        .iam
        .list_users()
        .await
        .into_iter()
        .map(|u| SafeUserView {
            access_key: u.access_key,
            enabled: u.enabled,
            policies: u.policies,
            created_at: u.created_at,
        })
        .collect();
    Ok(Json(json!({ "users": users })))
}

#[derive(Deserialize)]
pub struct CreateUserReq {
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    #[serde(default)]
    pub policies: Vec<String>,
}

pub async fn create_iam_user(
    State(state): State<AppState>,
    session: ConsoleSession,
    Json(req): Json<CreateUserReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let user = state
        .iam
        .create_user(req.access_key, req.secret_key, req.policies)
        .await
        .map_err(api_err)?;
    // Return full user including generated secret_key on creation
    Ok(Json(json!(user)))
}

#[derive(Deserialize)]
pub struct UpdateUserReq {
    pub enabled: Option<bool>,
    pub policies: Option<Vec<String>>,
}

pub async fn update_iam_user(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(access_key): Path<String>,
    Json(req): Json<UpdateUserReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let u = state
        .iam
        .update_user(&access_key, req.enabled, req.policies)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(SafeUserView {
        access_key: u.access_key,
        enabled: u.enabled,
        policies: u.policies,
        created_at: u.created_at,
    })))
}

pub async fn delete_iam_user(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(access_key): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    state.iam.delete_user(&access_key).await.map_err(api_err)?;
    Ok(Json(json!({ "deleted": access_key })))
}

pub async fn list_iam_policies(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let policies = state.iam.list_policies().await;
    Ok(Json(json!({ "policies": policies })))
}

#[derive(Deserialize)]
pub struct PutPolicyReq {
    pub document: String,
}

pub async fn put_iam_policy(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(name): Path<String>,
    Json(req): Json<PutPolicyReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let pol = state
        .iam
        .put_policy(&name, &req.document)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(pol)))
}

pub async fn delete_iam_policy(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(name): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    state.iam.delete_policy(&name).await.map_err(api_err)?;
    Ok(Json(json!({ "deleted": name })))
}

pub async fn health() -> impl IntoResponse {
    Json(json!({ "status": "ok", "service": "melodi_storage_server" }))
}

// =========================================================================
// Cluster Management: Agents, Server Quotas, Bucket Distribution, Replication, OTA
// =========================================================================

#[derive(Deserialize)]
pub struct BucketDistributionReq {
    pub quota_bytes: Option<u64>,
    pub target_nodes: Option<Vec<String>>,
    pub replica_buckets: Option<Vec<ReplicationRule>>,
}

pub async fn update_bucket_distribution(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
    Json(req): Json<BucketDistributionReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let cfg = state
        .storage
        .update_bucket_distribution(
            &bucket,
            Some(req.quota_bytes),
            req.target_nodes,
            req.replica_buckets,
        )
        .await
        .map_err(api_err)?;
    Ok(Json(json!(cfg)))
}

pub async fn list_cluster_nodes(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let nodes = state.registry.list_nodes().await;
    Ok(Json(json!({
        "nodes": nodes,
        "control_address": state.config.control_address.to_string(),
        "control_port": state.config.control_address.port(),
        "cluster_token": state.config.cluster_token,
        "ota_public_key": state.ota.public_key_hex(),
    })))
}

#[derive(Deserialize)]
pub struct SetNodeQuotaReq {
    pub quota_bytes: Option<u64>,
}

pub async fn set_node_quota(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(node_id): Path<String>,
    Json(req): Json<SetNodeQuotaReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let node = state
        .registry
        .set_node_quota(&node_id, req.quota_bytes)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(node)))
}

pub async fn delete_cluster_node(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let _ = state.enrollment.revoke_node(&node_id).await;
    state.registry.remove_node(&node_id).await.map_err(api_err)?;
    Ok(Json(json!({ "deleted": node_id })))
}

pub async fn approve_cluster_node(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    state.enrollment.approve_node(&node_id).await.map_err(api_err)?;
    state
        .registry
        .set_node_ota_status(&node_id, NodeStatus::Online, Some("Approved".into()))
        .await
        .map_err(api_err)?;
    Ok(Json(json!({ "approved": node_id })))
}

pub async fn revoke_cluster_node(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    state.enrollment.revoke_node(&node_id).await.map_err(api_err)?;
    state
        .registry
        .set_node_ota_status(&node_id, NodeStatus::Revoked, Some("Revoked".into()))
        .await
        .map_err(api_err)?;
    Ok(Json(json!({ "revoked": node_id })))
}

pub async fn list_infra_keys(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let keys = state.enrollment.list_keys().await;
    Ok(Json(json!({
        "keys": keys,
        "control_port": state.config.control_address.port(),
    })))
}

#[derive(Deserialize)]
pub struct CreateInfraKeyReq {
    pub name: String,
    #[serde(default = "default_true_api")]
    pub auto_approve: bool,
    pub max_uses: Option<u32>,
    pub expires_in_hours: Option<u64>,
}

fn default_true_api() -> bool {
    true
}

pub async fn create_infra_key(
    State(state): State<AppState>,
    session: ConsoleSession,
    Json(req): Json<CreateInfraKeyReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let (key_meta, plaintext_key) = state
        .enrollment
        .create_key(req.name, req.auto_approve, req.max_uses, req.expires_in_hours)
        .await
        .map_err(api_err)?;
    Ok(Json(json!({
        "key": key_meta,
        "api_key": plaintext_key,
        "control_port": state.config.control_address.port(),
    })))
}

pub async fn revoke_infra_key(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let key = state.enrollment.revoke_key(&id).await.map_err(api_err)?;
    Ok(Json(json!(key)))
}

pub async fn delete_infra_key(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    state.enrollment.delete_key(&id).await.map_err(api_err)?;
    Ok(Json(json!({ "deleted": id })))
}

pub async fn replication_status(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let stats = state
        .replication
        .detailed_stats(&state.meta_storage, &state.placement)
        .await;
    Ok(Json(json!(stats)))
}

#[derive(Deserialize, Default)]
pub struct TriggerReplicationSyncReq {
    pub source_bucket: Option<String>,
    pub target_bucket: Option<String>,
}

pub async fn trigger_replication_sync(
    State(state): State<AppState>,
    session: ConsoleSession,
    body: Option<Json<TriggerReplicationSyncReq>>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let req = body.map(|Json(v)| v).unwrap_or_default();
    let result = match req.source_bucket {
        Some(ref src) if !src.trim().is_empty() => state
            .replication
            .sync_bucket(
                &state.meta_storage,
                &state.placement,
                src.trim(),
                req.target_bucket.as_deref().filter(|s| !s.is_empty()),
            )
            .await
            .map_err(api_err)?,
        _ => state
            .replication
            .sync_all(&state.meta_storage, &state.placement)
            .await
            .map_err(api_err)?,
    };
    Ok(Json(json!(result)))
}

pub async fn trigger_bucket_replication_sync(
    State(state): State<AppState>,
    session: ConsoleSession,
    Path(bucket): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let result = state
        .replication
        .sync_bucket(&state.meta_storage, &state.placement, &bucket, None)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(result)))
}

pub async fn retry_replication_failed(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let retried = state.replication.retry_failed().await.map_err(api_err)?;
    Ok(Json(json!({ "retried": retried })))
}

pub async fn list_ota_releases(
    State(state): State<AppState>,
    session: ConsoleSession,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let releases = state.ota.list_releases().await;
    Ok(Json(json!({
        "releases": releases,
        "public_key_hex": state.ota.public_key_hex(),
    })))
}

pub async fn upload_ota_release(
    State(state): State<AppState>,
    session: ConsoleSession,
    mut multipart: Multipart,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let mut version = String::new();
    let mut binary = Vec::new();

    while let Some(field) = multipart.next_field().await.map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("Multipart error: {e}") })),
        )
    })? {
        match field.name().unwrap_or("") {
            "version" => {
                if let Ok(v) = field.text().await {
                    version = v.trim().to_string();
                }
            }
            "binary" | "file" => {
                let bytes = field.bytes().await.map_err(|e| {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": format!("Read error: {e}") })),
                    )
                })?;
                binary = bytes.to_vec();
            }
            _ => {}
        }
    }

    let rel = state
        .ota
        .save_release(&version, &binary)
        .await
        .map_err(api_err)?;
    Ok(Json(json!(rel)))
}

#[derive(Deserialize)]
pub struct DeployOtaReq {
    pub version: String,
    #[serde(default)]
    pub node_ids: Vec<String>,
}

pub async fn deploy_ota_release(
    State(state): State<AppState>,
    session: ConsoleSession,
    headers: HeaderMap,
    Json(req): Json<DeployOtaReq>,
) -> ApiResult<Json<Value>> {
    require_admin(&session)?;
    let release = state
        .ota
        .get_release(&req.version)
        .await
        .ok_or_else(|| api_err(MelodiError::NoSuchKey(format!("OTA release '{}'", req.version))))?;

    let console_host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1");
    let hostname = console_host.split(':').next().unwrap_or("127.0.0.1");
    let download_url = format!(
        "http://{hostname}:{}/control/v1/ota/{}/binary",
        state.config.control_address.port(),
        release.version
    );

    let online = state.registry.online_nodes().await;
    let targets: Vec<_> = if req.node_ids.is_empty() {
        online
    } else {
        online
            .into_iter()
            .filter(|n| req.node_ids.contains(&n.node_id))
            .collect()
    };

    let http = reqwest::Client::new();
    let mut results = Vec::new();

    // Rolling update: one agent at a time
    for node in targets {
        let _ = state
            .registry
            .set_node_ota_status(
                &node.node_id,
                NodeStatus::Updating,
                Some(format!("Updating to {}", release.version)),
            )
            .await;

        let apply_req = OtaApplyRequest {
            version: release.version.clone(),
            download_url: download_url.clone(),
            sha256: release.sha256.clone(),
            signature_hex: release.signature_hex.clone(),
            public_key_hex: state.ota.public_key_hex().to_string(),
        };

        let mut ota_req = http
            .post(format!("{}/internal/ota/apply", node.endpoint))
            .header(CLUSTER_TOKEN_HEADER, &state.config.cluster_token)
            .json(&apply_req);
        if let Some(secret) = state.enrollment.get_node_secret(&node.node_id).await {
            ota_req = ota_req.header(NODE_TOKEN_HEADER, secret);
        }
        let resp = ota_req.send().await;

        match resp {
            Ok(r) if r.status().is_success() => {
                let body: Value = r.json().await.unwrap_or(json!({"ok": true}));
                let _ = state
                    .registry
                    .set_node_ota_status(
                        &node.node_id,
                        NodeStatus::Online,
                        Some(format!("Updated to {}", release.version)),
                    )
                    .await;
                results.push(json!({ "node_id": node.node_id, "ok": true, "detail": body }));
            }
            Ok(r) => {
                let err = r.text().await.unwrap_or_default();
                let _ = state
                    .registry
                    .set_node_ota_status(&node.node_id, NodeStatus::Online, Some(err.clone()))
                    .await;
                results.push(json!({ "node_id": node.node_id, "ok": false, "error": err }));
            }
            Err(e) => {
                let err = e.to_string();
                let _ = state
                    .registry
                    .set_node_ota_status(&node.node_id, NodeStatus::Offline, Some(err.clone()))
                    .await;
                results.push(json!({ "node_id": node.node_id, "ok": false, "error": err }));
            }
        }
    }

    Ok(Json(json!({ "version": release.version, "results": results })))
}
