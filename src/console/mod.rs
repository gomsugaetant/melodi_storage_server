pub mod api;
pub mod auth;

use crate::s3::AppState;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use tower_http::cors::{Any, CorsLayer};

const INDEX_HTML: &str = include_str!("assets/index.html");
const STYLES_CSS: &str = include_str!("assets/styles.css");
const APP_JS: &str = include_str!("assets/app.js");

pub fn build_console_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        // Static SPA assets
        .route("/", get(serve_index))
        .route("/assets/styles.css", get(serve_css))
        .route("/assets/app.js", get(serve_js))
        // Health & Auth
        .route("/api/v1/health", get(api::health))
        .route("/api/v1/login", post(api::login))
        .route("/api/v1/logout", post(api::logout))
        .route("/api/v1/me", get(api::me))
        .route("/api/v1/stats", get(api::stats))
        // Buckets
        .route("/api/v1/buckets", get(api::list_buckets).post(api::create_bucket))
        .route("/api/v1/buckets/{bucket}", delete(api::delete_bucket))
        .route("/api/v1/buckets/{bucket}/config", get(api::get_bucket_config))
        .route("/api/v1/buckets/{bucket}/versioning", put(api::set_bucket_versioning))
        .route("/api/v1/buckets/{bucket}/policy", put(api::set_bucket_policy))
        .route("/api/v1/buckets/{bucket}/distribution", put(api::update_bucket_distribution))
        .route(
            "/api/v1/buckets/{bucket}/replication/sync",
            post(api::trigger_bucket_replication_sync),
        )
        // Cluster (Agents, Quotas, Infra API Keys, Replication, OTA)
        .route("/api/v1/cluster/nodes", get(api::list_cluster_nodes))
        .route("/api/v1/cluster/nodes/{node_id}", delete(api::delete_cluster_node))
        .route("/api/v1/cluster/nodes/{node_id}/quota", put(api::set_node_quota))
        .route("/api/v1/cluster/nodes/{node_id}/approve", post(api::approve_cluster_node))
        .route("/api/v1/cluster/nodes/{node_id}/revoke", post(api::revoke_cluster_node))
        .route(
            "/api/v1/cluster/infra-keys",
            get(api::list_infra_keys).post(api::create_infra_key),
        )
        .route(
            "/api/v1/cluster/infra-keys/{id}/revoke",
            post(api::revoke_infra_key),
        )
        .route("/api/v1/cluster/infra-keys/{id}", delete(api::delete_infra_key))
        .route("/api/v1/cluster/replication", get(api::replication_status))
        .route("/api/v1/cluster/replication/sync", post(api::trigger_replication_sync))
        .route("/api/v1/cluster/replication/retry", post(api::retry_replication_failed))
        .route("/api/v1/cluster/ota", get(api::list_ota_releases))
        .route("/api/v1/cluster/ota/upload", post(api::upload_ota_release))
        .route("/api/v1/cluster/ota/deploy", post(api::deploy_ota_release))
        // Objects
        .route("/api/v1/buckets/{bucket}/objects", get(api::list_objects))
        .route("/api/v1/buckets/{bucket}/upload", post(api::upload_objects))
        .route("/api/v1/buckets/{bucket}/object", delete(api::delete_object))
        .route("/api/v1/buckets/{bucket}/object/download", get(api::download_object))
        .route("/api/v1/buckets/{bucket}/object/versions", get(api::object_versions))
        .route("/api/v1/buckets/{bucket}/object/presign", post(api::presign_object))
        // IAM
        .route(
            "/api/v1/iam/users",
            get(api::list_iam_users).post(api::create_iam_user),
        )
        .route(
            "/api/v1/iam/users/{access_key}",
            patch(api::update_iam_user).delete(api::delete_iam_user),
        )
        .route("/api/v1/iam/policies", get(api::list_iam_policies))
        .route(
            "/api/v1/iam/policies/{name}",
            put(api::put_iam_policy).delete(api::delete_iam_policy),
        )
        .fallback(serve_index)
        .layer(DefaultBodyLimit::disable())
        .layer(cors)
        .with_state(state)
}

async fn serve_index() -> impl IntoResponse {
    Html(INDEX_HTML)
}

async fn serve_css() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/css; charset=utf-8")
        .body(STYLES_CSS.into())
        .unwrap()
}

async fn serve_js() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/javascript; charset=utf-8")
        .body(APP_JS.into())
        .unwrap()
}
