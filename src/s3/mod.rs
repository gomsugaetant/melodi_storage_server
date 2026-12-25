pub mod handlers;
pub mod router;
pub mod xml;

use crate::cluster::{EnrollmentManager, NodeRegistry, OtaManager, PlacementIndex, ReplicationManager};
use crate::config::ServerConfig;
use crate::iam::IamStore;
use crate::storage::{DistributedStorage, FsStorage};
use axum::Router;
use axum::extract::DefaultBodyLimit;
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<ServerConfig>,
    pub meta_storage: Arc<FsStorage>,
    pub storage: Arc<DistributedStorage>,
    pub iam: Arc<IamStore>,
    pub registry: Arc<NodeRegistry>,
    pub enrollment: Arc<EnrollmentManager>,
    pub placement: Arc<PlacementIndex>,
    pub replication: Arc<ReplicationManager>,
    pub ota: Arc<OtaManager>,
}

pub fn build_s3_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any)
        .expose_headers(Any);

    Router::new()
        .fallback(router::handle_s3_request)
        .layer(DefaultBodyLimit::disable())
        .layer(cors)
        .with_state(state)
}
