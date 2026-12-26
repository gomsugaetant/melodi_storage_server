pub mod agent;
pub mod auth;
pub mod cluster;
pub mod config;
pub mod console;
pub mod error;
pub mod iam;
pub mod s3;
pub mod storage;

use crate::cluster::{
    EnrollmentManager, NodeRegistry, OtaManager, PlacementIndex, ReplicationManager,
};
use crate::config::ServerConfig;
use crate::error::Result;
use crate::iam::IamStore;
use crate::s3::AppState;
use crate::storage::{DistributedStorage, FsStorage};
use std::sync::Arc;

pub async fn init_app_state(config: ServerConfig) -> Result<AppState> {
    let meta_storage = Arc::new(FsStorage::new(config.data_dir.clone()).await?);
    let _ = meta_storage.reconcile_replica_locks().await;
    let iam = Arc::new(
        IamStore::new(
            &meta_storage.sys_dir(),
            config.root_user.clone(),
            config.root_password.clone(),
        )
        .await?,
    );
    let registry = Arc::new(NodeRegistry::new(&meta_storage.sys_dir()).await?);
    let enrollment = Arc::new(EnrollmentManager::new(&meta_storage.sys_dir()).await?);
    let placement = Arc::new(PlacementIndex::new(&meta_storage.sys_dir()).await?);
    let replication = Arc::new(ReplicationManager::new(&meta_storage.sys_dir()).await?);
    let ota = Arc::new(OtaManager::new(&meta_storage.sys_dir()).await?);

    // Start background asynchronous bucket replication worker
    replication.spawn_worker(
        Arc::clone(&meta_storage),
        Arc::clone(&registry),
        Arc::clone(&enrollment),
        Arc::clone(&placement),
        config.cluster_token.clone(),
    );

    let storage = Arc::new(DistributedStorage::new(
        Arc::clone(&meta_storage),
        Arc::clone(&registry),
        Arc::clone(&enrollment),
        Arc::clone(&placement),
        Arc::clone(&replication),
        config.cluster_token.clone(),
    ));

    Ok(AppState {
        config: Arc::new(config),
        meta_storage,
        storage,
        iam,
        registry,
        enrollment,
        placement,
        replication,
        ota,
    })
}
