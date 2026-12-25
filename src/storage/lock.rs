use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

/// In-process namespace lock manager inspired by MinIO's nsLock.
/// Provides fine-grained per-resource read/write locks without blocking unrelated keys.
#[derive(Debug, Default)]
pub struct LockManager {
    locks: DashMap<String, Arc<RwLock<()>>>,
}

impl LockManager {
    pub fn new() -> Self {
        Self {
            locks: DashMap::new(),
        }
    }

    fn get_or_create(&self, resource: &str) -> Arc<RwLock<()>> {
        self.locks
            .entry(resource.to_string())
            .or_insert_with(|| Arc::new(RwLock::new(())))
            .clone()
    }

    pub async fn read_lock(&self, bucket: &str, key: &str) -> OwnedRwLockReadGuard<()> {
        let lock = self.get_or_create(&format!("{bucket}/{key}"));
        lock.read_owned().await
    }

    pub async fn write_lock(&self, bucket: &str, key: &str) -> OwnedRwLockWriteGuard<()> {
        let lock = self.get_or_create(&format!("{bucket}/{key}"));
        lock.write_owned().await
    }

    pub async fn bucket_write_lock(&self, bucket: &str) -> OwnedRwLockWriteGuard<()> {
        let lock = self.get_or_create(&format!("__bucket__/{bucket}"));
        lock.write_owned().await
    }
}
