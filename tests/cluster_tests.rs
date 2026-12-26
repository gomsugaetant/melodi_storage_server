use bytes::Bytes;
use melodi_storage_server::agent::{AgentConfig, start_agent_background};
use melodi_storage_server::cluster::{build_control_router, verify_ota_signature};
use melodi_storage_server::config::ServerConfig;
use melodi_storage_server::init_app_state;
use melodi_storage_server::storage::{ListObjectsParams, ReplicationRule};
use std::collections::{BTreeMap, HashSet};
use tempfile::TempDir;
use tokio::net::TcpListener;

#[tokio::test]
async fn test_multi_agent_sharding_quotas_replication_and_ota() {
    let tmp = TempDir::new().unwrap();
    let cfg = ServerConfig::for_testing(tmp.path().join("central"));
    let token = cfg.cluster_token.clone();
    let state = init_app_state(cfg).await.unwrap();

    // Start Central Control Plane
    let control_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let control_addr = control_listener.local_addr().unwrap();
    let control_app = build_control_router(state.clone());
    tokio::spawn(async move {
        axum::serve(control_listener, control_app).await.unwrap();
    });

    // Start 3 independent storage agents
    for i in 1..=3 {
        start_agent_background(AgentConfig {
            node_id: format!("node-{i}"),
            central_url: format!("http://{control_addr}"),
            api_key: None,
            cluster_token: token.clone(),
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            advertise_url: None,
            data_dir: tmp.path().join(format!("agent-{i}")),
        })
        .await
        .unwrap();
    }

    let nodes = state.registry.online_nodes().await;
    assert_eq!(nodes.len(), 3);
    // Real OS disk space must be reported via statvfs
    assert!(nodes.iter().all(|n| n.disk_total_bytes > 0 && n.disk_free_bytes > 0));

    // 1. Test Sharding across the 3 agents
    state.storage.create_bucket("sharded").await.unwrap();
    let mut used_nodes = HashSet::new();
    for i in 0..18 {
        let key = format!("file-{i:02}.txt");
        let payload = format!("hello-shard-{i}");
        state
            .storage
            .put_object_bytes(
                "sharded",
                &key,
                "text/plain".into(),
                BTreeMap::new(),
                Bytes::from(payload.clone()),
            )
            .await
            .unwrap();
        let entry = state.placement.get("sharded", &key).await.unwrap();
        used_nodes.insert(entry.node_id);

        // Verify transparent read through central
        let resp = state
            .storage
            .get_object_proxied("sharded", &key, None, None)
            .await
            .unwrap();
        assert_eq!(resp.text().await.unwrap(), payload);
    }
    // Objects must be distributed across multiple agents
    assert!(used_nodes.len() >= 2, "Expected sharding across >= 2 nodes, got {used_nodes:?}");

    // 2. Test Bucket Quota enforcement (507 QuotaExceeded)
    state.storage.create_bucket("limited-bucket").await.unwrap();
    state
        .storage
        .update_bucket_distribution("limited-bucket", Some(Some(50)), None, None)
        .await
        .unwrap();

    // 30 bytes succeeds
    state
        .storage
        .put_object_bytes(
            "limited-bucket",
            "ok.bin",
            "application/octet-stream".into(),
            BTreeMap::new(),
            Bytes::from(vec![1u8; 30]),
        )
        .await
        .unwrap();

    // Another 30 bytes exceeds 50-byte bucket quota -> rejected!
    let err = state
        .storage
        .put_object_bytes(
            "limited-bucket",
            "too-big.bin",
            "application/octet-stream".into(),
            BTreeMap::new(),
            Bytes::from(vec![2u8; 30]),
        )
        .await
        .unwrap_err();
    assert_eq!(err.s3_code(), "QuotaExceeded");

    // 3. Test Per-Server Quota enforcement & spillover to other nodes
    state.storage.create_bucket("node-quota-test").await.unwrap();
    // Pin bucket to node-1 only and give node-1 a tiny quota of 10 bytes
    state.registry.set_node_quota("node-1", Some(10)).await.unwrap();
    state
        .storage
        .update_bucket_distribution(
            "node-quota-test",
            None,
            Some(vec!["node-1".to_string()]),
            None,
        )
        .await
        .unwrap();

    let node_err = state
        .storage
        .put_object_bytes(
            "node-quota-test",
            "big.bin",
            "application/octet-stream".into(),
            BTreeMap::new(),
            Bytes::from(vec![9u8; 50]),
        )
        .await
        .unwrap_err();
    assert_eq!(node_err.s3_code(), "QuotaExceeded");
    // Reset node-1 quota
    state.registry.set_node_quota("node-1", None).await.unwrap();

    // 4. Test Asynchronous Bucket Replication (src-bucket -> replica-bucket)
    state.storage.create_bucket("src-bucket").await.unwrap();
    state.storage.create_bucket("replica-bucket").await.unwrap();
    state
        .storage
        .update_bucket_distribution(
            "src-bucket",
            None,
            Some(vec!["node-1".to_string()]),
            Some(vec![ReplicationRule {
                target_bucket: "replica-bucket".to_string(),
                enabled: true,
                replicate_deletes: true,
            }]),
        )
        .await
        .unwrap();
    state
        .storage
        .update_bucket_distribution(
            "replica-bucket",
            None,
            Some(vec!["node-2".to_string()]),
            None,
        )
        .await
        .unwrap();

    state
        .storage
        .put_object_bytes(
            "src-bucket",
            "important.txt",
            "text/plain".into(),
            BTreeMap::new(),
            Bytes::from("replicated-content-123"),
        )
        .await
        .unwrap();

    // Wait up to 3s for async replication worker to copy node-1 -> node-2
    let mut replicated = false;
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        if let Ok(resp) = state
            .storage
            .get_object_proxied("replica-bucket", "important.txt", None, None)
            .await
        {
            assert_eq!(resp.text().await.unwrap(), "replicated-content-123");
            // Confirm it landed on node-2!
            let p = state.placement.get("replica-bucket", "important.txt").await.unwrap();
            assert_eq!(p.node_id, "node-2");
            replicated = true;
            break;
        }
    }
    assert!(replicated, "Async replication did not complete in time");

    // Delete on source -> should replicate delete asynchronously
    state
        .storage
        .delete_object("src-bucket", "important.txt", None)
        .await
        .unwrap();
    let mut deleted_on_replica = false;
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let list = state
            .storage
            .list_objects(
                "replica-bucket",
                ListObjectsParams {
                    prefix: String::new(),
                    delimiter: None,
                    start_after: None,
                    max_keys: 100,
                },
            )
            .await
            .unwrap();
        if list.contents.is_empty() {
            deleted_on_replica = true;
            break;
        }
    }
    assert!(deleted_on_replica, "Async delete replication did not complete in time");

    // 5. Test Ed25519 OTA signing & verification
    let fake_binary = b"#!/bin/sh\necho melodi_agent v0.2.1\n";
    let rel = state.ota.save_release("0.2.1", fake_binary).await.unwrap();
    verify_ota_signature(
        state.ota.public_key_hex(),
        fake_binary,
        &rel.sha256,
        &rel.signature_hex,
    )
    .unwrap();
    // Tampered binary must be rejected
    assert!(
        verify_ota_signature(
            state.ota.public_key_hex(),
            b"tampered",
            &rel.sha256,
            &rel.signature_hex,
        )
        .is_err()
    );
}

#[tokio::test]
async fn test_infra_api_key_auto_enrollment_and_approval() {
    use melodi_storage_server::cluster::NodeStatus;

    let tmp = TempDir::new().unwrap();
    let cfg = ServerConfig::for_testing(tmp.path().join("central"));
    let state = init_app_state(cfg).await.unwrap();

    let control_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let control_addr = control_listener.local_addr().unwrap();
    let control_app = build_control_router(state.clone());
    tokio::spawn(async move {
        axum::serve(control_listener, control_app).await.unwrap();
    });

    // 1. Create an auto-approve Infrastructure API Key (max 1 use)
    let (key_meta, auto_api_key) = state
        .enrollment
        .create_key("auto-prod".into(), true, Some(1), Some(24))
        .await
        .unwrap();

    // 2. Start an agent with NO node_id and NO shared cluster_token — ONLY the infra API key!
    let (_addr, auto_node_id) = start_agent_background(AgentConfig {
        node_id: String::new(),
        central_url: format!("http://{control_addr}"),
        api_key: Some(auto_api_key.clone()),
        cluster_token: String::new(),
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertise_url: None,
        data_dir: tmp.path().join("auto-agent-1"),
    })
    .await
    .unwrap();

    assert!(!auto_node_id.is_empty());
    let node = state.registry.get_node(&auto_node_id).await.unwrap();
    assert_eq!(node.status, NodeStatus::Online);

    // Verify S3 PUT/GET works using only the per-node secret issued at enrollment!
    state.storage.create_bucket("enrolled-bucket").await.unwrap();
    state
        .storage
        .put_object_bytes(
            "enrolled-bucket",
            "hello.txt",
            "text/plain".into(),
            BTreeMap::new(),
            Bytes::from("auto-enrolled-ok"),
        )
        .await
        .unwrap();
    let resp = state
        .storage
        .get_object_proxied("enrolled-bucket", "hello.txt", None, None)
        .await
        .unwrap();
    assert_eq!(resp.text().await.unwrap(), "auto-enrolled-ok");

    // 3. Reusing a max_uses=1 key must be rejected
    let second_try = start_agent_background(AgentConfig {
        node_id: String::new(),
        central_url: format!("http://{control_addr}"),
        api_key: Some(auto_api_key),
        cluster_token: String::new(),
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertise_url: None,
        data_dir: tmp.path().join("auto-agent-2"),
    })
    .await;
    assert!(second_try.is_err());

    // Revoking the key does NOT break the already-enrolled node
    state.enrollment.revoke_key(&key_meta.id).await.unwrap();
    let resp2 = state
        .storage
        .get_object_proxied("enrolled-bucket", "hello.txt", None, None)
        .await
        .unwrap();
    assert_eq!(resp2.text().await.unwrap(), "auto-enrolled-ok");

    // 4. Manual-approval Infrastructure API Key -> joins as Pending until approved
    let (_m_meta, manual_key) = state
        .enrollment
        .create_key("manual-staging".into(), false, None, None)
        .await
        .unwrap();

    let (_addr2, pending_node_id) = start_agent_background(AgentConfig {
        node_id: String::new(),
        central_url: format!("http://{control_addr}"),
        api_key: Some(manual_key),
        cluster_token: String::new(),
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertise_url: None,
        data_dir: tmp.path().join("manual-agent-1"),
    })
    .await
    .unwrap();

    let pending_node = state.registry.get_node(&pending_node_id).await.unwrap();
    assert_eq!(pending_node.status, NodeStatus::Pending);

    // Approve node -> becomes Online
    state.enrollment.approve_node(&pending_node_id).await.unwrap();
    state
        .registry
        .set_node_ota_status(&pending_node_id, NodeStatus::Online, None)
        .await
        .unwrap();
    let approved_node = state.registry.get_node(&pending_node_id).await.unwrap();
    assert_eq!(approved_node.status, NodeStatus::Online);
}

#[tokio::test]
async fn test_replica_bucket_lock_and_manual_sync() {
    let tmp = TempDir::new().unwrap();
    let cfg = ServerConfig::for_testing(tmp.path().join("central-lock"));
    let state = init_app_state(cfg.clone()).await.unwrap();

    let control_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let control_addr = control_listener.local_addr().unwrap();
    let control_app = build_control_router(state.clone());
    tokio::spawn(async move {
        axum::serve(control_listener, control_app).await.unwrap();
    });

    start_agent_background(AgentConfig {
        node_id: "lock-agent-1".into(),
        central_url: format!("http://{control_addr}"),
        api_key: None,
        cluster_token: cfg.cluster_token.clone(),
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertise_url: None,
        data_dir: tmp.path().join("lock-agent-1"),
    })
    .await
    .unwrap();

    state.storage.create_bucket("src-bucket").await.unwrap();
    state.storage.create_bucket("dst-replica").await.unwrap();
    state.storage.create_bucket("other-src").await.unwrap();

    // 1. Upload an object BEFORE linking replication
    state
        .storage
        .put_object_bytes(
            "src-bucket",
            "preexisting.txt",
            "text/plain".into(),
            BTreeMap::new(),
            Bytes::from("hello before link"),
        )
        .await
        .unwrap();

    // 2. Link dst-replica to src-bucket -> dst-replica becomes locked
    state
        .storage
        .update_bucket_distribution(
            "src-bucket",
            None,
            None,
            Some(vec![ReplicationRule {
                target_bucket: "dst-replica".into(),
                enabled: true,
                replicate_deletes: true,
            }]),
        )
        .await
        .unwrap();

    let dst_cfg = state.storage.head_bucket("dst-replica").await.unwrap();
    assert_eq!(dst_cfg.replicated_from.as_deref(), Some("src-bucket"));

    // 3. Direct writes/deletes/multipart/delete_bucket on dst-replica must be rejected
    let put_err = state
        .storage
        .put_object_bytes(
            "dst-replica",
            "illegal.txt",
            "text/plain".into(),
            BTreeMap::new(),
            Bytes::from("nope"),
        )
        .await
        .unwrap_err();
    assert!(matches!(put_err, melodi_storage_server::error::MelodiError::ReplicaBucketLocked(_)));

    let del_err = state
        .storage
        .delete_object("dst-replica", "preexisting.txt", None)
        .await
        .unwrap_err();
    assert!(matches!(del_err, melodi_storage_server::error::MelodiError::ReplicaBucketLocked(_)));

    let mp_err = state
        .storage
        .create_multipart_upload("dst-replica", "mp.bin", "application/octet-stream".into(), BTreeMap::new())
        .await
        .unwrap_err();
    assert!(matches!(mp_err, melodi_storage_server::error::MelodiError::ReplicaBucketLocked(_)));

    let del_bucket_err = state.storage.delete_bucket("dst-replica").await.unwrap_err();
    assert!(matches!(del_bucket_err, melodi_storage_server::error::MelodiError::ReplicaBucketLocked(_)));

    // 4. Another bucket cannot steal dst-replica as its replica
    let steal_err = state
        .storage
        .update_bucket_distribution(
            "other-src",
            None,
            None,
            Some(vec![ReplicationRule {
                target_bucket: "dst-replica".into(),
                enabled: true,
                replicate_deletes: true,
            }]),
        )
        .await;
    assert!(steal_err.is_err());

    // 5. Before manual sync, detailed_stats shows 1 missing object (OutOfSync)
    let before = state
        .replication
        .detailed_stats(&state.meta_storage, &state.placement)
        .await;
    assert_eq!(before.links.len(), 1);
    assert_eq!(before.links[0].missing_objects, 1);
    assert_eq!(before.links[0].status, "OutOfSync");

    // 6. Trigger manual sync -> preexisting.txt gets replicated to locked dst-replica
    let sync_res = state
        .replication
        .sync_bucket(&state.meta_storage, &state.placement, "src-bucket", None)
        .await
        .unwrap();
    assert_eq!(sync_res.enqueued_puts, 1);

    let mut synced = false;
    for _ in 0..30 {
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        if state
            .storage
            .head_object_headers("dst-replica", "preexisting.txt", None)
            .await
            .is_ok()
        {
            synced = true;
            break;
        }
    }
    assert!(synced, "preexisting.txt should be replicated via manual sync");

    let after = state
        .replication
        .detailed_stats(&state.meta_storage, &state.placement)
        .await;
    assert_eq!(after.links[0].in_sync_objects, 1);
    assert_eq!(after.links[0].missing_objects, 0);
    assert_eq!(after.links[0].status, "Synced");

    // 7. Detaching dst-replica unlocks it for direct writes again
    state
        .storage
        .update_bucket_distribution("src-bucket", None, None, Some(vec![]))
        .await
        .unwrap();
    let unlocked_cfg = state.storage.head_bucket("dst-replica").await.unwrap();
    assert_eq!(unlocked_cfg.replicated_from, None);
    state
        .storage
        .put_object_bytes(
            "dst-replica",
            "now-allowed.txt",
            "text/plain".into(),
            BTreeMap::new(),
            Bytes::from("unlocked!"),
        )
        .await
        .unwrap();
}
