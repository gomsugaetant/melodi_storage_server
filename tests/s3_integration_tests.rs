use chrono::Utc;
use http::{HeaderMap, HeaderValue};
use melodi_storage_server::agent::{AgentConfig, start_agent_background};
use melodi_storage_server::auth::generate_presigned_url;
use melodi_storage_server::auth::sigv4::{
    build_canonical_request, compute_sigv4_signature, parse_query_params, sha256_hex,
};
use melodi_storage_server::cluster::build_control_router;
use melodi_storage_server::config::ServerConfig;
use melodi_storage_server::console::build_console_router;
use melodi_storage_server::init_app_state;
use melodi_storage_server::s3::build_s3_router;
use reqwest::Client;
use std::net::SocketAddr;
use tempfile::TempDir;
use tokio::net::TcpListener;

struct TestEnv {
    _tmp: TempDir,
    s3_addr: SocketAddr,
    console_addr: SocketAddr,
    client: Client,
}

async fn start_test_server() -> TestEnv {
    let tmp = TempDir::new().unwrap();
    let cfg = ServerConfig::for_testing(tmp.path().join("central"));
    let cluster_token = cfg.cluster_token.clone();
    let state = init_app_state(cfg).await.unwrap();

    let control_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let control_addr = control_listener.local_addr().unwrap();
    let control_app = build_control_router(state.clone());
    tokio::spawn(async move {
        axum::serve(control_listener, control_app).await.unwrap();
    });

    // Start 1 storage agent connected to the central control plane
    start_agent_background(AgentConfig {
        node_id: "test-agent-1".to_string(),
        central_url: format!("http://{control_addr}"),
        api_key: None,
        cluster_token,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertise_url: None,
        data_dir: tmp.path().join("agent-1"),
    })
    .await
    .unwrap();

    let s3_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let s3_app = build_s3_router(state.clone());
    tokio::spawn(async move {
        axum::serve(s3_listener, s3_app).await.unwrap();
    });

    let console_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let console_addr = console_listener.local_addr().unwrap();
    let console_app = build_console_router(state);
    tokio::spawn(async move {
        axum::serve(console_listener, console_app).await.unwrap();
    });

    TestEnv {
        _tmp: tmp,
        s3_addr,
        console_addr,
        client: Client::new(),
    }
}

async fn signed_request(
    client: &Client,
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    body: &[u8],
    access_key: &str,
    secret_key: &str,
    extra_headers: &[(&str, &str)],
) -> reqwest::Response {
    let host = addr.to_string();
    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(body);

    let (path, query) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let q_params = parse_query_params(query);

    let mut hdrs = HeaderMap::new();
    hdrs.insert("host", HeaderValue::from_str(&host).unwrap());
    hdrs.insert("x-amz-date", HeaderValue::from_str(&amz_date).unwrap());
    hdrs.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&payload_hash).unwrap(),
    );

    let mut signed_names = vec!["host", "x-amz-content-sha256", "x-amz-date"];
    for (k, v) in extra_headers {
        hdrs.insert(
            http::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            HeaderValue::from_str(v).unwrap(),
        );
        signed_names.push(*k);
    }
    signed_names.sort();
    signed_names.dedup();

    let canonical = build_canonical_request(
        method,
        path,
        &q_params,
        &hdrs,
        &signed_names,
        &payload_hash,
        None,
    );
    let sig = compute_sigv4_signature(
        secret_key,
        &date_stamp,
        "us-east-1",
        "s3",
        &amz_date,
        &canonical,
    );

    let auth_header = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{date_stamp}/us-east-1/s3/aws4_request, SignedHeaders={}, Signature={sig}",
        signed_names.join(";")
    );

    let url = format!("http://{host}{path_and_query}");
    let mut req = client
        .request(method.parse().unwrap(), &url)
        .header("Host", &host)
        .header("x-amz-date", &amz_date)
        .header("x-amz-content-sha256", &payload_hash)
        .header("Authorization", auth_header);

    for (k, v) in extra_headers {
        req = req.header(*k, *v);
    }

    req.body(body.to_vec()).send().await.unwrap()
}

#[tokio::test]
async fn test_s3_full_lifecycle_buckets_objects_range_copy_list() {
    let env = start_test_server().await;

    // 1. Create bucket
    let r = signed_request(&env.client, env.s3_addr, "PUT", "/photos", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r.status(), 200);

    // 2. ListBuckets
    let r = signed_request(&env.client, env.s3_addr, "GET", "/", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r.status(), 200);
    let xml = r.text().await.unwrap();
    assert!(xml.contains("<Name>photos</Name>"));

    // 3. Put colliding keys ("a" and "a/b") — MinIO-style .melodi.obj handles this seamlessly!
    let r = signed_request(
        &env.client,
        env.s3_addr,
        "PUT",
        "/photos/a",
        b"Hello Melodi S3!",
        "melodiadmin",
        "melodiadmin",
        &[("x-amz-meta-author", "gaetan")],
    )
    .await;
    assert_eq!(r.status(), 200);

    let r = signed_request(
        &env.client,
        env.s3_addr,
        "PUT",
        "/photos/a/b",
        b"Nested object under a",
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(r.status(), 200);

    // 4. GetObject + metadata + Range request
    let r = signed_request(&env.client, env.s3_addr, "GET", "/photos/a", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers().get("x-amz-meta-author").unwrap(), "gaetan");
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"Hello Melodi S3!");

    let r = signed_request(
        &env.client,
        env.s3_addr,
        "GET",
        "/photos/a",
        b"",
        "melodiadmin",
        "melodiadmin",
        &[("range", "bytes=6-11")],
    )
    .await;
    assert_eq!(r.status(), 206);
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"Melodi");

    // 5. CopyObject
    let r = signed_request(
        &env.client,
        env.s3_addr,
        "PUT",
        "/photos/copy.txt",
        b"",
        "melodiadmin",
        "melodiadmin",
        &[("x-amz-copy-source", "/photos/a")],
    )
    .await;
    assert_eq!(r.status(), 200);

    // 6. ListObjectsV2 with delimiter
    let r = signed_request(
        &env.client,
        env.s3_addr,
        "GET",
        "/photos?list-type=2&delimiter=/",
        b"",
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(r.status(), 200);
    let body = r.text().await.unwrap();
    assert!(body.contains("<Key>a</Key>"));
    assert!(body.contains("<Key>copy.txt</Key>"));
    assert!(body.contains("<Prefix>a/</Prefix>"));

    // 7. Presigned URL GET
    let url = generate_presigned_url(
        "http",
        &env.s3_addr.to_string(),
        "GET",
        "photos",
        "a",
        "melodiadmin",
        "melodiadmin",
        "us-east-1",
        300,
        None,
    );
    let r = env.client.get(&url).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"Hello Melodi S3!");
}

#[tokio::test]
async fn test_s3_versioning_and_multipart() {
    let env = start_test_server().await;

    // Create bucket & enable versioning
    signed_request(&env.client, env.s3_addr, "PUT", "/ver-bucket", b"", "melodiadmin", "melodiadmin", &[]).await;
    let ver_xml = br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#;
    let r = signed_request(
        &env.client,
        env.s3_addr,
        "PUT",
        "/ver-bucket?versioning",
        ver_xml,
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(r.status(), 200);

    // Put v1 & v2
    let r1 = signed_request(&env.client, env.s3_addr, "PUT", "/ver-bucket/doc.txt", b"version-1", "melodiadmin", "melodiadmin", &[]).await;
    let v1 = r1.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();

    let r2 = signed_request(&env.client, env.s3_addr, "PUT", "/ver-bucket/doc.txt", b"version-2", "melodiadmin", "melodiadmin", &[]).await;
    let v2 = r2.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();
    assert_ne!(v1, v2);

    // Latest returns v2, explicit ?versionId=v1 returns v1
    let r_latest = signed_request(&env.client, env.s3_addr, "GET", "/ver-bucket/doc.txt", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r_latest.bytes().await.unwrap().as_ref(), b"version-2");

    let r_v1 = signed_request(
        &env.client,
        env.s3_addr,
        "GET",
        &format!("/ver-bucket/doc.txt?versionId={v1}"),
        b"",
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(r_v1.bytes().await.unwrap().as_ref(), b"version-1");

    // Delete without versionId creates a DeleteMarker -> GET returns 404, but v1 is still accessible
    let r_del = signed_request(&env.client, env.s3_addr, "DELETE", "/ver-bucket/doc.txt", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r_del.status(), 204);
    assert_eq!(r_del.headers().get("x-amz-delete-marker").unwrap(), "true");

    let r_404 = signed_request(&env.client, env.s3_addr, "GET", "/ver-bucket/doc.txt", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r_404.status(), 404);

    // Multipart Upload
    let r_init = signed_request(
        &env.client,
        env.s3_addr,
        "POST",
        "/ver-bucket/big.bin?uploads",
        b"",
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(r_init.status(), 200);
    let init_xml = r_init.text().await.unwrap();
    let upload_id = init_xml
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();

    let p1 = signed_request(
        &env.client,
        env.s3_addr,
        "PUT",
        &format!("/ver-bucket/big.bin?partNumber=1&uploadId={upload_id}"),
        b"PartOne-",
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(p1.status(), 200);
    let etag1 = p1.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let p2 = signed_request(
        &env.client,
        env.s3_addr,
        "PUT",
        &format!("/ver-bucket/big.bin?partNumber=2&uploadId={upload_id}"),
        b"PartTwo!",
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(p2.status(), 200);
    let etag2 = p2.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let complete_body = format!(
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part>\
         </CompleteMultipartUpload>"
    );
    let r_comp = signed_request(
        &env.client,
        env.s3_addr,
        "POST",
        &format!("/ver-bucket/big.bin?uploadId={upload_id}"),
        complete_body.as_bytes(),
        "melodiadmin",
        "melodiadmin",
        &[],
    )
    .await;
    assert_eq!(r_comp.status(), 200);
    let comp_xml = r_comp.text().await.unwrap();
    assert!(comp_xml.contains("-2&quot;</ETag>"));

    let r_final = signed_request(&env.client, env.s3_addr, "GET", "/ver-bucket/big.bin", b"", "melodiadmin", "melodiadmin", &[]).await;
    assert_eq!(r_final.bytes().await.unwrap().as_ref(), b"PartOne-PartTwo!");
}

#[tokio::test]
async fn test_console_api_and_iam_enforcement() {
    let env = start_test_server().await;
    let base = format!("http://{}", env.console_addr);

    // 1. Login to Console API
    let login_res: serde_json::Value = env
        .client
        .post(format!("{base}/api/v1/login"))
        .json(&serde_json::json!({
            "access_key": "melodiadmin",
            "secret_key": "melodiadmin"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = login_res["token"].as_str().unwrap().to_string();

    // 2. Create a readonly IAM user via Console API
    let user_res: serde_json::Value = env
        .client
        .post(format!("{base}/api/v1/iam/users"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "access_key": "reader1",
            "secret_key": "reader-secret-123",
            "policies": ["readonly"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(user_res["access_key"], "reader1");

    // 3. Create bucket & upload object as root
    signed_request(&env.client, env.s3_addr, "PUT", "/iam-test", b"", "melodiadmin", "melodiadmin", &[]).await;
    signed_request(&env.client, env.s3_addr, "PUT", "/iam-test/hello.txt", b"hi", "melodiadmin", "melodiadmin", &[]).await;

    // 4. Readonly user can GET, but gets 403 AccessDenied on PUT
    let r_get = signed_request(&env.client, env.s3_addr, "GET", "/iam-test/hello.txt", b"", "reader1", "reader-secret-123", &[]).await;
    assert_eq!(r_get.status(), 200);

    let r_put = signed_request(&env.client, env.s3_addr, "PUT", "/iam-test/blocked.txt", b"no", "reader1", "reader-secret-123", &[]).await;
    assert_eq!(r_put.status(), 403);
}
