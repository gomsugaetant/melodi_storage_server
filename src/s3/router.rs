use crate::auth::sigv4::parse_query_params;
use crate::auth::verify_request;
use crate::error::{MelodiError, Result};
use crate::s3::AppState;
use crate::s3::handlers;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method};
use axum::response::Response;
use std::collections::HashMap;
use uuid::Uuid;

pub async fn handle_s3_request(State(state): State<AppState>, req: Request) -> Response {
    let method = req.method().clone();
    let head_only = method == Method::HEAD;
    let resource = req.uri().path().to_string();

    match dispatch_s3(&state, req).await {
        Ok(mut resp) => {
            resp.headers_mut()
                .insert("server", HeaderValue::from_static("Melodi"));
            if !resp.headers().contains_key("x-amz-request-id") {
                let id = Uuid::new_v4().to_string();
                if let Ok(hv) = HeaderValue::from_str(&id) {
                    resp.headers_mut().insert("x-amz-request-id", hv);
                }
            }
            resp
        }
        Err(err) => err.into_s3_response(&resource, head_only),
    }
}

async fn dispatch_s3(state: &AppState, req: Request) -> Result<Response> {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let headers = req.headers().clone();

    // 1. Authenticate (SigV4 header, Presigned URL, or Anonymous)
    let auth = verify_request(&method, &uri, &headers, &state.iam, &state.config.region).await?;

    // 2. Resolve (bucket, key) supporting both Virtual-Host-Style and Path-Style
    let (bucket, key) = resolve_bucket_and_key(
        uri.path(),
        headers.get(http::header::HOST).and_then(|v| v.to_str().ok()),
        state.config.domain.as_deref(),
    );

    // 3. Parse query parameters
    let query_vec = parse_query_params(uri.query().unwrap_or(""));
    let query: HashMap<String, String> = query_vec.into_iter().collect();

    // Helper to fetch optional bucket policy for authorization
    let bucket_policy_json = match bucket.as_deref() {
        Some(b) => state
            .storage
            .head_bucket(b)
            .await
            .ok()
            .and_then(|cfg| cfg.policy),
        None => None,
    };

    // 4. Route based on (bucket, key, method, query)
    match (bucket.as_deref(), key.as_deref()) {
        // Service level: GET /
        (None, _) => {
            if method != Method::GET {
                return Err(MelodiError::MethodNotAllowed);
            }
            state
                .iam
                .authorize(&auth.principal, "s3:ListAllMyBuckets", None, None, None)
                .await?;
            handlers::service::list_buckets(state, &auth.principal).await
        }

        // Bucket level: /<bucket>
        (Some(bucket), None) => {
            // Sub-resources on bucket
            if query.contains_key("location") && method == Method::GET {
                state
                    .iam
                    .authorize(
                        &auth.principal,
                        "s3:GetBucketLocation",
                        Some(bucket),
                        None,
                        bucket_policy_json.as_deref(),
                    )
                    .await?;
                return handlers::bucket::get_bucket_location(state, bucket).await;
            }

            if query.contains_key("versioning") {
                return match method {
                    Method::GET => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:GetBucketVersioning",
                                Some(bucket),
                                None,
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::bucket::get_bucket_versioning(state, bucket).await
                    }
                    Method::PUT => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:PutBucketVersioning",
                                Some(bucket),
                                None,
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::bucket::put_bucket_versioning(state, bucket, req.into_body())
                            .await
                    }
                    _ => Err(MelodiError::MethodNotAllowed),
                };
            }

            if query.contains_key("policy") {
                return match method {
                    Method::GET => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:GetBucketPolicy",
                                Some(bucket),
                                None,
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::bucket::get_bucket_policy(state, bucket).await
                    }
                    Method::PUT => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:PutBucketPolicy",
                                Some(bucket),
                                None,
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::bucket::put_bucket_policy(state, bucket, req.into_body()).await
                    }
                    Method::DELETE => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:DeleteBucketPolicy",
                                Some(bucket),
                                None,
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::bucket::delete_bucket_policy(state, bucket).await
                    }
                    _ => Err(MelodiError::MethodNotAllowed),
                };
            }

            if query.contains_key("versions") && method == Method::GET {
                state
                    .iam
                    .authorize(
                        &auth.principal,
                        "s3:ListBucketVersions",
                        Some(bucket),
                        None,
                        bucket_policy_json.as_deref(),
                    )
                    .await?;
                return handlers::list::list_object_versions(state, bucket, &query).await;
            }

            if query.contains_key("uploads") && method == Method::GET {
                state
                    .iam
                    .authorize(
                        &auth.principal,
                        "s3:ListBucketMultipartUploads",
                        Some(bucket),
                        None,
                        bucket_policy_json.as_deref(),
                    )
                    .await?;
                return handlers::multipart::list_multipart_uploads(state, bucket, &query).await;
            }

            if query.contains_key("delete") && method == Method::POST {
                state
                    .iam
                    .authorize(
                        &auth.principal,
                        "s3:DeleteObject",
                        Some(bucket),
                        Some("*"),
                        bucket_policy_json.as_deref(),
                    )
                    .await?;
                return handlers::object::delete_objects_batch(state, bucket, req.into_body())
                    .await;
            }

            match method {
                Method::PUT => {
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            "s3:CreateBucket",
                            Some(bucket),
                            None,
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::bucket::create_bucket(state, bucket).await
                }
                Method::DELETE => {
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            "s3:DeleteBucket",
                            Some(bucket),
                            None,
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::bucket::delete_bucket(state, bucket).await
                }
                Method::HEAD => {
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            "s3:ListBucket",
                            Some(bucket),
                            None,
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::bucket::head_bucket(state, bucket).await
                }
                Method::GET => {
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            "s3:ListBucket",
                            Some(bucket),
                            None,
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::list::list_objects(state, bucket, &query).await
                }
                _ => Err(MelodiError::MethodNotAllowed),
            }
        }

        // Object level: /<bucket>/<key>
        (Some(bucket), Some(key)) => {
            // Multipart upload operations
            if query.contains_key("uploads") && method == Method::POST {
                state
                    .iam
                    .authorize(
                        &auth.principal,
                        "s3:PutObject",
                        Some(bucket),
                        Some(key),
                        bucket_policy_json.as_deref(),
                    )
                    .await?;
                return handlers::multipart::create_multipart_upload(state, bucket, key, &headers)
                    .await;
            }

            if let Some(upload_id) = query.get("uploadId") {
                return match method {
                    Method::PUT => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:PutObject",
                                Some(bucket),
                                Some(key),
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        let part_num: u32 = query
                            .get("partNumber")
                            .and_then(|s| s.parse().ok())
                            .ok_or_else(|| {
                                MelodiError::InvalidArgument("Missing or invalid partNumber".into())
                            })?;
                        handlers::multipart::upload_part(
                            state,
                            bucket,
                            key,
                            upload_id,
                            part_num,
                            auth.is_aws_chunked,
                            req.into_body(),
                        )
                        .await
                    }
                    Method::POST => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:PutObject",
                                Some(bucket),
                                Some(key),
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::multipart::complete_multipart_upload(
                            state,
                            bucket,
                            key,
                            upload_id,
                            &headers,
                            req.into_body(),
                        )
                        .await
                    }
                    Method::DELETE => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:AbortMultipartUpload",
                                Some(bucket),
                                Some(key),
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::multipart::abort_multipart_upload(state, bucket, key, upload_id)
                            .await
                    }
                    Method::GET => {
                        state
                            .iam
                            .authorize(
                                &auth.principal,
                                "s3:ListMultipartUploadParts",
                                Some(bucket),
                                Some(key),
                                bucket_policy_json.as_deref(),
                            )
                            .await?;
                        handlers::multipart::list_parts(state, bucket, key, upload_id).await
                    }
                    _ => Err(MelodiError::MethodNotAllowed),
                };
            }

            let version_id = query.get("versionId").map(|s| s.as_str());

            match method {
                Method::PUT => {
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            "s3:PutObject",
                            Some(bucket),
                            Some(key),
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    if headers.contains_key("x-amz-copy-source") {
                        handlers::object::copy_object(state, bucket, key, &headers).await
                    } else {
                        handlers::object::put_object(
                            state,
                            bucket,
                            key,
                            &headers,
                            auth.is_aws_chunked,
                            req.into_body(),
                        )
                        .await
                    }
                }
                Method::GET => {
                    let action = if version_id.is_some() {
                        "s3:GetObjectVersion"
                    } else {
                        "s3:GetObject"
                    };
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            action,
                            Some(bucket),
                            Some(key),
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::object::get_object(state, bucket, key, version_id, &headers).await
                }
                Method::HEAD => {
                    let action = if version_id.is_some() {
                        "s3:GetObjectVersion"
                    } else {
                        "s3:GetObject"
                    };
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            action,
                            Some(bucket),
                            Some(key),
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::object::head_object(state, bucket, key, version_id, &headers).await
                }
                Method::DELETE => {
                    let action = if version_id.is_some() {
                        "s3:DeleteObjectVersion"
                    } else {
                        "s3:DeleteObject"
                    };
                    state
                        .iam
                        .authorize(
                            &auth.principal,
                            action,
                            Some(bucket),
                            Some(key),
                            bucket_policy_json.as_deref(),
                        )
                        .await?;
                    handlers::object::delete_object(state, bucket, key, version_id).await
                }
                _ => Err(MelodiError::MethodNotAllowed),
            }
        }
    }
}

fn resolve_bucket_and_key(
    raw_path: &str,
    host_header: Option<&str>,
    configured_domain: Option<&str>,
) -> (Option<String>, Option<String>) {
    let decoded = percent_encoding::percent_decode_str(raw_path)
        .decode_utf8_lossy()
        .to_string();
    let trimmed = decoded.trim_start_matches('/');

    // Check Virtual-Host-Style if MELODI_DOMAIN is configured
    if let (Some(domain), Some(host)) = (configured_domain, host_header) {
        let host_no_port = host.split(':').next().unwrap_or(host);
        let suffix = format!(".{domain}");
        if let Some(bucket_part) = host_no_port.strip_suffix(&suffix)
            && !bucket_part.is_empty()
        {
            let key = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
            return (Some(bucket_part.to_string()), key);
        }
    }

    // Default: Path-Style (`/<bucket>` or `/<bucket>/<key>`)
    if trimmed.is_empty() {
        return (None, None);
    }
    match trimmed.split_once('/') {
        Some((b, k)) => {
            if k.is_empty() {
                (Some(b.to_string()), None)
            } else {
                (Some(b.to_string()), Some(k.to_string()))
            }
        }
        None => (Some(trimmed.to_string()), None),
    }
}
