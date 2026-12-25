use http::{HeaderMap, HeaderValue};
use melodi_storage_server::auth::sigv4::{
    build_canonical_request, compute_sigv4_signature, decode_aws_chunked, sha256_hex,
    uri_encode_component, uri_encode_path,
};

#[test]
fn test_aws_sigv4_official_vector_get_object() {
    // Official AWS S3 SigV4 test vector (GET /test.txt)
    let mut headers = HeaderMap::new();
    headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
    headers.insert("range", HeaderValue::from_static("bytes=0-9"));
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_static("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
    );
    headers.insert("x-amz-date", HeaderValue::from_static("20130524T000000Z"));

    let canonical = build_canonical_request(
        "GET",
        "/test.txt",
        &[],
        &headers,
        &["host", "range", "x-amz-content-sha256", "x-amz-date"],
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        None,
    );

    let sig = compute_sigv4_signature(
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "20130524",
        "us-east-1",
        "s3",
        "20130524T000000Z",
        &canonical,
    );

    assert_eq!(
        sig,
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );
}

#[test]
fn test_uri_encoding() {
    assert_eq!(uri_encode_path("/my bucket/a+b/file.txt"), "/my%20bucket/a%2Bb/file.txt");
    assert_eq!(uri_encode_component("a/b c~d"), "a%2Fb%20c~d");
}

#[test]
fn test_decode_aws_chunked() {
    let payload = b"5;chunk-signature=abc123\r\nHello\r\n6;chunk-signature=def456\r\n World\r\n0;chunk-signature=000\r\n\r\n";
    let decoded = decode_aws_chunked(payload).unwrap();
    assert_eq!(&decoded[..], b"Hello World");
}

#[test]
fn test_empty_sha256() {
    assert_eq!(
        sha256_hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
}
