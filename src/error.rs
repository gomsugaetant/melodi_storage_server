use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum MelodiError {
    #[error("The specified bucket does not exist: {0}")]
    NoSuchBucket(String),

    #[error("The specified key does not exist: {0}")]
    NoSuchKey(String),

    #[error("The specified version does not exist: {0}")]
    NoSuchVersion(String),

    #[error("The specified multipart upload does not exist: {0}")]
    NoSuchUpload(String),

    #[error("The bucket policy does not exist: {0}")]
    NoSuchBucketPolicy(String),

    #[error("Your previous request to create the named bucket succeeded and you already own it: {0}")]
    BucketAlreadyOwnedByYou(String),

    #[error("The bucket you tried to delete is not empty: {0}")]
    BucketNotEmpty(String),

    #[error("The specified bucket is not valid: {0}")]
    InvalidBucketName(String),

    #[error("Invalid object key: {0}")]
    InvalidKey(String),

    #[error("Access Denied")]
    AccessDenied,

    #[error("Bucket '{0}' is locked as a replication target and cannot be modified directly")]
    ReplicaBucketLocked(String),

    #[error("The AWS Access Key Id you provided does not exist in our records")]
    InvalidAccessKeyId,

    #[error("The request signature we calculated does not match the signature you provided")]
    SignatureDoesNotMatch,

    #[error("Request has expired")]
    RequestExpired,

    #[error("The difference between the request time and the current time is too large")]
    RequestTimeTooSkewed,

    #[error("The authorization header is malformed: {0}")]
    AuthorizationHeaderMalformed(String),

    #[error("Invalid Range")]
    InvalidRange,

    #[error("At least one of the pre-conditions you specified did not hold")]
    PreconditionFailed,

    #[error("Not Modified")]
    NotModified,

    #[error("Invalid part: {0}")]
    InvalidPart(String),

    #[error("Invalid part order")]
    InvalidPartOrder,

    #[error("Malformed XML: {0}")]
    MalformedXml(String),

    #[error("Invalid policy document: {0}")]
    MalformedPolicy(String),

    #[error("Invalid argument: {0}")]
    InvalidArgument(String),

    #[error("Method not allowed")]
    MethodNotAllowed,

    #[error("Not implemented: {0}")]
    NotImplemented(String),

    #[error("Storage quota exceeded: {0}")]
    QuotaExceeded(String),

    #[error("Service unavailable: {0}")]
    ServiceUnavailable(String),

    #[error("Internal server error: {0}")]
    Internal(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl MelodiError {
    pub fn s3_code(&self) -> &'static str {
        match self {
            Self::NoSuchBucket(_) => "NoSuchBucket",
            Self::NoSuchKey(_) => "NoSuchKey",
            Self::NoSuchVersion(_) => "NoSuchVersion",
            Self::NoSuchUpload(_) => "NoSuchUpload",
            Self::NoSuchBucketPolicy(_) => "NoSuchBucketPolicy",
            Self::BucketAlreadyOwnedByYou(_) => "BucketAlreadyOwnedByYou",
            Self::BucketNotEmpty(_) => "BucketNotEmpty",
            Self::InvalidBucketName(_) => "InvalidBucketName",
            Self::InvalidKey(_) => "InvalidArgument",
            Self::AccessDenied | Self::ReplicaBucketLocked(_) => "AccessDenied",
            Self::InvalidAccessKeyId => "InvalidAccessKeyId",
            Self::SignatureDoesNotMatch => "SignatureDoesNotMatch",
            Self::RequestExpired => "AccessDenied",
            Self::RequestTimeTooSkewed => "RequestTimeTooSkewed",
            Self::AuthorizationHeaderMalformed(_) => "AuthorizationHeaderMalformed",
            Self::InvalidRange => "InvalidRange",
            Self::PreconditionFailed => "PreconditionFailed",
            Self::NotModified => "NotModified",
            Self::InvalidPart(_) => "InvalidPart",
            Self::InvalidPartOrder => "InvalidPartOrder",
            Self::MalformedXml(_) => "MalformedXML",
            Self::MalformedPolicy(_) => "MalformedPolicy",
            Self::InvalidArgument(_) => "InvalidArgument",
            Self::MethodNotAllowed => "MethodNotAllowed",
            Self::NotImplemented(_) => "NotImplemented",
            Self::QuotaExceeded(_) => "QuotaExceeded",
            Self::ServiceUnavailable(_) => "ServiceUnavailable",
            Self::Internal(_) | Self::Io(_) => "InternalError",
        }
    }

    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::NoSuchBucket(_)
            | Self::NoSuchKey(_)
            | Self::NoSuchVersion(_)
            | Self::NoSuchUpload(_)
            | Self::NoSuchBucketPolicy(_) => StatusCode::NOT_FOUND,
            Self::BucketAlreadyOwnedByYou(_) | Self::BucketNotEmpty(_) => StatusCode::CONFLICT,
            Self::InvalidBucketName(_)
            | Self::InvalidKey(_)
            | Self::AuthorizationHeaderMalformed(_)
            | Self::InvalidPart(_)
            | Self::InvalidPartOrder
            | Self::MalformedXml(_)
            | Self::MalformedPolicy(_)
            | Self::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            Self::AccessDenied
            | Self::ReplicaBucketLocked(_)
            | Self::InvalidAccessKeyId
            | Self::SignatureDoesNotMatch
            | Self::RequestExpired
            | Self::RequestTimeTooSkewed => StatusCode::FORBIDDEN,
            Self::InvalidRange => StatusCode::RANGE_NOT_SATISFIABLE,
            Self::PreconditionFailed => StatusCode::PRECONDITION_FAILED,
            Self::NotModified => StatusCode::NOT_MODIFIED,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::NotImplemented(_) => StatusCode::NOT_IMPLEMENTED,
            Self::QuotaExceeded(_) => StatusCode::INSUFFICIENT_STORAGE,
            Self::ServiceUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Internal(_) | Self::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    pub fn into_s3_response(self, resource: &str, head_only: bool) -> Response {
        let status = self.status_code();
        let request_id = Uuid::new_v4().to_string();

        if head_only || status == StatusCode::NOT_MODIFIED {
            let mut resp = Response::builder()
                .status(status)
                .header("x-amz-request-id", &request_id)
                .body(axum::body::Body::empty())
                .unwrap();
            resp.headers_mut()
                .insert("server", HeaderValue::from_static("Melodi"));
            return resp;
        }

        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error>\
               <Code>{}</Code>\
               <Message>{}</Message>\
               <Resource>{}</Resource>\
               <RequestId>{}</RequestId>\
             </Error>",
            self.s3_code(),
            xml_escape(&self.to_string()),
            xml_escape(resource),
            request_id
        );

        let mut resp = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/xml")
            .header("x-amz-request-id", &request_id)
            .body(axum::body::Body::from(xml))
            .unwrap();
        resp.headers_mut()
            .insert("server", HeaderValue::from_static("Melodi"));
        resp
    }
}

impl IntoResponse for MelodiError {
    fn into_response(self) -> Response {
        self.into_s3_response("/", false)
    }
}

pub fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

pub type Result<T> = std::result::Result<T, MelodiError>;
