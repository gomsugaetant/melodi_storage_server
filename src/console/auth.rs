use crate::iam::Principal;
use crate::s3::AppState;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{StatusCode, header};
use chrono::Utc;
use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};

pub const SESSION_COOKIE: &str = "melodi_session";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionClaims {
    pub sub: String,
    pub is_root: bool,
    pub exp: usize,
}

#[derive(Debug, Clone)]
pub struct ConsoleSession {
    pub access_key: String,
    pub is_root: bool,
    pub principal: Principal,
}

pub fn create_session_token(secret: &str, access_key: &str, is_root: bool) -> Result<String, String> {
    let exp = (Utc::now().timestamp() + 12 * 3600) as usize;
    let claims = SessionClaims {
        sub: access_key.to_string(),
        is_root,
        exp,
    };
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .map_err(|e| e.to_string())
}

pub fn verify_session_token(secret: &str, token: &str) -> Option<SessionClaims> {
    decode::<SessionClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &Validation::default(),
    )
    .ok()
    .map(|data| data.claims)
}

impl FromRequestParts<AppState> for ConsoleSession {
    type Rejection = (StatusCode, axum::Json<serde_json::Value>);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let unauth = || {
            (
                StatusCode::UNAUTHORIZED,
                axum::Json(serde_json::json!({ "error": "Authentication required" })),
            )
        };

        // 1. Try Bearer token
        let mut token = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(|s| s.trim().to_string());

        // 2. Fallback to HttpOnly cookie
        if token.is_none()
            && let Some(cookie_hdr) = parts.headers.get(header::COOKIE).and_then(|v| v.to_str().ok())
        {
            for part in cookie_hdr.split(';') {
                if let Some((k, v)) = part.trim().split_once('=')
                    && k.trim() == SESSION_COOKIE
                {
                    token = Some(v.trim().to_string());
                    break;
                }
            }
        }

        let token = token.ok_or_else(unauth)?;
        let claims = verify_session_token(&state.config.jwt_secret, &token).ok_or_else(unauth)?;

        let (_, principal) = state
            .iam
            .get_secret_key(&claims.sub)
            .await
            .ok_or_else(unauth)?;

        Ok(ConsoleSession {
            access_key: claims.sub,
            is_root: claims.is_root || principal.is_root(),
            principal,
        })
    }
}
