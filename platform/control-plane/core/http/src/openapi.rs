//! Static OpenAPI document for the HTTP API listener.
//!
//! Java's `openapi/core.yaml` and module fragments are the authoritative contract.
//! The Rust copies are composed at build time from the core and the selected
//! modules; `scripts/verify-cli-api.py` lists every accepted difference.
//! It is embedded as bytes: the server has no runtime YAML parser. Build
//! composition writes exactly one final document for the current selection.
//!
//! `GET /openapi.yaml` is itself served but intentionally not listed under
//! `paths`, matching the Java static-resource contract. Routes under
//! `/v1/internal/` are function-pod callbacks and are intentionally excluded
//! from the public contract, as are the management listener's health routes.

use axum::body::{Body, Bytes};
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::response::Response;

pub const DOCUMENT: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/openapi-composed.yaml"));

pub async fn serve() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/yaml")
        .body(Body::from(Bytes::from_static(DOCUMENT)))
        .expect("static OpenAPI response must be valid")
}
