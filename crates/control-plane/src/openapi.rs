//! Static OpenAPI document for the HTTP API listener.
//!
//! The document is a versioned subset of the pinned Java `openapi/core.yaml`,
//! composed at build time. It is embedded as bytes: the server has no runtime
//! YAML parser. The optional `build-metadata` module fragment is included only
//! when that feature is compiled.
//!
//! `GET /openapi.yaml` is itself served but intentionally not listed under
//! `paths`, matching the Java static-resource contract. Routes under
//! `/v1/internal/` are function-pod callbacks and are intentionally excluded
//! from the public contract, as are the management listener's health routes.

use axum::body::{Body, Bytes};
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::response::Response;

#[cfg(feature = "build-metadata")]
pub const DOCUMENT: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/openapi-build-metadata.yaml"));

#[cfg(not(feature = "build-metadata"))]
pub const DOCUMENT: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/openapi-core.yaml"));

pub async fn serve() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/yaml")
        .body(Body::from(Bytes::from_static(DOCUMENT)))
        .expect("static OpenAPI response must be valid")
}
