pub const OPERATION: &str = "enqueue";

pub fn request_path(encoded_name: &str) -> String {
    format!("v1/functions/{encoded_name}:{OPERATION}")
}

/// A successful enqueue is accepted asynchronously, even when the response
/// contains an execution status.
pub fn response_error(status: u16) -> Option<&'static str> {
    (status != 202).then_some("enqueue function")
}
