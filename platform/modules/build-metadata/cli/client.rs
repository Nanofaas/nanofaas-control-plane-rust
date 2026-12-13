pub const REQUEST_PATH: &str = "modules/build-metadata";

pub enum ResponseKind {
    Document,
    Missing,
    Error,
}

pub fn response_kind(status: u16) -> ResponseKind {
    match status {
        200 => ResponseKind::Document,
        404 => ResponseKind::Missing,
        _ => ResponseKind::Error,
    }
}
