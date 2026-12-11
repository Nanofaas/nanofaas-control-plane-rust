#[path = "api.rs"]
pub mod api;

impl api::Decision {
    pub fn target() -> u32 {
        1
    }
}
