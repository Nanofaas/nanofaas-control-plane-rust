use crate::concurrency_control::api::Decision;

pub fn apply_target() -> u32 {
    Decision::target()
}
