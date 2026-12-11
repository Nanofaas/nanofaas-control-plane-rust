use crate::concurrency_governor::Governor;

pub struct Capacity(pub Governor);

pub fn bypass(capacity: &Capacity) -> u32 {
    crate::concurrency_control::target(capacity)
}
