/// Appends `chunk` while growing `collected` geometrically but never requesting
/// more than `limit` bytes of capacity. The caller guarantees
/// `collected.len() + chunk.len() <= limit`. `reserve_exact` pins the requested
/// capacity to the computed target, so the following `extend_from_slice` cannot
/// trigger `Vec`'s uncapped amortized growth. The allocator may still reserve
/// more physical memory than requested; that is not claimed as an RSS bound.
pub(crate) fn append_within_limit(collected: &mut Vec<u8>, chunk: &[u8], limit: usize) {
    let required = collected.len().saturating_add(chunk.len());
    debug_assert!(required <= limit);
    if required > collected.capacity() {
        let doubled = collected.capacity().saturating_mul(2);
        let target = doubled.min(limit).max(required);
        collected.reserve_exact(target - collected.len());
    }
    collected.extend_from_slice(chunk);
}
