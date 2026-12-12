use nanofaas_sync_queue::api::SyncQueueRejectReason;

#[test]
fn wire_labels_are_stable() {
    for (reason, index, label) in [
        (SyncQueueRejectReason::Depth, 0, "depth"),
        (SyncQueueRejectReason::EstWait, 1, "est_wait"),
        (SyncQueueRejectReason::Timeout, 2, "timeout"),
    ] {
        assert_eq!(reason.index(), index);
        assert_eq!(reason.label(), label);
    }
}
