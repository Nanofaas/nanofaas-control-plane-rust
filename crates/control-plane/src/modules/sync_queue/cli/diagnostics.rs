pub(super) fn rejected(operation: &str, show: impl Fn(&str)) {
    if operation == "invoke" {
        show("X-Queue-Reject-Reason");
    }
}
