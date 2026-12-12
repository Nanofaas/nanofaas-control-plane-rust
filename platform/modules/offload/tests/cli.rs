#![cfg(feature = "cli")]
#[test]
fn routing_diagnostics_include_the_terminal_execution() {
    let headers = std::cell::RefCell::new(Vec::new());
    nanofaas_offload::cli::show_routing(|key| headers.borrow_mut().push(key.to_owned()));
    assert_eq!(
        headers.into_inner(),
        [
            "X-NanoFaaS-Execution-Node",
            "X-NanoFaaS-Offloaded",
            "X-NanoFaaS-Terminal-Execution-Id"
        ]
    );
}
