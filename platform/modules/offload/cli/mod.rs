pub fn show_routing(show: impl Fn(&str)) {
    for name in [
        "X-NanoFaaS-Execution-Node",
        "X-NanoFaaS-Offloaded",
        "X-NanoFaaS-Terminal-Execution-Id",
    ] {
        show(name);
    }
}
