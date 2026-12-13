mod command;

pub use command::{COMMAND, Method, Request, ResponsePolicy, USAGE, parse};

pub fn show_routing(show: impl Fn(&str)) {
    for name in [
        "X-NanoFaaS-Execution-Node",
        "X-NanoFaaS-Offloaded",
        "X-NanoFaaS-Terminal-Execution-Id",
    ] {
        show(name);
    }
}
