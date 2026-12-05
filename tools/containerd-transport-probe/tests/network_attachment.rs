use std::{net::IpAddr, path::Path};

use nanofaas_containerd_transport_probe::first_task_address;
use serde_json::json;

#[test]
fn rejects_the_preceding_host_address_in_the_java_oracle() {
    let path = Path::new("/run/netns/replica");
    let result = serde_json::from_str(include_str!(
        "../../../tests/fixtures/local-provider/containerd-cni-address.json"
    ))
    .unwrap();
    let selected = first_task_address(&result, path, "eth0").unwrap();
    assert_eq!(selected, Some("198.51.100.2".parse::<IpAddr>().unwrap()));
}

#[test]
fn uses_first_address_on_the_requested_sandbox_interface() {
    let path = Path::new("/run/netns/replica");
    let result = json!({
        "interfaces": [
            {"name":"eth0"},
            {"name":"eth0","sandbox":"/run/netns/foreign"},
            {"name":"lo","sandbox":"/run/netns/replica"},
            {"name":"eth0","sandbox":"/run/netns/replica"}
        ],
        "ips": [
            {"interface":0,"address":"10.90.10.1/24"},
            {"interface":1,"address":"10.90.10.12/24"},
            {"interface":2,"address":"127.0.0.1/8"},
            {"interface":3,"address":"fd00::2/64"},
            {"interface":3,"address":"10.90.10.2/24"}
        ]
    });
    let selected = first_task_address(&result, path, "eth0").unwrap();
    assert_eq!(selected, Some("fd00::2".parse::<IpAddr>().unwrap()));
}

#[test]
fn accepts_attachment_wide_ip_and_rejects_bad_selected_record() {
    let path = Path::new("/run/netns/replica");
    let result = json!({"ips":[{"address":"10.90.10.2/24"}]});
    let selected = first_task_address(&result, path, "eth0").unwrap();
    assert_eq!(selected, Some("10.90.10.2".parse::<IpAddr>().unwrap()));
    for invalid in [
        json!({"ips":[{"address":"bad/24"}]}),
        json!({"ips":[{"address":"10.90.10.2/33"}]}),
        json!({"ips":[{"address":"fd00::2/129"}]}),
        json!({"ips":[{"interface":5,"address":"10.90.10.2/24"}]}),
    ] {
        assert!(first_task_address(&invalid, path, "eth0").is_err());
    }
    assert_eq!(
        first_task_address(&json!({"ips":[]}), path, "eth0").unwrap(),
        None
    );
}
