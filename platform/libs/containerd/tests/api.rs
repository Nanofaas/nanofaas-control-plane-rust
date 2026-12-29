use containerd_client::tonic::Code;
use nanofaas_containerd::api::connect_version;
use std::{path::Path, time::Duration};

#[tokio::test]
async fn zero_timeout_is_rejected_before_opening_a_socket() {
    let namespace = "test".parse().unwrap();
    let result = connect_version(Path::new("unused.sock"), &namespace, Duration::ZERO).await;
    assert_eq!(result.err().unwrap().code(), Code::InvalidArgument);
}
