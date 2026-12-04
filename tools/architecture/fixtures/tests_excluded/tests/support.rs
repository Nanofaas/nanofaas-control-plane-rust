#[path = "../src/kubernetes_client.rs"]
mod kubernetes_client;

use crate::support::kubernetes_client::Client;

#[test]
fn uses_client() {
    let _ = Client;
}
