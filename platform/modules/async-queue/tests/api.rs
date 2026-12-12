// No module-specific types are required by the async strategy.
#[test]
fn api_is_available_without_server_or_cli() {
    #[allow(unused_imports)]
    use nanofaas_async_queue::api as _;
}
