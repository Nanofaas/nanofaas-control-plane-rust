#[test]
fn api_identifies_the_example_module() {
    assert_eq!(nanofaas_redis_queue::api::MODULE_ID, "redis-queue");
}
