#[test]
fn text_plain_retains_its_charset() {
    let body =
        nanofaas_core_services::api::parse_content_type("text/plain; charset=utf-8").unwrap();
    assert!(body.is_text_plain());
    assert_eq!(body.charset(), Some("utf-8"));
}
