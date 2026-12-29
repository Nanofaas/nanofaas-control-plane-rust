use super::Query;

#[test]
fn metrics_requires_a_name_and_escapes_labels() {
    let mut query = Query::default();
    assert!(Query::default().request().is_err());
    let args = ["--label=host=a/b", "--name", "busy"].map(String::from);
    let mut index = 0;
    while index < args.len() {
        query.consume(&args, &mut index).unwrap();
    }
    assert_eq!(
        query.request().unwrap().path,
        "v1/metrics?name=busy&host=a%2Fb"
    );
}
