#![cfg(feature = "cli")]
#[test]
fn enqueue_help_names_the_command() {
    assert!(nanofaas_async_queue::cli::HELP_ENQUEUE.starts_with("Usage: nanofaas enqueue "));
}

#[test]
fn enqueue_owns_its_request_and_acceptance_contract() {
    use nanofaas_async_queue::cli::{check_available, request_path, response_error};

    assert_eq!(
        request_path("name%2Fchild"),
        "v1/functions/name%2Fchild:enqueue"
    );
    assert!(
        check_available(false)
            .unwrap_err()
            .starts_with("Asynchronous invocation")
    );
    assert_eq!(check_available(true), Ok(()));
    assert_eq!(response_error(202), None);
    assert_eq!(response_error(200), Some("enqueue function"));
}
