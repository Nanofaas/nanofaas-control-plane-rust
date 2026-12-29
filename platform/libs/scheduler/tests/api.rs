#[test]
fn attempts_have_distinct_ticket_ids() {
    use nanofaas_scheduler::api::TicketId;
    assert_ne!(
        TicketId::new("a", 1).unwrap(),
        TicketId::new("a", 2).unwrap()
    );
}
