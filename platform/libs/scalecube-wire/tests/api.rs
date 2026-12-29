#[test]
fn empty_headers_preserve_the_payload() {
    use nanofaas_scalecube_wire::api::{decode, encode};
    let encoded = encode(&[], b"test").unwrap();
    assert_eq!(decode(&encoded, |_, _| unreachable!()).unwrap(), b"test");
}
