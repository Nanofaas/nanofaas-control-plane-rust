use crate::resolve::validate_spec;

pub struct Client;

pub fn client_ok() -> bool {
    validate_spec()
}
