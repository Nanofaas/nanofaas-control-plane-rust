use crate::api::Router;
use crate::resolve::validate_spec;

pub struct Client;

pub fn ok() -> bool {
    validate_spec()
}
