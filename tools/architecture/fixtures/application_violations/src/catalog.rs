use crate::catalog_coordinator::Coordinator;
use crate::resolve::validate_spec;

pub fn load() -> bool {
    validate_spec()
}
