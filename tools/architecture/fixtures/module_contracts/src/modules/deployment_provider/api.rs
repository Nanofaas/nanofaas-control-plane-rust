use crate::core::api::Catalog;
pub struct Provider(pub Catalog);
#[path = "../build_metadata/implementation.rs"]
pub mod misplaced;
#[path = "../../state.rs"]
pub mod misplaced_flat;
