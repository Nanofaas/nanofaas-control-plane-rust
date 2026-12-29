//! The label that proves a containerd resource belongs to one replica attempt.

use std::collections::HashMap;

/// Written to a resource as `<label_prefix>.<resource>-owner`. The caller keeps
/// both fields for as long as the resource exists: one that carries another
/// owner, or none, is never changed or removed.
#[derive(Clone, Copy)]
pub struct Owner<'a> {
    pub label_prefix: &'a str,
    pub token: [u8; 16],
}

pub(crate) struct OwnerLabel {
    key: String,
    value: String,
}

impl Owner<'_> {
    pub(crate) fn label(self, resource: &str) -> OwnerLabel {
        OwnerLabel {
            key: format!("{}.{resource}-owner", self.label_prefix),
            value: format!("{:032x}", u128::from_be_bytes(self.token)),
        }
    }
}

impl OwnerLabel {
    pub(crate) fn entry(&self) -> (String, String) {
        (self.key.clone(), self.value.clone())
    }

    pub(crate) fn marks(&self, labels: &HashMap<String, String>) -> bool {
        labels.get(&self.key) == Some(&self.value)
    }
}
