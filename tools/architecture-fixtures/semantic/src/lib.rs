pub mod domain;
pub mod provider;

#[cfg(test)]
pub mod test_only {
    pub fn from_test() -> crate::provider::Token {
        crate::provider::Token
    }
}

pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/generated.rs"));
}
