macro_rules! hidden_dependency {
    () => {
        pub fn from_macro() -> crate::provider::Token {
            crate::provider::Token
        }
    };
}
hidden_dependency!();

#[cfg(feature = "extra")]
pub fn from_feature() -> crate::provider::Token {
    crate::provider::Token
}
