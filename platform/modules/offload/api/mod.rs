//! Inputs for ordinary forwarding after the caller has selected a policy.
#[derive(Debug, Clone, Copy)]
pub struct TargetPolicy<'a> {
    pub enabled: bool,
    pub already_forwarded: bool,
    pub function_enabled: Option<bool>,
    pub function_target: Option<&'a str>,
    pub fallback_target: Option<&'a str>,
}
