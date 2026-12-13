#![cfg(all(unix, feature = "forecasting"))]

mod common;

include!("../../../modules/forecasting/tests/http/forecasting_profile.rs");
