#![cfg(all(unix, feature = "forecasting"))]

mod common;

include!("../../../platform/modules/forecasting/tests/http/forecasting_profile.rs");
