//! Direct host build facade for the same Wasmi implementation exported by
//! `nanofaas-forecasting-wasm::server` in composed recipes.

#[path = "server.rs"]
mod direct_server;

pub use direct_server::WasmHolt;

#[cfg(test)]
pub use direct_server::{
    construction_attempts_on_this_thread, trap_marker_written, trapping_guest,
};
