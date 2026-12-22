//! In-process workerd embedding through the WK06 C ABI and the host hio event loop.

mod engine;
pub mod ffi;
mod host;
mod json;

pub use engine::WorkerdEngine;
