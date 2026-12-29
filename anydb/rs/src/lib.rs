//! In-process workerd embedding through the WK06 C ABI and the host hio event loop.

mod email_host;
mod email_mime;
mod engine;
pub mod ffi;
mod host;
mod json;

pub use engine::WorkerdEngine;
