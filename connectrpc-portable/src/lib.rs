//! Transport-neutral Connect RPC for targets with `core` and `alloc`.
//!
//! Firmware supplies the global allocator used by Buffa and Connect error
//! JSON. The `json` Cargo feature controls ProtoJSON for RPC messages.
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

mod limits;
mod status;

pub use limits::Limits;
pub use status::{Code, ErrorDetail, Status};
