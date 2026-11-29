//! Transport-neutral Connect RPC for targets with `core` and `alloc`.
//!
//! Firmware supplies the global allocator used by Buffa and Connect error
//! JSON. The `json` Cargo feature controls ProtoJSON for RPC messages.
#![no_std]
#![deny(unsafe_code)]

extern crate alloc;

pub mod binary;
mod limits;
mod scratch;
mod status;

pub use limits::Limits;
pub use scratch::{Scratch, ScratchError};
pub use status::{Code, ErrorDetail, Status};
