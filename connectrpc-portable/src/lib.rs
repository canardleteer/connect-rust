//! Transport-neutral Connect RPC for targets with `core` and `alloc`.
//!
//! Firmware supplies the global allocator used by Buffa and Connect error
//! JSON. The `json` Cargo feature controls ProtoJSON for RPC messages.
#![no_std]
#![deny(unsafe_code)]

extern crate alloc;

pub mod binary;
mod limits;
#[cfg(feature = "unary")]
mod metadata;
mod scratch;
mod status;
#[cfg(feature = "unary")]
mod timeout;
#[cfg(feature = "unary")]
pub mod transport;
#[cfg(feature = "unary")]
pub mod unary;

pub use limits::Limits;
#[cfg(feature = "unary")]
pub use metadata::{Header, Metadata, MetadataError, ReplyMetadata};
pub use scratch::{Scratch, ScratchError};
pub use status::{Code, ErrorDetail, Status};
#[cfg(feature = "unary")]
pub use timeout::{InvalidTimeout, Timeout};
