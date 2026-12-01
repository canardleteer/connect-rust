//! Transport-neutral Connect RPC for targets with `core` and `alloc`.
//!
//! Firmware supplies the global allocator used by Buffa and Connect error
//! JSON. The `json` Cargo feature controls ProtoJSON for RPC messages.
#![no_std]
#![deny(unsafe_code)]

extern crate alloc;

pub mod binary;
#[cfg(any(feature = "unary", feature = "streaming"))]
mod codec;
pub mod connection;
#[cfg(any(feature = "unary", feature = "streaming"))]
mod context;
#[cfg(feature = "grpc-status")]
pub mod grpc_status;
#[cfg(feature = "grpc-web")]
pub mod grpc_web;
#[cfg(any(feature = "unary", feature = "streaming"))]
mod interceptor;
mod limits;
#[cfg(any(feature = "unary", feature = "streaming"))]
mod metadata;
#[cfg(any(feature = "unary", feature = "streaming"))]
mod protocol;
mod registry;
mod scratch;
mod status;
#[cfg(feature = "streaming")]
pub mod streaming;
#[cfg(any(feature = "unary", feature = "streaming"))]
mod timeout;
#[cfg(any(feature = "unary", feature = "streaming"))]
pub mod transport;
#[cfg(feature = "unary")]
pub mod unary;

#[cfg(any(feature = "unary", feature = "streaming"))]
pub use context::RequestContext;
#[cfg(any(feature = "unary", feature = "streaming"))]
pub use interceptor::MiddlewareError;
pub use limits::Limits;
#[cfg(any(feature = "unary", feature = "streaming"))]
pub use metadata::{Header, Metadata, MetadataError, ReplyMetadata};
#[cfg(any(feature = "unary", feature = "streaming"))]
pub use protocol::{IdempotencyLevel, StreamType};
pub use registry::{RegistrationError, Registry};
pub use scratch::{Scratch, ScratchError};
#[cfg(any(feature = "unary", feature = "streaming"))]
pub use status::DetailError;
pub use status::{Code, ErrorDetail, Status};
#[cfg(any(feature = "unary", feature = "streaming"))]
pub use timeout::{DeadlinePolicy, InvalidTimeout, Timeout};
#[cfg(any(feature = "unary", feature = "streaming"))]
pub mod compression;
