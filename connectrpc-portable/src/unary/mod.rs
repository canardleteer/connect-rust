//! Transport-neutral unary Connect POSTs.

mod client;
mod server;

#[cfg(feature = "json")]
pub use crate::codec::JsonError;
pub use crate::{
    codec::{Codec, Decoded},
    protocol::{CallOptions, Method, ProtocolError},
};
pub use client::{
    CallError, Client, ClientBuffers, ClientTransport, RemoteError, Reply, ResponseReceiver,
    WireRequest,
};
pub use server::{Request, RequestError, Response, ResponseError, WireResponse};
