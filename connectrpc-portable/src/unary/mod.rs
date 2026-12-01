//! Transport-neutral unary Connect calls, with explicit cacheable GET support.

mod client;
mod get;
mod server;

#[cfg(feature = "json")]
pub use crate::codec::JsonError;
pub use crate::{
    codec::{Codec, Decoded},
    protocol::{CallOptions, Method, ProtocolError, Response},
};
pub use client::GetTransport;
pub use client::{
    CallError, Client, ClientBuffers, ClientTransport, RemoteError, Reply, ResponseReceiver,
    WireRequest,
};
pub use get::{GetConfig, GetError, GetLimits};
pub use server::{InterceptedResponse, Interceptor};
pub use server::{Payload, PreparedReply, Request, RequestError, ResponseError, WireResponse};
