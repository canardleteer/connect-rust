//! HTTP/1.1 Connect calls on caller-supplied read and write halves.
//!
//! Give each call its own connection and header scratch slice. The client applies
//! one absolute deadline to all I/O. A server drives accept and dispatch under
//! its own deadlines, then half-closes and retires the connection.
//! Message storage and limits belong to the generated Connect client and server.
//! Enable the `unary` feature for fixed-length unary exchanges.
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

mod client;
mod server;

use alloc::string::ToString;
use core::future::Future;

use connectrpc_portable::{Header, Timeout, transport::TransportError};
use edge_http::{BodyType, io::Body};
use embedded_io_async::{ErrorType, Read, Write};

pub use client::{Client, Receive, Send};
#[cfg(feature = "grpc-web")]
pub use client::{GrpcWebClient, GrpcWebReceive};
pub use edge_http::io::Error;
pub use server::{RequestBody, ResponseBody, Server, accept, accept_with_compression};
#[cfg(feature = "unary")]
pub use server::{
    UnaryBody, UnaryError, accept_unary, accept_unary_with_compression, accept_unary_with_get,
};
#[cfg(feature = "grpc-web")]
pub use server::{accept_grpc_web, accept_grpc_web_with_compression};

const FIELDS: usize = 64;
const MAX_CHUNK: usize = 16 * 1024;

/// A caller-provided clock. Compute one absolute deadline for the whole call.
/// Implementations may impose a local limit when the peer specifies none.
pub trait Timer {
    /// An absolute deadline in the caller's clock domain.
    type Deadline: Copy;
    /// Translate a Connect timeout once, at open.
    fn deadline(&self, timeout: Option<Timeout>) -> Self::Deadline;
    /// Drive work until it completes or the deadline elapses.
    fn until<F: Future>(
        &self,
        deadline: Self::Deadline,
        work: F,
    ) -> impl Future<Output = Result<F::Output, Elapsed>>;
}

/// The caller's absolute deadline elapsed.
#[derive(Debug, Clone, Copy)]
pub struct Elapsed;

fn wire<E>(error: Error<E>) -> TransportError<Error<E>> {
    match error {
        Error::IncompleteBody | Error::IncompleteHeaders | Error::ConnectionClosed => {
            TransportError::Truncated
        }
        other => TransportError::Io(other),
    }
}

// Resolve framing before handing a validated type to edge-http. Ambiguous
// lengths and unsupported transfer codings cannot delimit a single exchange.
fn framing<'a, E>(
    fields: impl IntoIterator<Item = Header<'a>>,
    default: BodyType,
) -> Result<BodyType, Error<E>> {
    let mut kind = None;
    for field in fields {
        let value = if field.name.eq_ignore_ascii_case("transfer-encoding") {
            if !field.value.eq_ignore_ascii_case(b"chunked") {
                return Err(Error::InvalidHeaders);
            }
            BodyType::Chunked
        } else if field.name.eq_ignore_ascii_case("content-length") {
            let n = core::str::from_utf8(field.value).map_err(|_| Error::InvalidHeaders)?;
            if !n.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::InvalidHeaders);
            }
            BodyType::ContentLen(n.parse().map_err(|_| Error::InvalidHeaders)?)
        } else {
            continue;
        };
        if kind.replace(value).is_some() {
            return Err(Error::InvalidHeaders);
        }
    }
    Ok(kind.unwrap_or(default))
}

async fn fields<'a, W: Write>(
    writer: &mut W,
    headers: impl Iterator<Item = Header<'a>>,
    length: Option<u64>,
) -> Result<(), W::Error> {
    for field in headers {
        writer.write_all(field.name.as_bytes()).await?;
        writer.write_all(b": ").await?;
        writer.write_all(field.value).await?;
        writer.write_all(b"\r\n").await?;
    }
    match length {
        Some(length) => {
            writer.write_all(b"content-length: ").await?;
            writer.write_all(length.to_string().as_bytes()).await?;
            writer.write_all(b"\r\n").await?;
        }
        None => writer.write_all(b"transfer-encoding: chunked\r\n").await?,
    }
    writer.write_all(b"connection: close\r\n\r\n").await
}

// edge-http also accepts a socket EOF between chunks. Require the HTTP zero
// chunk, or all declared bytes for a fixed-length body, before reporting EOF.
struct Tracked<R> {
    io: R,
    eof: bool,
}

impl<R: ErrorType> ErrorType for Tracked<R> {
    type Error = R::Error;
}

impl<R: Read> Read for Tracked<R> {
    async fn read(&mut self, out: &mut [u8]) -> Result<usize, R::Error> {
        let count = self.io.read(out).await?;
        self.eof |= count == 0 && !out.is_empty();
        Ok(count)
    }
}

struct Input<'a, R> {
    body: Body<'a, Tracked<R>>,
    framed: bool,
}

impl<'a, R: Read> Input<'a, R> {
    fn new(kind: BodyType, buf: &'a mut [u8], len: usize, io: R) -> Result<Self, Error<R::Error>> {
        if buf.is_empty() && matches!(kind, BodyType::Chunked) {
            return Err(Error::TooLongHeaders);
        }
        Ok(Self {
            body: Body::new(kind, buf, len, Tracked { io, eof: false }),
            framed: !matches!(kind, BodyType::Raw),
        })
    }

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, Error<R::Error>> {
        let n = self.body.read(output).await?;
        if self.framed && self.body.as_raw_reader().eof {
            return Err(Error::IncompleteBody);
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests;
