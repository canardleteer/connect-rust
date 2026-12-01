use alloc::vec::Vec;
use connectrpc_portable::{
    Header, Limits,
    compression::{CompressionConfig, Encoding},
    transport::{BodyError, BodyRead, TransportError, write_body},
    unary::{
        self, CallError, ClientTransport, GetConfig, GetError, GetLimits, GetTransport, Request,
        RequestError, ResponseReceiver, WireRequest, WireResponse,
    },
};
use h2_net::conn::{Client, Server};
use http_net::OwnedRequestHead;

use crate::{
    Dial, Endpoint, Error, Pool, RequestMethod, Rx, Tx, header_views,
    streaming::{body_write_failed, exchange_head},
};

/// Error preparing to send or writing a unary HTTP/2 response.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum UnaryError {
    /// Generated dispatch could not encode the reply.
    #[error(transparent)]
    Response(#[from] unary::ResponseError),
    /// Writing the response head or body failed.
    #[error(transparent)]
    Transport(#[from] BodyError<Error>),
}

impl Endpoint<Server> {
    /// Wait for an HTTP/2 unary call. Dispatch the returned stream separately
    /// to allow other calls on this connection to progress concurrently.
    pub async fn accept_unary(&self) -> Option<UnaryExchange> {
        let (head, input, output) = self.accept().await?;
        Some(UnaryExchange {
            head,
            input,
            output,
        })
    }
}

/// An accepted HTTP/2 unary exchange occupying one stream slot.
pub struct UnaryExchange {
    head: OwnedRequestHead,
    input: Rx<Server>,
    output: Tx<Server>,
}

impl UnaryExchange {
    /// The incoming request target, available before request preparation.
    pub fn target(&self) -> &str {
        self.head.view().target()
    }

    /// Lend the prepared request and its bare body to generated dispatch, then send its reply.
    ///
    /// The callback may respond to a preparation error without consuming the
    /// request. Drive the exchange under the caller's deadline. Dropping the
    /// exchange releases this stream and keeps the connection available.
    ///
    /// # Errors
    ///
    /// Returns a local reply encoding or stream error.
    pub async fn dispatch<'reply>(
        self,
        limits: &Limits,
        dispatch: impl AsyncFnOnce(
            Result<Request<'_>, RequestError>,
            &mut Rx<Server>,
        ) -> Result<WireResponse<'reply>, unary::ResponseError>,
    ) -> Result<(), UnaryError> {
        self.dispatch_with_compression(limits, CompressionConfig::identity(), dispatch)
            .await
    }

    /// Read and dispatch a unary POST with portable compression.
    pub async fn dispatch_with_compression<'reply>(
        mut self,
        limits: &Limits,
        compression: &CompressionConfig,
        dispatch: impl AsyncFnOnce(
            Result<Request<'_>, RequestError>,
            &mut Rx<Server>,
        ) -> Result<WireResponse<'reply>, unary::ResponseError>,
    ) -> Result<(), UnaryError> {
        let head = self.head.view();
        let fields: Vec<_> = head
            .headers()
            .map(|(name, value)| Header::new(name, value))
            .collect();
        let request = Request::prepare_with_compression(
            head.method_str(),
            head.target(),
            &fields,
            limits,
            compression,
        );
        let coding = request
            .as_ref()
            .map_or(Encoding::IDENTITY, Request::response_encoding);
        let reply =
            dispatch(request, &mut self.input)
                .await?
                .compress(compression, coding, limits)?;
        send_reply(&mut self.output, reply).await
    }

    /// Dispatch a unary POST or a cacheable GET. The GET query is decoded
    /// into `decoded` and the request stream must reach EOF without DATA
    /// bytes before a prepared GET is passed to generated dispatch.
    ///
    /// Drive this future under the caller's deadline, including the wait
    /// for request EOF. Generated dispatch checks `NO_SIDE_EFFECTS`.
    ///
    /// # Errors
    ///
    /// Returns a stream or reply encoding failure.
    pub async fn dispatch_with_get<'reply>(
        self,
        limits: &Limits,
        bounds: GetLimits,
        decoded: &mut [u8],
        dispatch: impl AsyncFnOnce(
            Result<Request<'_>, RequestError>,
            &mut UnaryBody<'_>,
        ) -> Result<WireResponse<'reply>, unary::ResponseError>,
    ) -> Result<(), UnaryError> {
        self.dispatch_with_get_config(limits, GetConfig::identity(bounds), decoded, dispatch)
            .await
    }

    /// Dispatch a unary POST or cacheable GET using the endpoint's compression
    /// configuration. Drive the future under the caller's deadline.
    ///
    /// # Errors
    ///
    /// Returns a stream or reply encoding failure.
    pub async fn dispatch_with_get_config<'reply>(
        mut self,
        limits: &Limits,
        get: GetConfig<'_>,
        decoded: &mut [u8],
        dispatch: impl AsyncFnOnce(
            Result<Request<'_>, RequestError>,
            &mut UnaryBody<'_>,
        ) -> Result<WireResponse<'reply>, unary::ResponseError>,
    ) -> Result<(), UnaryError> {
        let head = self.head.view();
        let fields: Vec<_> = head
            .headers()
            .map(|(name, value)| Header::new(name, value))
            .collect();
        let is_get = head.method_str() == "GET";
        let (prepared, mut input) = if is_get {
            match Request::prepare_get_with_config(head.target(), &fields, limits, get, decoded) {
                Ok((request, bytes)) => {
                    if self
                        .input
                        .read(&mut [0])
                        .await
                        .map_err(BodyError::Transport)?
                        == 0
                    {
                        (Ok(request), UnaryBody::Get(bytes))
                    } else {
                        (Err(GetError::Body.into()), UnaryBody::Get(&[]))
                    }
                }
                Err(error) => (Err(error), UnaryBody::Get(&[])),
            }
        } else {
            (
                Request::prepare_with_compression(
                    head.method_str(),
                    head.target(),
                    &fields,
                    limits,
                    get.compression,
                ),
                UnaryBody::Post(&mut self.input),
            )
        };
        let coding = prepared
            .as_ref()
            .map_or(Encoding::IDENTITY, Request::response_encoding);
        let reply = dispatch(prepared, &mut input).await?;
        let reply = if is_get {
            reply.compress_get(get.compression, coding, limits)?
        } else {
            reply.compress(get.compression, coding, limits)?
        };
        send_reply(&mut self.output, reply).await
    }
}

/// The request message source supplied by [`UnaryExchange::dispatch_with_get`].
#[non_exhaustive]
pub enum UnaryBody<'a> {
    /// Read a bare unary POST from the HTTP/2 stream.
    Post(&'a mut Rx<Server>),
    /// The already decoded bytes of a GET query message.
    Get(&'a [u8]),
}

impl BodyRead for UnaryBody<'_> {
    type Error = Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Error>> {
        match self {
            Self::Post(body) => body.read(output).await,
            Self::Get(bytes) => {
                let count = output.len().min(bytes.len());
                let (chunk, rest) = bytes.split_at(count);
                output[..count].copy_from_slice(chunk);
                *bytes = rest;
                Ok(count)
            }
        }
    }
}

async fn send_reply(output: &mut Tx<Server>, reply: WireResponse<'_>) -> Result<(), UnaryError> {
    output
        .write_head(reply.status, reply.headers())
        .map_err(BodyError::Transport)?;
    write_body(output, reply.wire_body()).await?;
    Ok(())
}

impl ClientTransport for Dial {
    type Error = Error;

    async fn exchange(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path, request.headers())
            .map_err(BodyError::Transport)?;
        exchange(stream, Some(request.body), response).await
    }
}

impl GetTransport for Dial {
    async fn exchange_get(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Get, request.path, request.headers())
            .map_err(BodyError::Transport)?;
        exchange(stream, None, response).await
    }
}

impl<const N: usize> ClientTransport for &Pool<N> {
    type Error = Error;

    async fn exchange(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path, request.headers())
            .map_err(BodyError::Transport)?;
        exchange(stream, Some(request.body), response).await
    }
}

impl<const N: usize> GetTransport for &Pool<N> {
    async fn exchange_get(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Get, request.path, request.headers())
            .map_err(BodyError::Transport)?;
        exchange(stream, None, response).await
    }
}

pub(crate) async fn exchange(
    (mut send, mut receive): (Tx<Client>, Rx<Client>),
    body: Option<&[u8]>,
    response: &mut ResponseReceiver<'_, '_>,
) -> Result<(), CallError<Error>> {
    let head = async { receive.take_head().await.map_err(BodyError::Transport) };
    let (status, fields) = if let Some(body) = body {
        exchange_head(write_body(&mut send, body), head, body_write_failed).await?
    } else {
        head.await?
    };
    drop(send);
    response.set_head(status, &header_views(&fields))?;
    response.read(&mut receive).await
}
