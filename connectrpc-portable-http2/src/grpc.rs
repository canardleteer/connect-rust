use alloc::{
    string::{String, ToString},
    vec::Vec,
};
use core::{future::poll_fn, pin::pin, str, task::Poll};

use connectrpc_portable::{
    Code, Header, Limits, Metadata, MetadataError, Status, Timeout,
    compression::{CompressionConfig, Encoding, grpc_header},
    grpc_status::{self, StatusError, TIMEOUT, format_timeout, metadata, reserved},
    streaming::{
        CallError, EndStream, ProtocolError, Request, ResponseHead, ResponseTransport,
        UploadRequest, WireResponseHead,
        bidirectional::{ClientTransport, ResetStream, ResponseBody},
    },
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};
use h2_net::conn::{Client, Server};
use http_net::OwnedRequestHead;

use crate::{Endpoint, Error, Fields, RequestMethod, Rx, Tx, header_views, wake, watch};

mod streaming;
pub use streaming::GrpcStreamingExchange;

const MEDIA: Header<'static> = Header::new("content-type", b"application/grpc");
const CONNECT_PROTO: &[u8] = b"application/connect+proto";
/// Invalid fields in a native gRPC exchange.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum GrpcError {
    /// The head did not describe an uncompressed protobuf gRPC call.
    #[error("invalid native gRPC headers")]
    Headers,
    /// The peer did not advertise the gRPC media type.
    #[error("expected the native gRPC media type")]
    Media,
    /// The peer selected an unsupported message encoding.
    #[error("unsupported gRPC message encoding")]
    Encoding,
    /// The timeout did not fit the adapter's portable timeout representation.
    #[error("invalid gRPC timeout")]
    Timeout,
    /// The peer omitted or malformed its terminal status.
    #[error("missing or invalid gRPC status")]
    Status,
    /// A unary exchange had a missing or extra message.
    #[cfg(feature = "unary")]
    #[error("unary gRPC requires exactly one message")]
    MessageCount,
    /// A unary gRPC message frame was malformed.
    #[cfg(feature = "unary")]
    #[error("invalid gRPC message frame")]
    MessageFrame,
}

fn invalid(error: GrpcError) -> CallError<Error> {
    BodyError::Transport(TransportError::Io(error.into())).into()
}

fn single<'a>(fields: &[Header<'a>], name: &str) -> Result<Option<&'a [u8]>, GrpcError> {
    grpc_status::single(fields, name).map_err(|()| GrpcError::Headers)
}

fn status_error(error: StatusError) -> CallError<Error> {
    match error {
        StatusError::Invalid => invalid(GrpcError::Status),
        StatusError::Protocol(error) => error.into(),
    }
}

fn check_head(fields: &[Header<'_>]) -> Result<(), GrpcError> {
    let media = single(fields, "content-type")?
        .and_then(|value| str::from_utf8(value).ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default()
        .trim();
    if !media.eq_ignore_ascii_case("application/grpc")
        && !media.eq_ignore_ascii_case("application/grpc+proto")
    {
        return Err(
            if media
                .get(..17)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("application/grpc+"))
            {
                GrpcError::Headers
            } else {
                GrpcError::Media
            },
        );
    }
    if single(fields, "content-encoding")?
        .is_some_and(|value| !value.eq_ignore_ascii_case(b"identity"))
    {
        return Err(GrpcError::Encoding);
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct InboundTrailers {
    pub(crate) head_ended: bool,
    pub(crate) fields: Option<Fields>,
}

/// Client for native gRPC calls over a caller-driven HTTP/2 connection.
pub struct GrpcDial {
    /// Shared endpoint for the caller's cleartext socket driver.
    pub endpoint: Endpoint<Client>,
    /// The HTTP authority placed on each request.
    pub authority: String,
}

impl GrpcDial {
    /// Start a native gRPC client with the portable HTTP/2 bounds.
    pub fn new(authority: String) -> Self {
        Self {
            endpoint: Endpoint::client(),
            authority,
        }
    }

    fn open_call<'a>(
        &self,
        path: &str,
        timeout: Option<Timeout>,
        metadata: impl Iterator<Item = Header<'a>>,
    ) -> Result<(Tx<Client>, GrpcRx), BodyError<Error>> {
        let time = timeout.map(format_timeout);
        let fields = [MEDIA, Header::new("te", b"trailers")]
            .into_iter()
            .chain(
                time.as_ref()
                    .map(|time| Header::new(TIMEOUT, time.as_bytes())),
            )
            .chain(metadata.filter_map(|field| {
                grpc_header(field).or_else(|| (!reserved(field.name)).then_some(field))
            }));
        let (send, receive) = self
            .endpoint
            .open_stream(&self.authority, RequestMethod::Post, path, fields)
            .map_err(BodyError::Transport)?;
        receive
            .endpoint
            .state
            .borrow_mut()
            .slot(receive.id)
            .map_err(BodyError::Transport)?
            .grpc = Some(InboundTrailers::default());
        Ok((
            send,
            GrpcRx {
                receive,
                trailers_only: None,
                encoding: None,
            },
        ))
    }
}

impl ClientTransport for GrpcDial {
    type Error = Error;
    type Send<'a> = Tx<Client>;
    type Receive<'a> = GrpcRx;

    async fn open(
        &self,
        request: UploadRequest<'_>,
    ) -> Result<(Tx<Client>, GrpcRx), CallError<Error>> {
        if !request
            .headers()
            .any(|field| field.name == "content-type" && field.value == CONNECT_PROTO)
        {
            return Err(ProtocolError::UnexpectedCodec.into());
        }
        Ok(self.open_call(request.path(), request.timeout(), request.headers())?)
    }
}

/// Receive half of a native gRPC client call.
pub struct GrpcRx {
    receive: Rx<Client>,
    trailers_only: Option<Fields>,
    encoding: Option<String>,
}

impl BodyRead for GrpcRx {
    type Error = Error;
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Error>> {
        self.receive.read(output).await
    }

    async fn read_response_trailers(
        &mut self,
        limits: &Limits,
    ) -> Result<EndStream, CallError<Error>> {
        self.read_grpc_trailers(limits).await
    }
}

impl ResetStream for GrpcRx {
    fn reset(&mut self) {
        self.receive.reset();
    }
}

impl GrpcRx {
    async fn read_grpc_head(
        &mut self,
        limits: &Limits,
    ) -> Result<(u16, Metadata), CallError<Error>> {
        let (http_status, fields) = self
            .receive
            .take_head()
            .await
            .map_err(BodyError::Transport)?;
        let views = header_views(&fields);
        limits
            .check_headers(views.iter().copied())
            .map_err(ProtocolError::from)?;
        if http_status == 200 {
            check_head(&views).map_err(invalid)?;
            self.encoding = single(&views, "grpc-encoding")
                .map_err(invalid)?
                .map(|value| str::from_utf8(value).map(String::from))
                .transpose()
                .map_err(|_| invalid(GrpcError::Headers))?;
        }
        let trailers_only = self
            .receive
            .endpoint
            .state
            .borrow_mut()
            .slot(self.receive.id)
            .map_err(BodyError::Transport)?
            .grpc
            .as_ref()
            .is_some_and(|trailers| trailers.head_ended);
        if trailers_only && http_status == 200 {
            self.trailers_only = Some(fields);
            Ok((http_status, Metadata::default()))
        } else {
            Ok((http_status, metadata(&views, false)?))
        }
    }

    async fn read_grpc_trailers(&mut self, limits: &Limits) -> Result<EndStream, CallError<Error>> {
        let fields = if let Some(fields) = self.trailers_only.take() {
            fields
        } else {
            self.receive
                .endpoint
                .state
                .borrow_mut()
                .slot(self.receive.id)
                .map_err(BodyError::Transport)?
                .grpc
                .as_mut()
                .and_then(|trailers| trailers.fields.take())
                .ok_or_else(|| invalid(GrpcError::Status))?
        };
        let views = header_views(&fields);
        limits
            .check_headers(views.iter().copied())
            .map_err(ProtocolError::from)?;
        grpc_status::decode_status(&views, limits).map_err(status_error)
    }
}

impl ResponseBody for GrpcRx {
    async fn receive_head(&mut self, head: &mut ResponseHead<'_>) -> Result<(), CallError<Error>> {
        let (status, metadata) = self.read_grpc_head(head.limits()).await?;
        Ok(head.accept_with_grpc_encoding(status, metadata, self.encoding.as_deref())?)
    }

    fn uses_http_trailers(&self) -> bool {
        true
    }

    async fn receive_http_trailers(
        &mut self,
        limits: &Limits,
    ) -> Result<EndStream, CallError<Error>> {
        self.read_response_trailers(limits).await
    }
}

impl Endpoint<Server> {
    /// Accept the next request for native gRPC dispatch.
    /// Validate its media and headers with [`GrpcExchange::request`].
    pub async fn accept_grpc(&self) -> Option<GrpcExchange> {
        let (head, input, output) = self.accept().await?;
        Some(GrpcExchange {
            head,
            input,
            output: GrpcTx {
                output,
                started: false,
            },
        })
    }
}

/// One accepted native gRPC request occupying an HTTP/2 stream.
pub struct GrpcExchange {
    head: OwnedRequestHead,
    input: Rx<Server>,
    output: GrpcTx,
}

impl GrpcExchange {
    /// Incoming request target for routing before validation.
    pub fn target(&self) -> &str {
        self.head.view().target()
    }

    /// Validate the wire request head for generated protobuf dispatch.
    ///
    /// # Errors
    /// Returns invalid headers, unsupported framing, or a metadata budget failure.
    pub fn request<'a>(&self, limits: &'a Limits) -> Result<Request<'a>, CallError<Error>> {
        self.request_with_compression(limits, CompressionConfig::identity())
    }

    /// Validate a native gRPC request with portable compression.
    pub fn request_with_compression<'a>(
        &self,
        limits: &'a Limits,
        compression: &'a CompressionConfig,
    ) -> Result<Request<'a>, CallError<Error>> {
        let head = self.head.view();
        let (fields, wire_timeout) = request_fields(&self.head, limits)?;
        let (decode, encode) = negotiate_compression(compression, &fields)?;
        Request::prepare_with_http_trailers(
            head.method_str(),
            head.target(),
            metadata(&fields, false)?,
            wire_timeout,
            limits,
        )
        .map(|request| request.with_framed_compression(decode, encode, compression))
        .map_err(|_| invalid(GrpcError::Headers))
    }

    /// Run a handler until it finishes or the stream is reset or disconnected.
    ///
    /// Returns `None` on cancellation, dropping the handler and its resources
    /// even if it is waiting on application state. A request half-close leaves
    /// the handler running. Other streams on the connection are unaffected.
    pub async fn until_canceled<T>(self, dispatch: impl AsyncFnOnce(Self) -> T) -> Option<T> {
        let endpoint = self.input.endpoint.clone();
        let id = self.input.id;
        let mut work = pin!(dispatch(self));
        poll_fn(|cx| {
            {
                let mut state = endpoint.state.borrow_mut();
                if state.ended {
                    return Poll::Ready(None);
                }
                match state.slot(id) {
                    Ok(slot) if slot.error.is_none() => watch(&mut slot.canceled, cx),
                    _ => return Poll::Ready(None),
                }
            }
            work.as_mut().poll(cx).map(Some)
        })
        .await
    }

    /// Take the independent request reader and native gRPC response writer.
    pub fn into_bodies(self) -> (Rx<Server>, GrpcTx) {
        (self.input, self.output)
    }

    /// Reject a failed request preparation without invoking the service.
    ///
    /// # Errors
    /// Returns a failure sending the terminal response.
    pub async fn reject_request(
        mut self,
        error: CallError<Error>,
        limits: &Limits,
    ) -> Result<(), CallError<Error>> {
        let code = match &error {
            CallError::Body(BodyError::Transport(TransportError::Io(Error::Grpc(
                GrpcError::Media,
            )))) => {
                return self.output.end_grpc(415, &[]);
            }
            CallError::Body(BodyError::Transport(TransportError::Io(Error::Grpc(
                GrpcError::Headers | GrpcError::Encoding,
            )))) => Code::Unimplemented,
            CallError::Protocol(ProtocolError::Metadata(MetadataError::Limit)) => {
                Code::ResourceExhausted
            }
            _ => Code::InvalidArgument,
        };
        let mut status = Status::new(code);
        status.message = Some(error.to_string());
        self.output
            .finish_http_trailers(
                &EndStream {
                    error: Some(status),
                    ..EndStream::default()
                },
                limits,
            )
            .await
    }
}

fn negotiate_compression(
    compression: &CompressionConfig,
    fields: &[Header<'_>],
) -> Result<(Encoding, Encoding), CallError<Error>> {
    compression
        .prepare(fields, "grpc-encoding", "grpc-accept-encoding")
        .map_err(|error| {
            if error == ProtocolError::Encoding {
                invalid(GrpcError::Encoding)
            } else {
                error.into()
            }
        })
}

fn request_fields<'a>(
    head: &'a OwnedRequestHead,
    limits: &Limits,
) -> Result<(Vec<Header<'a>>, Option<Timeout>), CallError<Error>> {
    let fields: Vec<_> = head
        .view()
        .headers()
        .map(|(name, value)| Header::new(name, value))
        .collect();
    limits
        .check_headers(fields.iter().copied())
        .map_err(ProtocolError::from)?;
    check_head(&fields).map_err(invalid)?;
    let wire_timeout = single(&fields, TIMEOUT)
        .and_then(|value| {
            value
                .map(grpc_status::timeout)
                .transpose()
                .map_err(|()| GrpcError::Timeout)
        })
        .map_err(invalid)?;
    Ok((fields, wire_timeout))
}

#[cfg(feature = "unary")]
mod unary;
#[cfg(feature = "unary")]
pub use unary::GrpcUnaryError;

/// Write half of a native gRPC server call.
pub struct GrpcTx {
    output: Tx<Server>,
    started: bool,
}

impl GrpcTx {
    fn end_grpc(
        &mut self,
        http_status: u16,
        fields: &[(&str, &[u8])],
    ) -> Result<(), CallError<Error>> {
        let mut state = self.output.endpoint.state.borrow_mut();
        let id = self.output.id;
        state
            .slot(id)
            .and_then(|slot| slot.error())
            .map_err(BodyError::Transport)?;
        let result = if self.started {
            state.engine.send_trailers(id, fields)
        } else {
            state.engine.send_headers(id, http_status, fields, true)
        };
        result.map_err(|error| BodyError::Transport(TransportError::Io(error.into())))?;
        state.slot(id).map_err(BodyError::Transport)?.outbound_end = true;
        wake(&mut state.driver);
        Ok(())
    }

    fn start_grpc<'a>(
        &mut self,
        status: u16,
        metadata: impl Iterator<Item = Header<'a>>,
        limits: &Limits,
    ) -> Result<(), TransportError<Error>> {
        let fields: Vec<_> = core::iter::once(MEDIA)
            .chain(metadata.filter_map(|field| {
                grpc_header(field).or_else(|| (!reserved(field.name)).then_some(field))
            }))
            .collect();
        limits
            .check_headers(fields.iter().copied())
            .map_err(|_| TransportError::Io(GrpcError::Headers.into()))?;
        self.output.write_head(status, fields.into_iter())?;
        self.started = true;
        Ok(())
    }
}

impl BodyWrite for GrpcTx {
    type Error = Error;
    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Error>> {
        self.output.write(input).await
    }

    async fn finish(&mut self) -> Result<(), TransportError<Error>> {
        Err(TransportError::Io(GrpcError::Status.into()))
    }
}

impl ResponseTransport for GrpcTx {
    fn uses_http_trailers(&self) -> bool {
        true
    }

    async fn start_response(
        &mut self,
        head: WireResponseHead<'_>,
    ) -> Result<(), TransportError<Error>> {
        self.start_grpc(head.status, head.headers(), head.limits())
    }

    async fn finish_http_trailers(
        &mut self,
        end: &EndStream,
        limits: &Limits,
    ) -> Result<(), CallError<Error>> {
        let terminal = grpc_status::encode_status(end, limits).map_err(status_error)?;
        let fields: Vec<_> = (!self.started)
            .then_some(MEDIA)
            .into_iter()
            .chain(terminal.iter())
            .collect();
        limits
            .check_headers(fields.iter().copied())
            .map_err(ProtocolError::from)?;
        let fields: Vec<_> = fields
            .iter()
            .map(|field| (field.name, field.value))
            .collect();
        self.end_grpc(200, &fields)
    }
}
