use alloc::{
    string::{String, ToString},
    vec::Vec,
};
use core::{future::poll_fn, pin::pin, str, task::Poll, time::Duration};

use connectrpc_portable::{
    Code, Header, Limits, Metadata, MetadataError, Status, Timeout,
    streaming::{
        CallError, EndStream, ProtocolError, Request, ResponseHead, ResponseTransport,
        UploadRequest, WireResponseHead,
        bidirectional::{ClientTransport, ResetStream, ResponseBody},
    },
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};
use h2_net::conn::{Client, Server};
use http_net::OwnedRequestHead;
use percent_encoding::{AsciiSet, CONTROLS, percent_decode, utf8_percent_encode};

use crate::{Endpoint, Error, Fields, Rx, Tx, header_views, wake, watch};

mod detail;
mod streaming;
pub use streaming::GrpcStreamingExchange;

const MEDIA: Header<'static> = Header::new("content-type", b"application/grpc");
const CONNECT_PROTO: &[u8] = b"application/connect+proto";
const STATUS: &str = "grpc-status";
const MESSAGE: &str = "grpc-message";
const DETAILS: &str = "grpc-status-details-bin";
const TIMEOUT: &str = "grpc-timeout";
const MESSAGE_ESCAPE: &AsciiSet = &CONTROLS.add(b'%');
const CODES: [Code; 16] = [
    Code::Canceled,
    Code::Unknown,
    Code::InvalidArgument,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::ResourceExhausted,
    Code::FailedPrecondition,
    Code::Aborted,
    Code::OutOfRange,
    Code::Unimplemented,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
];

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
    let mut found = fields
        .iter()
        .filter(|field| field.name.eq_ignore_ascii_case(name));
    let value = found.next().map(|field| field.value);
    if found.next().is_some() {
        return Err(if name == STATUS || name == MESSAGE || name == DETAILS {
            GrpcError::Status
        } else {
            GrpcError::Headers
        });
    }
    Ok(value)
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
    for name in ["grpc-encoding", "content-encoding"] {
        if single(fields, name)?.is_some_and(|value| !value.eq_ignore_ascii_case(b"identity")) {
            return Err(GrpcError::Encoding);
        }
    }
    Ok(())
}

fn reserved(name: &str) -> bool {
    ["grpc-", "connect-", "trailer-"].into_iter().any(|prefix| {
        name.get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    }) || [
        "content-type",
        "content-length",
        "content-encoding",
        "accept-encoding",
        "connection",
        "keep-alive",
        "proxy-connection",
        "host",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ]
    .into_iter()
    .any(|field| field.eq_ignore_ascii_case(name))
}

fn metadata(fields: &[Header<'_>], terminal: bool) -> Result<Metadata, ProtocolError> {
    let mut metadata = Metadata::default();
    for &Header { name, value } in fields {
        if !reserved(name) || (terminal && name == DETAILS) {
            let value = str::from_utf8(value).map_err(|_| MetadataError::Invalid)?;
            metadata.append(name, value)?;
        }
    }
    Ok(metadata)
}

fn timeout(value: &[u8]) -> Result<Timeout, GrpcError> {
    let (unit, digits) = value.split_last().ok_or(GrpcError::Timeout)?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return Err(GrpcError::Timeout);
    }
    let count = digits
        .iter()
        .fold(0u64, |value, digit| value * 10 + u64::from(digit - b'0'));
    let duration = match unit {
        b'H' => Duration::from_secs(count * 3600),
        b'M' => Duration::from_secs(count * 60),
        b'S' => Duration::from_secs(count),
        b'm' => Duration::from_millis(count),
        b'u' => Duration::from_micros(count),
        b'n' => Duration::from_nanos(count),
        _ => return Err(GrpcError::Timeout),
    };
    duration.try_into().map_err(|_| GrpcError::Timeout)
}

fn format_timeout(timeout: Timeout) -> String {
    let ms = timeout.duration().as_millis();
    if ms <= 99_999_999 {
        alloc::format!("{ms}m")
    } else {
        alloc::format!("{}S", ms.div_ceil(1000))
    }
}

fn decode_status(fields: &[Header<'_>], limits: &Limits) -> Result<EndStream, CallError<Error>> {
    let number = single(fields, STATUS)
        .map_err(invalid)?
        .and_then(|value| str::from_utf8(value).ok())
        .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or_else(|| invalid(GrpcError::Status))?;
    let message = single(fields, MESSAGE).map_err(invalid)?;
    let details = single(fields, DETAILS).map_err(invalid)?;
    if number == 0 && details.is_some() {
        return Err(invalid(GrpcError::Status));
    }
    let mut error = number.checked_sub(1).map(|index| {
        let mut status = Status::new(CODES.get(index as usize).copied().unwrap_or(Code::Unknown));
        status.message =
            message.map(|value| percent_decode(value).decode_utf8_lossy().into_owned());
        status
    });
    if let (Some(status), Some(details)) = (&mut error, details) {
        status.details = detail::parse(details, limits)?;
    }
    Ok(EndStream {
        error,
        metadata: metadata(fields, true)?,
    })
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
            .chain(
                metadata
                    .filter(|field| !reserved(field.name))
                    .map(|field| Header::new(field.name, field.value)),
            );
        let (send, receive) = self
            .endpoint
            .open_stream(&self.authority, path, fields)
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
        decode_status(&views, limits)
    }
}

impl ResponseBody for GrpcRx {
    async fn receive_head(&mut self, head: &mut ResponseHead<'_>) -> Result<(), CallError<Error>> {
        let (status, metadata) = self.read_grpc_head(head.limits()).await?;
        Ok(head.accept_with_http_trailers(status, metadata)?)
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
        let head = self.head.view();
        let (fields, wire_timeout) = request_fields(&self.head, limits)?;
        Request::prepare_with_http_trailers(
            head.method_str(),
            head.target(),
            metadata(&fields, false)?,
            wire_timeout,
            limits,
        )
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
        .and_then(|value| value.map(timeout).transpose())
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
            .chain(metadata.filter(|field| !reserved(field.name)))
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
        let number = end.error.as_ref().map_or(0, |error| {
            CODES
                .iter()
                .position(|&code| code == error.code)
                .unwrap_or(1)
                + 1
        });
        let number_text = number.to_string();
        let message = end
            .error
            .as_ref()
            .and_then(|status| status.message.as_deref());
        if message.is_some_and(|value| value.len() > limits.max_header_bytes) {
            return Err(ProtocolError::from(MetadataError::Limit).into());
        }
        let message = message.map(|value| utf8_percent_encode(value, MESSAGE_ESCAPE).to_string());
        let explicit_details = end.metadata.iter().filter(|field| field.name == DETAILS);
        let mut explicit_details = explicit_details.map(|field| field.value);
        let explicit = explicit_details.next();
        if explicit_details.next().is_some() || (end.error.is_none() && explicit.is_some()) {
            return Err(invalid(GrpcError::Status));
        }
        let details = match (&end.error, explicit) {
            (_, Some(value)) => {
                detail::validate(value, limits)?;
                None
            }
            (Some(status), None) => detail::encode(status, number as i32, limits)?,
            _ => None,
        };
        let metadata = end
            .metadata
            .iter()
            .filter(|field| !reserved(field.name) || field.name == DETAILS);
        let fields: Vec<_> = (!self.started)
            .then_some(MEDIA)
            .into_iter()
            .chain([Header::new(STATUS, number_text.as_bytes())])
            .chain(
                message
                    .as_ref()
                    .map(|text| Header::new(MESSAGE, text.as_bytes())),
            )
            .chain(
                details
                    .as_ref()
                    .map(|value| Header::new(DETAILS, value.as_bytes())),
            )
            .chain(metadata)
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
