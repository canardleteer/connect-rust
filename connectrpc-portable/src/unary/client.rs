use alloc::{boxed::Box, string::ToString};

use buffa::{HasMessageView, Message, SizeCache};

#[cfg(feature = "json")]
use super::JsonError;
use super::{CallOptions, Codec, Decoded, GetError, GetLimits, Method, ProtocolError, get};
use crate::{
    Code, Header, Limits, MetadataError, ReplyMetadata, Status, Timeout, binary,
    compression::{CompressionConfig, CompressionError, Encoding, IDENTITY},
    metadata::{reserved, strip_prefix, validate_custom},
    protocol::{JSON, check_path, has_media, header},
    transport::{BodyError, BodyRead},
};

/// Caller-provided storage for a unary client call.
pub struct ClientBuffers<'a, 'receive> {
    /// Storage for the encoded request.
    pub send: &'a mut [u8],
    /// Contiguous storage borrowed by the response view.
    pub receive: &'receive mut [u8],
    /// A reusable protobuf sizing cache.
    pub size_cache: &'a mut SizeCache,
}

/// An encoded unary HTTP request for the adapter to send.
pub struct WireRequest<'a> {
    /// Request target relative to the adapter's authority.
    pub path: &'a str,
    /// The complete bare request body.
    pub body: &'a [u8],
    /// Time budget for the adapter to enforce.
    pub timeout: Option<Timeout>,
    codec: Codec,
    timeout_text: Option<&'a str>,
    metadata: &'a [Header<'a>],
    is_get: bool,
    pub(crate) encoding: Encoding,
    pub(crate) compression: &'a CompressionConfig,
}

impl WireRequest<'_> {
    /// Codec of the encoded request message.
    pub const fn codec(&self) -> Codec {
        self.codec
    }

    /// Compression selected for the outgoing request.
    pub const fn encoding(&self) -> Encoding {
        self.encoding
    }

    /// Codecs accepted in the response.
    pub fn accept_encoding(&self) -> &str {
        self.compression.accept_encoding()
    }

    /// All Connect headers, including compression negotiation.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        [
            (!self.is_get)
                .then(|| Header::new("content-type", self.codec.content_type().as_bytes())),
            Some(Header::new(
                "accept-encoding",
                self.accept_encoding().as_bytes(),
            )),
            self.encoding
                .name()
                .map(|name| Header::new("content-encoding", name.as_bytes())),
            (!self.is_get).then_some(Header::new("connect-protocol-version", b"1")),
        ]
        .into_iter()
        .flatten()
        .chain(
            self.timeout_text
                .map(|value| Header::new("connect-timeout-ms", value.as_bytes())),
        )
        .chain(self.metadata.iter().copied())
    }
}

impl<'a> WireRequest<'a> {
    fn prepare(
        path: &'a str,
        options: CallOptions<'a>,
        timeout_text: Option<&'a str>,
        limits: &Limits,
        is_get: bool,
    ) -> Result<Self, ProtocolError> {
        check_path(path)?;
        let request = Self {
            path,
            body: &[],
            timeout: options.timeout,
            codec: options.codec,
            timeout_text,
            metadata: options.headers,
            is_get,
            encoding: Encoding::IDENTITY,
            compression: &IDENTITY,
        };
        limits.check_headers(request.headers())?;
        for field in options.headers {
            validate_custom(*field)?;
        }
        Ok(request)
    }
}

/// Executes a complete Connect unary exchange with adapter-owned I/O.
///
/// Apply the request timeout across the exchange. If the exchange is dropped
/// or a body cannot be consumed, release or retire the affected connection
/// according to the HTTP transport's framing state.
#[allow(async_fn_in_trait)]
pub trait ClientTransport {
    /// The adapter's I/O error.
    type Error;

    /// Send a POST, then supply its response head and bounded body.
    async fn exchange(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Self::Error>>;
}

/// A unary transport that supports explicit cacheable Connect GET calls.
#[allow(async_fn_in_trait)]
pub trait GetTransport: ClientTransport {
    /// Send the query target as a GET with an empty HTTP body.
    async fn exchange_get(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Self::Error>>;
}

/// An unsuccessful unary call.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CallError<E> {
    /// The request could not be compressed within its limit.
    #[error(transparent)]
    Compression(#[from] CompressionError),
    /// The procedure or query target could not be used for GET.
    #[error(transparent)]
    Get(#[from] GetError),
    /// Invalid request or response protocol data.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// The client could not encode the request.
    #[error(transparent)]
    Encode(#[from] binary::EncodeError),
    /// The response was invalid protobuf or violated a binary decode budget.
    #[error(transparent)]
    Decode(#[from] buffa::DecodeError),
    /// A ProtoJSON message codec, parse, or capacity error.
    #[cfg(feature = "json")]
    #[error(transparent)]
    Json(#[from] JsonError),
    /// The body exceeded a limit or the adapter could not complete I/O.
    #[error(transparent)]
    Body(#[from] BodyError<E>),
    /// A non-200 response, including the peer's metadata.
    #[error(transparent)]
    Remote(Box<RemoteError>),
}

impl<E> CallError<E> {
    /// Borrow the underlying body failure, including the original transport error.
    pub fn body_error(&self) -> Option<&BodyError<E>> {
        match self {
            Self::Body(error) => Some(error),
            _ => None,
        }
    }
}

/// A status and metadata from an unsuccessful HTTP response.
#[derive(Debug, thiserror::Error)]
#[error("{status}")]
pub struct RemoteError {
    /// HTTP status received from the endpoint.
    pub http_status: u16,
    /// The Connect error or a fallback inferred from the HTTP status.
    pub status: Status,
    /// Leading and trailing metadata.
    pub metadata: ReplyMetadata,
}

/// A successful response with its decoded message and metadata.
pub struct Reply<'a, M: HasMessageView> {
    /// A borrowed binary view or an owned ProtoJSON message.
    pub message: Decoded<'a, M>,
    /// Leading and trailing metadata.
    pub metadata: ReplyMetadata,
}

/// A client using the given HTTP adapter and per-call limits.
pub struct Client<T> {
    transport: T,
    limits: Limits,
    compression: CompressionConfig,
    get_compression: CompressionConfig,
}

impl<T> Client<T> {
    /// Construct a portable client.
    pub fn new(transport: T, limits: Limits) -> Self {
        Self {
            transport,
            limits,
            compression: CompressionConfig::new(),
            get_compression: CompressionConfig::new(),
        }
    }

    /// Enable the supplied compression configuration for POST calls.
    #[must_use]
    pub fn with_compression(mut self, compression: CompressionConfig) -> Self {
        self.compression = compression;
        self
    }

    /// Configure request coding and accepted response codings for cacheable GET.
    #[must_use]
    pub fn with_get_compression(mut self, compression: CompressionConfig) -> Self {
        self.get_compression = compression;
        self
    }

    /// Recover the adapter.
    pub fn into_transport(self) -> T {
        self.transport
    }
}

impl<T: ClientTransport> Client<T> {
    /// Encode a request and read its response in caller-provided storage.
    ///
    /// # Errors
    ///
    /// Returns a local codec, metadata, limit, or transport failure, or the
    /// status and metadata from a remote error response.
    pub async fn call<'receive, In: Message, Out: HasMessageView>(
        &mut self,
        method: &Method<In, Out>,
        message: &In,
        options: CallOptions<'_>,
        buffers: ClientBuffers<'_, 'receive>,
    ) -> Result<Reply<'receive, Out>, CallError<T::Error>> {
        let timeout_text = options.timeout.map(|value| value.to_string());
        let mut request = WireRequest::prepare(
            method.path(),
            options,
            timeout_text.as_deref(),
            &self.limits,
            false,
        )?;
        let written = encode_message(
            method,
            message,
            options.codec,
            self.limits.max_request_bytes,
            buffers.send,
            buffers.size_cache,
        )?;
        let encoding = self.compression.encode_request();
        let compressed = encoding.compress(&buffers.send[..written])?;
        request.body = compressed.as_deref().unwrap_or(&buffers.send[..written]);
        request.compression = &self.compression;
        if compressed.is_some() {
            request.encoding = encoding;
        }
        self.limits
            .check_headers(request.headers())
            .map_err(ProtocolError::from)?;

        let mut response = ResponseReceiver::new(&self.limits, buffers.receive, options.codec);
        response.compression = &self.compression;
        self.transport.exchange(request, &mut response).await?;
        response.complete(method)
    }
}

impl<T: GetTransport> Client<T> {
    /// Call a unary `NO_SIDE_EFFECTS` procedure using a cacheable GET.
    ///
    /// The message's encoder must be deterministic for equivalent inputs.
    /// For Buffa map fields, select its ordered map configuration when
    /// generating the message types.
    ///
    /// # Errors
    ///
    /// Rejects an ineligible procedure, oversized message or request target,
    /// or invalid metadata before invoking the transport. Otherwise returns
    /// the normal unary transport, codec, or remote error.
    pub async fn call_get<'receive, In: Message, Out: HasMessageView>(
        &mut self,
        method: &Method<In, Out>,
        message: &In,
        options: CallOptions<'_>,
        buffers: ClientBuffers<'_, 'receive>,
        bounds: GetLimits,
    ) -> Result<Reply<'receive, Out>, CallError<T::Error>> {
        if !method.allows_get() {
            return Err(GetError::Ineligible.into());
        }
        let timeout_text = options.timeout.map(|value| value.to_string());
        let mut request = WireRequest::prepare(
            method.path(),
            options,
            timeout_text.as_deref(),
            &self.limits,
            true,
        )?;
        let max_body = self.limits.max_request_bytes.min(bounds.max_message_bytes);
        let compression = &self.get_compression;
        request.compression = compression;
        self.limits
            .check_headers(request.headers())
            .map_err(ProtocolError::from)?;
        let size = encode_message(
            method,
            message,
            options.codec,
            max_body,
            buffers.send,
            buffers.size_cache,
        )?;
        let encoding = compression.encode_request();
        let message = &buffers.send[..size];
        let compressed = if message.is_empty() {
            None
        } else {
            encoding.compress(message)?
        };
        let target = get::encode_target(
            method.path(),
            options.codec,
            compressed.as_ref().and_then(|_| encoding.name()),
            compressed.as_deref().unwrap_or(message),
            bounds.max_target_bytes,
        )?;
        request.path = &target;

        let mut response = ResponseReceiver::new(&self.limits, buffers.receive, options.codec);
        response.compression = compression;
        self.transport.exchange_get(request, &mut response).await?;
        response.complete(method)
    }
}

fn encode_message<In: Message, Out, E>(
    _method: &Method<In, Out>,
    message: &In,
    codec: Codec,
    limit: usize,
    output: &mut [u8],
    cache: &mut SizeCache,
) -> Result<usize, CallError<E>> {
    Ok(match codec {
        Codec::Proto => binary::encode(message, output, limit, cache)?,
        #[cfg(feature = "json")]
        Codec::Json => _method
            .json_request
            .as_ref()
            .ok_or(JsonError::Unavailable)?
            .encode(message, output, limit)?,
    })
}

struct ReplyHead {
    code: u16,
    json: bool,
    metadata: ReplyMetadata,
}

/// A bounded response receiver for use by the client's HTTP adapter.
pub struct ResponseReceiver<'limits, 'receive> {
    limits: &'limits Limits,
    output: &'receive mut [u8],
    codec: Codec,
    head: Option<ReplyHead>,
    length: Option<usize>,
    compression: &'limits CompressionConfig,
    encoding: Encoding,
}

impl<'limits, 'receive> ResponseReceiver<'limits, 'receive> {
    fn new(limits: &'limits Limits, output: &'receive mut [u8], codec: Codec) -> Self {
        Self {
            limits,
            output,
            codec,
            head: None,
            length: None,
            compression: &IDENTITY,
            encoding: Encoding::IDENTITY,
        }
    }

    /// Resolve the received coding for a framed adapter.
    pub fn decode_encoding(&self, name: Option<&str>) -> Result<Encoding, ProtocolError> {
        self.compression.decode(name, false)
    }

    /// Bounds and storage for an adapter that reads its own message framing.
    pub fn framed_buffer(&mut self) -> (&'limits Limits, &mut [u8]) {
        (self.limits, self.output)
    }

    /// Record a successfully framed protobuf reply after its terminal status.
    ///
    /// # Errors
    /// Returns an invalid state, codec, or metadata budget violation.
    pub fn accept_framed(
        &mut self,
        length: usize,
        metadata: ReplyMetadata,
    ) -> Result<(), ProtocolError> {
        self.accept_framed_with_codec(length, metadata, Codec::Proto)
    }

    pub(crate) fn accept_framed_with_codec(
        &mut self,
        length: usize,
        metadata: ReplyMetadata,
        codec: Codec,
    ) -> Result<(), ProtocolError> {
        if self.head.is_some()
            || self.length.is_some()
            || length > self.output.len().min(self.limits.max_response_bytes)
        {
            return Err(ProtocolError::ResponseState);
        }
        if self.codec != codec {
            return Err(ProtocolError::UnexpectedCodec);
        }
        self.limits.check_headers(metadata.headers.iter())?;
        self.limits.check_headers(metadata.trailers.iter())?;
        self.head = Some(ReplyHead {
            code: 200,
            json: false,
            metadata,
        });
        self.length = Some(length);
        Ok(())
    }
    /// Accept the final HTTP response status and headers.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid headers or an invalid success media type.
    pub fn set_head(&mut self, status: u16, headers: &[Header<'_>]) -> Result<(), ProtocolError> {
        if self.head.is_some() {
            return Err(ProtocolError::ResponseState);
        }
        self.limits.check_headers(headers.iter().copied())?;
        self.encoding = self
            .compression
            .decode(header(headers, "content-encoding")?, false)?;
        let content_type = header(headers, "content-type")?;
        if status == 200 && Codec::from_content_type(content_type)? != self.codec {
            return Err(ProtocolError::UnexpectedCodec);
        }
        let mut metadata = ReplyMetadata::default();
        for field in headers {
            let (name, target) = if let Some(name) = strip_prefix(field.name, "trailer-") {
                (name, &mut metadata.trailers)
            } else {
                (field.name, &mut metadata.headers)
            };
            if !reserved(name) {
                let value =
                    core::str::from_utf8(field.value).map_err(|_| MetadataError::Invalid)?;
                target.append(name, value)?;
            }
        }
        self.head = Some(ReplyHead {
            code: status,
            json: has_media(content_type, JSON),
            metadata,
        });
        Ok(())
    }

    /// Read through the end of the final HTTP response body.
    ///
    /// # Errors
    ///
    /// Returns an error for a limit violation, I/O failure, or invalid
    /// adapter call order.
    pub async fn read<R: BodyRead>(&mut self, reader: &mut R) -> Result<(), CallError<R::Error>> {
        let head = self.head.as_ref().ok_or(ProtocolError::ResponseState)?;
        if self.length.is_some() {
            return Err(ProtocolError::ResponseState.into());
        }
        let limit = if head.code == 200 {
            self.limits.max_response_bytes
        } else {
            self.limits.max_error_bytes
        };
        self.length = Some(self.encoding.read_bare(reader, self.output, limit).await?);
        Ok(())
    }
}

impl<'a> ResponseReceiver<'_, 'a> {
    fn complete<In, M: HasMessageView, E>(
        self,
        _method: &Method<In, M>,
    ) -> Result<Reply<'a, M>, CallError<E>> {
        let head = self.head.ok_or(ProtocolError::ResponseState)?;
        let body = &self.output[..self.length.ok_or(ProtocolError::ResponseState)?];
        if head.code != 200 {
            let fallback = Code::from_http_status(head.code);
            let status = if head.json {
                Status::from_wire(body, fallback)
            } else {
                Status::new(fallback)
            };
            return Err(CallError::Remote(Box::new(RemoteError {
                http_status: head.code,
                status,
                metadata: head.metadata,
            })));
        }
        let message = match self.codec {
            Codec::Proto => {
                let decode = self.limits.decode.clone().with_max_message_size(
                    self.limits
                        .max_response_bytes
                        .min(self.limits.decode.max_message_size()),
                );
                Decoded::Binary(binary::decode::<M>(body, &decode)?)
            }
            #[cfg(feature = "json")]
            Codec::Json => Decoded::Json(
                _method
                    .json_response
                    .as_ref()
                    .ok_or(JsonError::Unavailable)?
                    .decode(body)?,
            ),
        };
        Ok(Reply {
            message,
            metadata: head.metadata,
        })
    }
}

#[cfg(test)]
mod tests {
    use buffa_types::google::protobuf::{Empty, StringValue};

    use super::*;
    use crate::transport::tests::{Fragmented, ready};

    const ECHO: Method<StringValue, StringValue> = Method::new("/demo.Echo/Call");
    const EMPTY: Method<Empty, Empty> = Method::new("/demo.Echo/Empty");

    struct Peer<'a> {
        code: u16,
        headers: &'a [Header<'static>],
        bytes: &'static [u8],
    }

    impl ClientTransport for Peer<'_> {
        type Error = ();

        async fn exchange(
            &mut self,
            request: WireRequest<'_>,
            response: &mut ResponseReceiver<'_, '_>,
        ) -> Result<(), CallError<()>> {
            let mut headers = request.headers();
            assert_eq!(
                headers.next(),
                Some(Header::new("content-type", b"application/proto"))
            );
            assert_eq!(
                headers.next(),
                Some(Header::new("accept-encoding", b"identity"))
            );
            assert_eq!(
                headers.next(),
                Some(Header::new("connect-protocol-version", b"1"))
            );
            if request.path == ECHO.path() {
                assert_eq!(request.body, b"\x0a\x05hello");
                assert_eq!(
                    headers.next(),
                    Some(Header::new("connect-timeout-ms", b"50"))
                );
                assert_eq!(headers.next(), Some(Header::new("test-bin", b"AQ")));
                assert_eq!(request.timeout.unwrap().duration().as_millis(), 50);
            } else {
                assert_eq!(request.path, EMPTY.path());
                assert!(request.body.is_empty());
                assert_eq!(request.timeout, None);
            }
            assert!(headers.next().is_none());
            response.set_head(self.code, self.headers)?;
            response.read(&mut Fragmented(self.bytes)).await
        }
    }

    fn buffers<'send, 'out>(
        send: &'send mut [u8],
        receive: &'out mut [u8],
        cache: &'send mut SizeCache,
    ) -> ClientBuffers<'send, 'out> {
        ClientBuffers {
            send,
            receive,
            size_cache: cache,
        }
    }

    #[test]
    fn exchanges_a_bare_protobuf_body_and_exposes_trailers() {
        let headers = [
            Header::new("Content-Type", b"application/proto; variant=x"),
            Header::new("Content-Encoding", b"Identity"),
            Header::new("X-Test", b"response"),
            Header::new("Trailer-Tokens-Bin", b"AQI="),
        ];
        let mut client = Client::new(
            Peer {
                code: 200,
                headers: &headers,
                bytes: b"\x0a\x05world",
            },
            Limits::default(),
        );
        let mut receive = [0; 7];
        let pointer = receive.as_ptr();
        let reply = ready(client.call(
            &ECHO,
            &StringValue {
                value: "hello".into(),
                ..StringValue::default()
            },
            CallOptions {
                headers: &[Header::new("test-bin", b"AQ")],
                timeout: Some("50".parse().unwrap()),
                ..CallOptions::default()
            },
            buffers(&mut [0; 7], &mut receive, &mut SizeCache::new()),
        ))
        .unwrap();
        let view = reply.message.view().unwrap();
        assert_eq!(view.value, "world");
        assert_eq!(view.value.as_ptr(), pointer.wrapping_add(2));
        assert_eq!(
            reply.metadata.headers.iter().next(),
            Some(Header::new("x-test", b"response"))
        );
        assert_eq!(
            reply
                .metadata
                .trailers
                .binary_values("tokens-bin")
                .next()
                .unwrap(),
            [1, 2]
        );
        assert_eq!(client.into_transport().code, 200);
    }

    #[test]
    fn binary_clients_decode_error_json_and_fallback_http_codes() {
        let mut receive = [0; 128];
        for (code, headers, body, expected) in [
            (
                400,
                &[Header::new("content-type", b"application/json")][..],
                br#"{"code":"invalid_argument","message":"retry"}"#.as_slice(),
                Code::InvalidArgument,
            ),
            (
                404,
                &[Header::new("content-type", b"text/plain")][..],
                b"missing".as_slice(),
                Code::Unimplemented,
            ),
            (
                503,
                &[Header::new("content-type", b"application/json")][..],
                b"{}".as_slice(),
                Code::Unavailable,
            ),
        ] {
            let mut client = Client::new(
                Peer {
                    code,
                    headers,
                    bytes: body,
                },
                Limits::default(),
            );
            let result = ready(client.call(
                &EMPTY,
                &Empty::default(),
                CallOptions::default(),
                buffers(&mut [], &mut receive, &mut SizeCache::new()),
            ));
            let Err(CallError::Remote(error)) = result else {
                panic!("expected remote error");
            };
            assert_eq!(error.http_status, code);
            assert_eq!(error.status.code, expected);
        }
    }

    #[test]
    fn enforces_receive_limit_and_success_headers() {
        for (headers, body, wrong_media) in [
            (
                &[Header::new("content-type", b"application/proto")][..],
                b"\x0a\x01x".as_slice(),
                false,
            ),
            (
                &[Header::new("content-type", b"text/plain")][..],
                b"{}".as_slice(),
                true,
            ),
        ] {
            let mut client = Client::new(
                Peer {
                    code: 200,
                    headers,
                    bytes: body,
                },
                Limits {
                    max_response_bytes: 2,
                    ..Limits::default()
                },
            );
            let mut receive = [0; 3];
            let result = ready(client.call(
                &EMPTY,
                &Empty::default(),
                CallOptions::default(),
                buffers(&mut [], &mut receive, &mut SizeCache::new()),
            ));
            if wrong_media {
                assert!(matches!(
                    result,
                    Err(CallError::Protocol(ProtocolError::ContentType))
                ));
            } else {
                assert!(matches!(result, Err(CallError::Body(BodyError::Limit(2)))));
            }
        }
    }

    #[test]
    fn rejects_oversized_requests_before_exchange() {
        let mut client = Client::new(
            Peer {
                code: 200,
                headers: &[],
                bytes: &[],
            },
            Limits {
                max_request_bytes: 0,
                ..Limits::default()
            },
        );
        let mut receive = [0; 8];
        let result = ready(client.call(
            &ECHO,
            &StringValue {
                value: "x".into(),
                ..Default::default()
            },
            CallOptions::default(),
            buffers(&mut [0; 8], &mut receive, &mut SizeCache::new()),
        ));
        assert!(matches!(
            result,
            Err(CallError::Encode(binary::EncodeError::WireLimit {
                limit: 0,
                ..
            }))
        ));
    }

    #[test]
    fn adapter_must_report_a_complete_response() {
        let limits = Limits::default();
        let mut output = [0; 8];
        let mut receiver = ResponseReceiver::new(&limits, &mut output, Codec::Proto);
        let headers = [Header::new("content-type", b"application/proto")];
        assert!(matches!(
            ready(receiver.read(&mut Fragmented(b""))),
            Err(CallError::Protocol(ProtocolError::ResponseState))
        ));
        receiver.set_head(200, &headers).unwrap();
        assert_eq!(
            receiver.set_head(200, &headers),
            Err(ProtocolError::ResponseState)
        );
        assert!(matches!(
            receiver.complete::<Empty, Empty, ()>(&EMPTY),
            Err(CallError::Protocol(ProtocolError::ResponseState))
        ));
    }

    #[cfg(feature = "json")]
    #[test]
    fn json_client_and_server_deliver_owned_messages() {
        const JSON_ECHO: Method<StringValue, StringValue> = ECHO.with_json();
        struct JsonPeer;
        impl ClientTransport for JsonPeer {
            type Error = ();

            async fn exchange(
                &mut self,
                wire: WireRequest<'_>,
                receiver: &mut ResponseReceiver<'_, '_>,
            ) -> Result<(), CallError<()>> {
                assert_eq!(wire.body, br#""quoted \"hello\"""#);
                let limits = Limits::default();
                let fields: alloc::vec::Vec<_> = wire.headers().collect();
                let request =
                    crate::unary::Request::prepare("POST", wire.path, &fields, &limits).unwrap();
                let mut output = [0; 24];
                let reply = request
                    .handle(
                        &JSON_ECHO,
                        wire.body,
                        &mut output,
                        &mut SizeCache::new(),
                        async |message| {
                            let Decoded::Json(message) = message else {
                                panic!("expected owned message");
                            };
                            crate::unary::Response::ok(message)
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    reply.headers().next(),
                    Some(Header::new("content-type", b"application/json"))
                );
                let headers: alloc::vec::Vec<_> = reply.headers().collect();
                receiver.set_head(reply.status, &headers)?;
                receiver.read(&mut Fragmented(reply.body)).await
            }
        }

        let mut client = Client::new(JsonPeer, Limits::default());
        let options = CallOptions {
            codec: Codec::Json,
            ..CallOptions::default()
        };
        let message = StringValue {
            value: "quoted \"hello\"".into(),
            ..Default::default()
        };
        let mut rx = [0; 24];
        let missing = ready(client.call(
            &ECHO,
            &message,
            options,
            buffers(&mut [0; 24], &mut rx, &mut SizeCache::new()),
        ));
        assert!(matches!(
            missing,
            Err(CallError::Json(JsonError::Unavailable))
        ));
        let owned = ready(client.call(
            &JSON_ECHO,
            &message,
            options,
            buffers(&mut [0; 24], &mut rx, &mut SizeCache::new()),
        ))
        .unwrap()
        .message
        .into_owned()
        .unwrap();
        rx.fill(0);
        assert_eq!(owned.value, message.value);
    }
}
