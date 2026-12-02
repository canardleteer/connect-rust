use alloc::{string::String, vec::Vec};

use crate::{
    Code, Header, Limits, Metadata, Timeout,
    codec::Codec,
    compression::{CompressionConfig, Encoding, IDENTITY, grpc_header},
    grpc_status,
    protocol::{check_path, has_media, header},
    streaming::{
        self, CallError, EndStream, EnvelopeError, ResponseTransport, ServerTransport,
        WireResponseHead,
    },
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};

use super::{Rejection, TRAILER, check_identity, content_type, media, trailer_limit};

/// Accepted gRPC-Web request head, ready for generated dispatch.
pub struct Request<'a> {
    target: String,
    metadata: Metadata,
    codec: Codec,
    timeout: Option<Timeout>,
    limits: &'a Limits,
    compression: &'a CompressionConfig,
    decode: Encoding,
    encode: Encoding,
}

impl<'a> Request<'a> {
    /// Validate the procedure path and parse request headers before reading the body.
    pub fn prepare(
        method: &str,
        target: &str,
        fields: &[Header<'_>],
        limits: &'a Limits,
    ) -> Result<Self, Rejection> {
        Self::prepare_with_compression(method, target, fields, limits, &IDENTITY)
    }

    /// Validate a binary gRPC-Web request and negotiate message compression.
    pub fn prepare_with_compression(
        method: &str,
        target: &str,
        fields: &[Header<'_>],
        limits: &'a Limits,
        compression: &'a CompressionConfig,
    ) -> Result<Self, Rejection> {
        let kind = header(fields, "content-type").map_err(|_| Rejection::media())?;
        if has_media(kind, "application/grpc-web-text")
            || has_media(kind, "application/grpc-web-text+proto")
        {
            return Err(Rejection::status(Codec::Proto, Code::Unimplemented));
        }
        let codec = media(kind).map_err(|_| Rejection::media())?;
        let reject = |code| Rejection::status(codec, code);
        limits
            .check_headers(fields.iter().copied())
            .map_err(|_| reject(Code::ResourceExhausted))?;
        if method != "POST" {
            return Err(reject(Code::Unimplemented));
        }
        check_identity(fields).map_err(|_| reject(Code::Unimplemented))?;
        let (decode, encode) = compression
            .prepare(fields, "grpc-encoding", "grpc-accept-encoding")
            .map_err(|_| reject(Code::Unimplemented))?;
        check_path(target).map_err(|_| reject(Code::InvalidArgument))?;
        let timeout = grpc_status::single(fields, grpc_status::TIMEOUT)
            .and_then(|value| value.map(grpc_status::timeout).transpose())
            .map_err(|_| reject(Code::InvalidArgument))?;
        let metadata =
            grpc_status::metadata(fields, false).map_err(|_| reject(Code::InvalidArgument))?;
        Ok(Self {
            target: target.into(),
            metadata,
            codec,
            timeout,
            limits,
            compression,
            decode,
            encode,
        })
    }

    /// Incoming target for path-based routing.
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Codec for the request and response messages.
    pub const fn codec(&self) -> Codec {
        self.codec
    }

    /// Time budget for the adapter's clock.
    pub const fn timeout(&self) -> Option<Timeout> {
        self.timeout
    }

    /// Prepare the generated streaming request.
    pub fn streaming(&self) -> streaming::Request<'a> {
        streaming::Request::from_framed(
            self.target.clone(),
            self.metadata.clone(),
            self.codec,
            self.timeout,
            self.limits,
        )
        .with_framed_compression(self.decode, self.encode, self.compression)
    }
}

/// Send an HTTP response head and its raw body.
#[allow(async_fn_in_trait)]
pub trait ResponseSink: BodyWrite {
    /// Report whether the adapter can send a reply before request EOF.
    fn check_ready(&self) -> Result<(), TransportError<Self::Error>> {
        Ok(())
    }

    /// Write the HTTP status and leading fields.
    async fn start_http(
        &mut self,
        status: u16,
        fields: &[Header<'_>],
    ) -> Result<(), TransportError<Self::Error>>;
}

/// Response half for generated gRPC-Web dispatch.
pub struct Response<W> {
    sink: W,
    codec: Codec,
    started: bool,
    ended: bool,
}

impl<W> Response<W> {
    /// Wrap an HTTP response sink at the start of a call.
    pub const fn new(sink: W, codec: Codec) -> Self {
        Self {
            sink,
            codec,
            started: false,
            ended: false,
        }
    }
}

impl<W: ResponseSink> Response<W> {
    pub(crate) async fn empty(&mut self, status: u16) -> Result<(), CallError<W::Error>> {
        self.sink
            .start_http(status, &[])
            .await
            .map_err(BodyError::Transport)?;
        self.sink.finish().await.map_err(BodyError::Transport)?;
        Ok(())
    }

    pub(crate) async fn start<'a>(
        &mut self,
        metadata: impl Iterator<Item = Header<'a>>,
        limits: &Limits,
    ) -> Result<(), TransportError<W::Error>> {
        if core::mem::replace(&mut self.started, true) {
            return Err(TransportError::Canceled);
        }
        let fields: Vec<_> = core::iter::once(Header::new(
            "content-type",
            content_type(self.codec).as_bytes(),
        ))
        .chain(metadata.filter_map(|field| {
            grpc_header(field).or_else(|| (!grpc_status::reserved(field.name)).then_some(field))
        }))
        .collect();
        limits
            .check_headers(fields.iter().copied())
            .map_err(|_| TransportError::Canceled)?;
        self.sink.start_http(200, &fields).await
    }

    pub(crate) async fn end(
        &mut self,
        end: &EndStream,
        limits: &Limits,
    ) -> Result<(), CallError<W::Error>> {
        if core::mem::replace(&mut self.ended, true) {
            return Err(EnvelopeError::Closed.into());
        }
        let terminal =
            grpc_status::encode_status(end, limits).map_err(EnvelopeError::GrpcStatus)?;
        let mut payload = Vec::new();
        for field in terminal.iter() {
            payload.extend_from_slice(field.name.as_bytes());
            payload.extend_from_slice(b": ");
            payload.extend_from_slice(field.value);
            payload.extend_from_slice(b"\r\n");
        }
        let limit = trailer_limit(limits).min(u32::MAX as usize);
        if payload.len() > limit {
            return Err(BodyError::Limit(limit).into());
        }
        if !self.started {
            self.start(core::iter::empty(), limits)
                .await
                .map_err(BodyError::Transport)?;
        }
        streaming::write_frame(&mut self.sink, TRAILER, payload.len() as u32, &payload).await?;
        self.sink.finish().await.map_err(BodyError::Transport)?;
        Ok(())
    }
}

impl<W: ResponseSink> BodyWrite for Response<W> {
    type Error = W::Error;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Self::Error>> {
        self.sink.write(input).await
    }
    async fn flush(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.sink.flush().await
    }
    async fn finish(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.sink.finish().await
    }
}

impl<W: ResponseSink> ResponseTransport for Response<W> {
    fn uses_http_trailers(&self) -> bool {
        true
    }
    fn check_response_ready(&self) -> Result<(), TransportError<Self::Error>> {
        self.sink.check_ready()
    }
    async fn start_response(
        &mut self,
        head: WireResponseHead<'_>,
    ) -> Result<(), TransportError<Self::Error>> {
        self.start(head.headers(), head.limits()).await
    }
    async fn finish_http_trailers(
        &mut self,
        end: &EndStream,
        limits: &Limits,
    ) -> Result<(), CallError<Self::Error>> {
        self.end(end, limits).await
    }
}

/// Request and response bodies for generated single-direction streaming dispatch.
pub struct Exchange<R, W> {
    input: R,
    output: Response<W>,
}

impl<R, W> Exchange<R, W> {
    /// Combine the independently driven HTTP bodies.
    pub const fn new(input: R, output: W, codec: Codec) -> Self {
        Self {
            input,
            output: Response::new(output, codec),
        }
    }

    /// Split the request reader and gRPC-Web response writer for bidirectional dispatch.
    pub fn into_bodies(self) -> (R, Response<W>) {
        (self.input, self.output)
    }
}

impl<R: BodyRead, W> BodyRead for Exchange<R, W> {
    type Error = R::Error;
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        self.input.read(output).await
    }
}

impl<R, W: ResponseSink> BodyWrite for Exchange<R, W> {
    type Error = W::Error;
    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Self::Error>> {
        self.output.write(input).await
    }
    async fn flush(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.output.flush().await
    }
    async fn finish(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.output.finish().await
    }
}

impl<R: BodyRead, W: ResponseSink<Error = R::Error>> ServerTransport for Exchange<R, W> {
    async fn start(&mut self, head: WireResponseHead<'_>) -> Result<(), TransportError<R::Error>> {
        let complete = head.request_complete;
        self.output.start_response(head).await?;
        if complete {
            self.output.flush().await?;
        }
        Ok(())
    }
    fn response_uses_http_trailers(&self) -> bool {
        true
    }
    async fn finish_trailers(
        &mut self,
        end: &EndStream,
        limits: &Limits,
    ) -> Result<(), CallError<R::Error>> {
        self.output.end(end, limits).await
    }
}

#[cfg(feature = "unary")]
impl Request<'_> {
    /// Read exactly one request and invoke the generated unary dispatcher.
    pub async fn dispatch_unary<'reply, R, W>(
        &self,
        input: &mut R,
        output: W,
        scratch: &mut [u8],
        dispatch: impl AsyncFnOnce(
            &crate::unary::Request<'_>,
            &[u8],
        ) -> Result<
            crate::unary::PreparedReply<'reply>,
            crate::unary::ResponseError,
        >,
    ) -> Result<(), super::UnaryError<R::Error>>
    where
        R: BodyRead,
        W: ResponseSink<Error = R::Error>,
    {
        use crate::Status;
        use crate::streaming::{Direction, EnvelopeReader, EnvelopeWriter, Frame};
        use crate::unary::{self, PreparedReply};

        let fields: Vec<_> = self.metadata.iter().collect();
        let request = unary::Request::prepare_framed_with_codec(
            &self.target,
            &fields,
            self.timeout,
            self.limits,
            self.codec,
        );
        let reply = match request {
            Err(error) => PreparedReply::error(error.status()),
            Ok(request) => {
                let mut frames =
                    EnvelopeReader::messages(Direction::Request).with_encoding(self.decode);
                match frames.next(input, scratch, self.limits).await {
                    Ok(Some(Frame::Message(payload))) => {
                        match input
                            .read(&mut [0])
                            .await
                            .map_err(BodyError::Transport)
                            .map_err(CallError::from)?
                        {
                            0 => dispatch(&request, payload).await?,
                            _ => PreparedReply::error(Status::new(Code::Unimplemented)),
                        }
                    }
                    Ok(_) => PreparedReply::error(Status::new(Code::Unimplemented)),
                    Err(error) => {
                        let code = match error {
                            EnvelopeError::Body(
                                BodyError::Limit(_)
                                | BodyError::OutputTooSmall(_)
                                | BodyError::Compression(crate::compression::CompressionError::Limit),
                            ) => Code::ResourceExhausted,
                            EnvelopeError::Body(BodyError::Transport(_)) => {
                                return Err(CallError::from(error).into());
                            }
                            EnvelopeError::Compression => Code::Internal,
                            _ => Code::InvalidArgument,
                        };
                        PreparedReply::error(Status::new(code))
                    }
                }
            }
        };
        let mut output = Response::new(output, self.codec);
        if reply.metadata.headers.iter().next().is_some() || reply.message.is_ok() {
            output
                .start(
                    reply
                        .metadata
                        .headers
                        .iter()
                        .chain(
                            self.encode.name().map(|name| {
                                Header::new("connect-content-encoding", name.as_bytes())
                            }),
                        )
                        .chain(core::iter::once(Header::new(
                            "connect-accept-encoding",
                            self.compression.accept_encoding().as_bytes(),
                        ))),
                    self.limits,
                )
                .await
                .map_err(BodyError::Transport)
                .map_err(CallError::from)?;
        }
        let error = match reply.message {
            Ok(payload) => {
                EnvelopeWriter::new(Direction::Response)
                    .with_encoding(self.encode)
                    .message(&mut output, payload, self.limits)
                    .await
                    .map_err(CallError::from)?;
                None
            }
            Err(status) => Some(status),
        };
        output
            .end(
                &EndStream {
                    error,
                    metadata: reply.metadata.trailers,
                },
                self.limits,
            )
            .await?;
        Ok(())
    }
}
