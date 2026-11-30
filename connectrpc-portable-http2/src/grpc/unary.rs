use alloc::{boxed::Box, string::ToString};

use connectrpc_portable::{
    Code, Limits, MetadataError, ReplyMetadata, Status,
    streaming::{
        CallError, Direction, EndStream, EnvelopeError, EnvelopeReader, EnvelopeWriter, Frame,
        ProtocolError, ResponseTransport,
    },
    transport::{BodyError, BodyRead, TransportError},
    unary::{self, PreparedReply, ResponseError, ResponseReceiver, WireRequest},
};

use super::{
    GrpcDial, GrpcError, GrpcExchange, invalid, request_fields, reserved, streaming::HeadReady,
};
use crate::{
    Error,
    streaming::{exchange_head, stream_write_failed},
};

/// Local failure preparing or sending a native gRPC unary reply.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GrpcUnaryError {
    /// The generated handler could not encode its reply.
    #[error(transparent)]
    Response(#[from] ResponseError),
    /// The HTTP/2 stream or its framing failed.
    #[error(transparent)]
    Stream(#[from] CallError<Error>),
}

impl GrpcExchange {
    /// Read one framed request, dispatch it, and send the prepared unary reply.
    ///
    /// Run the exchange under the caller's deadline. Dropping it releases the
    /// stream. Invalid requests receive a terminal gRPC status.
    ///
    /// # Errors
    /// Returns a local reply encoding, framing, or stream error.
    pub async fn dispatch_unary<'reply>(
        mut self,
        limits: &Limits,
        scratch: &mut [u8],
        dispatch: impl AsyncFnOnce(
            &unary::Request<'_>,
            &[u8],
        ) -> Result<PreparedReply<'reply>, ResponseError>,
    ) -> Result<(), GrpcUnaryError> {
        let head = self.head.view();
        let reply = match request_fields(&self.head, limits) {
            Err(CallError::Body(BodyError::Transport(TransportError::Io(Error::Grpc(
                GrpcError::Media,
            ))))) => {
                return Ok(self.output.end_grpc(415, &[])?);
            }
            Err(error) => PreparedReply::error(rejection(error)?),
            Ok((mut fields, timeout)) => {
                fields.retain(|field| !reserved(field.name));
                match unary::Request::prepare_framed(
                    head.method_str(),
                    head.target(),
                    &fields,
                    timeout,
                    limits,
                ) {
                    Err(unary::RequestError::Method) => {
                        PreparedReply::error(Status::new(Code::Unimplemented))
                    }
                    Err(error) => PreparedReply::error(error.status()),
                    Ok(request) => {
                        match read_one(&mut self.input, Direction::Request, scratch, limits).await {
                            Ok(Some(length)) => dispatch(&request, &scratch[..length]).await?,
                            Ok(None) => PreparedReply::error(Status::new(Code::Unimplemented)),
                            Err(error) => PreparedReply::error(rejection(error)?),
                        }
                    }
                }
            }
        };

        let has_headers = reply.metadata.headers.iter().next().is_some();
        if has_headers || reply.message.is_ok() {
            self.output
                .start_grpc(200, reply.metadata.headers.iter(), limits)
                .map_err(BodyError::Transport)
                .map_err(CallError::from)?;
        }
        let error = match reply.message {
            Ok(payload) => {
                EnvelopeWriter::new(Direction::Response)
                    .message(&mut self.output, payload, limits)
                    .await
                    .map_err(CallError::from)?;
                None
            }
            Err(status) => Some(status),
        };
        self.output
            .finish_http_trailers(
                &EndStream {
                    error,
                    metadata: reply.metadata.trailers,
                },
                limits,
            )
            .await?;
        Ok(())
    }
}

fn rejection(error: CallError<Error>) -> Result<Status, CallError<Error>> {
    let code = match &error {
        CallError::Protocol(ProtocolError::Metadata(MetadataError::Limit))
        | CallError::Envelope(EnvelopeError::Body(
            BodyError::Limit(_) | BodyError::OutputTooSmall(_),
        )) => Code::ResourceExhausted,
        CallError::Envelope(EnvelopeError::Body(BodyError::Transport(_))) => return Err(error),
        CallError::Envelope(EnvelopeError::Compression) => Code::Internal,
        CallError::Body(BodyError::Transport(TransportError::Io(Error::Grpc(
            GrpcError::Headers | GrpcError::MessageCount | GrpcError::Encoding,
        )))) => Code::Unimplemented,
        CallError::Body(BodyError::Transport(TransportError::Io(Error::Grpc(_))))
        | CallError::Protocol(_)
        | CallError::Envelope(_) => Code::InvalidArgument,
        _ => return Err(error),
    };
    let mut status = Status::new(code);
    status.message = Some(error.to_string());
    Ok(status)
}

async fn read_one(
    input: &mut impl BodyRead<Error = Error>,
    direction: Direction,
    scratch: &mut [u8],
    limits: &Limits,
) -> Result<Option<usize>, CallError<Error>> {
    let mut reader = EnvelopeReader::messages(direction);
    let Some(Frame::Message(payload)) = reader.next(input, scratch, limits).await? else {
        return Ok(None);
    };
    let length = payload.len();
    if input.read(&mut [0]).await.map_err(BodyError::Transport)? != 0 {
        return Err(invalid(GrpcError::MessageCount));
    }
    Ok(Some(length))
}

impl unary::ClientTransport for GrpcDial {
    type Error = Error;

    async fn exchange(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), unary::CallError<Error>> {
        if !request
            .headers()
            .any(|field| field.name == "content-type" && field.value == b"application/proto")
        {
            return Err(ProtocolError::UnexpectedCodec.into());
        }
        let (limits, scratch) = response.framed_buffer();
        let (mut send, mut receive) =
            self.open_call(request.path, request.timeout, request.headers())?;
        let (http_status, headers) = exchange_head(
            async {
                let mut writer = EnvelopeWriter::new(Direction::Request);
                writer.message(&mut send, request.body, limits).await?;
                Ok(writer.finish_request(&mut send).await?)
            },
            receive.read_exchange_head(limits, HeadReady::RequestOrResponse),
            stream_write_failed,
        )
        .await
        .map_err(client_fault)?;
        drop(send);

        let mut metadata = ReplyMetadata {
            headers,
            ..ReplyMetadata::default()
        };
        if http_status != 200 {
            return Err(remote(
                http_status,
                Status::new(Code::from_http_status(http_status)),
                metadata,
            ));
        }
        let length = read_one(&mut receive, Direction::Response, scratch, limits)
            .await
            .map_err(client_fault)?;
        let end = receive
            .read_grpc_trailers(limits)
            .await
            .map_err(client_fault)?;
        metadata.trailers = end.metadata;
        if let Some(status) = end.error {
            return Err(remote(http_status, status, metadata));
        }
        let length = length.ok_or_else(|| client_fault(invalid(GrpcError::MessageCount)))?;
        Ok(response.accept_framed(length, metadata)?)
    }
}

fn remote(http_status: u16, status: Status, metadata: ReplyMetadata) -> unary::CallError<Error> {
    unary::CallError::Remote(Box::new(unary::RemoteError {
        http_status,
        status,
        metadata,
    }))
}

fn client_fault(error: CallError<Error>) -> unary::CallError<Error> {
    match error {
        CallError::Protocol(error) => error.into(),
        CallError::Body(error) | CallError::Envelope(EnvelopeError::Body(error)) => error.into(),
        _ => BodyError::Transport(TransportError::Io(GrpcError::MessageFrame.into())).into(),
    }
}
