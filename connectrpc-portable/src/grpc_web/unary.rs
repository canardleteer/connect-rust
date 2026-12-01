use alloc::boxed::Box;

use crate::{
    Code, Header, Limits, Metadata, ReplyMetadata, Status,
    codec::Codec,
    protocol::ProtocolError,
    streaming::{self, Direction, EndStream, EnvelopeError, EnvelopeReader, EnvelopeWriter, Frame},
    transport::{BodyRead, BodyWrite},
    unary::{CallError, RemoteError, ResponseReceiver},
};

/// Local gRPC-Web unary dispatch failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum UnaryError<E> {
    /// Generated dispatch failed to encode the response.
    #[error(transparent)]
    Response(#[from] crate::unary::ResponseError),
    /// HTTP or message framing failed.
    #[error(transparent)]
    Stream(#[from] streaming::CallError<E>),
}

/// Frame the generated request and close the HTTP request body.
pub async fn send_unary_request<W: BodyWrite>(
    write: &mut W,
    payload: &[u8],
    limits: &Limits,
) -> Result<(), streaming::CallError<W::Error>> {
    let mut writer = EnvelopeWriter::new(Direction::Request);
    writer.message(write, payload, limits).await?;
    Ok(writer.finish_request(write).await?)
}

struct Terminal {
    length: Option<usize>,
    end: EndStream,
    headers: Metadata,
}

/// Decode one generated unary response and validate its terminal status.
pub async fn receive_unary<R: BodyRead>(
    reader: &mut R,
    status: u16,
    headers: &[Header<'_>],
    codec: Codec,
    response: &mut ResponseReceiver<'_, '_>,
) -> Result<(), CallError<R::Error>> {
    let encoding = response.decode_encoding(crate::protocol::header(headers, "grpc-encoding")?)?;
    let (limits, scratch) = response.framed_buffer();
    let head = super::response_head(status, headers, codec, limits)?;
    if status != 200 {
        return Err(remote(
            status,
            Status::new(Code::from_http_status(status)),
            ReplyMetadata {
                headers: head.headers,
                ..ReplyMetadata::default()
            },
        ));
    }
    let mut frames = EnvelopeReader::grpc_web().with_encoding(encoding);
    let terminal = match frames
        .next(reader, scratch, limits)
        .await
        .map_err(client_fault)?
    {
        Some(Frame::Message(payload)) => Terminal {
            length: Some(payload.len()),
            end: frames
                .terminal(reader, &mut [], limits)
                .await
                .map_err(client_fault)?,
            headers: head.headers,
        },
        Some(Frame::End(end)) => Terminal {
            length: None,
            end,
            headers: head.headers,
        },
        None => Terminal {
            length: None,
            end: head
                .terminal
                .ok_or(ProtocolError::Header("grpc-status"))?
                .map_err(|error| client_fault(EnvelopeError::GrpcStatus(error)))?,
            headers: Metadata::default(),
        },
    };
    let metadata = ReplyMetadata {
        headers: terminal.headers,
        trailers: terminal.end.metadata,
    };
    if let Some(error) = terminal.end.error {
        return Err(remote(status, error, metadata));
    }
    let length = terminal.length.ok_or(ProtocolError::MessageCount)?;
    Ok(response.accept_framed_with_codec(length, metadata, codec)?)
}

fn remote<E>(http_status: u16, status: Status, metadata: ReplyMetadata) -> CallError<E> {
    CallError::Remote(Box::new(RemoteError {
        http_status,
        status,
        metadata,
    }))
}

fn client_fault<E>(error: EnvelopeError<E>) -> CallError<E> {
    match error {
        EnvelopeError::Body(error) => error.into(),
        EnvelopeError::GrpcStatus(crate::grpc_status::StatusError::Protocol(error)) => error.into(),
        EnvelopeError::GrpcStatus(crate::grpc_status::StatusError::Invalid)
        | EnvelopeError::MissingEnd => ProtocolError::Header("grpc-status").into(),
        EnvelopeError::ExpectedEnd => ProtocolError::MessageCount.into(),
        _ => ProtocolError::ResponseState.into(),
    }
}

/// Translate a framed request write failure into the unary client error.
#[doc(hidden)]
pub fn unary_fault<E>(error: streaming::CallError<E>) -> CallError<E> {
    match error {
        streaming::CallError::Body(error) => error.into(),
        streaming::CallError::Envelope(error) => client_fault(error),
        streaming::CallError::Protocol(error) => error.into(),
        _ => ProtocolError::ResponseState.into(),
    }
}
