//! Bounded body I/O for HTTP adapters.

/// Failure reported by the adapter that owns I/O and deadlines.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransportError<E> {
    /// The call was canceled.
    #[error("call canceled")]
    Canceled,
    /// The call deadline elapsed.
    #[error("call deadline elapsed")]
    Deadline,
    /// A body ended before its HTTP framing was complete.
    #[error("truncated HTTP body")]
    Truncated,
    /// An adapter-specific failure, including an incomplete HTTP body.
    /// When the adapter error implements `core::error::Error`, it is the source.
    #[error("transport I/O failed")]
    Io(#[source] E),
}

/// A reader for a single HTTP message body after HTTP framing is removed.
///
/// The adapter applies deadlines and defines connection handling when a
/// read fails or the future is dropped with an unread body.
#[allow(async_fn_in_trait)]
pub trait BodyRead {
    /// The adapter's I/O error.
    type Error;

    /// Read bytes into the supplied slice. Return zero for an empty slice
    /// or a complete end-of-body. Report truncated HTTP framing as an error.
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>>;

    /// Read the terminal status after DATA ends on a trailer-terminated RPC.
    ///
    /// Adapters that accept a response head with HTTP trailers report their
    /// decoded status and metadata here.
    #[cfg(feature = "streaming")]
    async fn read_response_trailers(
        &mut self,
        _limits: &crate::Limits,
    ) -> Result<crate::streaming::EndStream, crate::streaming::CallError<Self::Error>> {
        Err(crate::streaming::EnvelopeError::MissingEnd.into())
    }
}

/// Check a body reader against the length declared by the HTTP adapter.
///
/// Use when the adapter has validated the HTTP framing and an underlying
/// read can return zero before all declared bytes arrive.
pub struct FixedLength<R> {
    reader: R,
    remaining: usize,
}

impl<R> FixedLength<R> {
    /// Wrap a reader beginning at the first byte of a fixed-length body.
    pub const fn new(reader: R, length: usize) -> Self {
        Self {
            reader,
            remaining: length,
        }
    }
}

impl<R: BodyRead> BodyRead for FixedLength<R> {
    type Error = R::Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        let capacity = self.remaining.min(output.len());
        if capacity == 0 {
            return Ok(0);
        }
        let length = self.reader.read(&mut output[..capacity]).await?;
        if length == 0 || length > capacity {
            return Err(TransportError::Truncated);
        }
        self.remaining -= length;
        Ok(length)
    }
}

/// A writer for one HTTP body. The adapter applies HTTP framing and deadlines.
#[allow(async_fn_in_trait)]
pub trait BodyWrite {
    /// The adapter's I/O error.
    type Error;

    /// Write some bytes. A successful nonempty write must make progress.
    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Self::Error>>;

    /// Make written bytes available to the peer. Buffered adapters override
    /// this operation so a stream can deliver each message progressively.
    async fn flush(&mut self) -> Result<(), TransportError<Self::Error>> {
        Ok(())
    }

    /// Complete the HTTP body.
    async fn finish(&mut self) -> Result<(), TransportError<Self::Error>>;
}

/// A failure to read or write within the body or transport contract.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BodyError<E> {
    /// The compression codec rejected the payload or its size.
    #[error(transparent)]
    Compression(#[from] crate::compression::CompressionError),
    /// The body exceeds the configured byte limit.
    #[error("body exceeds the {0}-byte wire limit")]
    Limit(usize),
    /// The caller's receive slice is too short.
    #[error("body does not fit in the {0}-byte receive slice")]
    OutputTooSmall(usize),
    /// The adapter reported an invalid byte count.
    #[error("invalid byte count from the HTTP adapter")]
    Progress,
    /// I/O, cancellation, or deadline failure reported by the adapter.
    #[error(transparent)]
    Transport(#[from] TransportError<E>),
}

/// Read one complete body into fixed storage. Exact fits are accepted.
///
/// Reads request at most the remaining capacity, then use a one-byte
/// probe to distinguish a full body from a limit violation.
///
/// # Errors
///
/// Returns an error for truncation, cancellation, deadlines, or an
/// exceeded wire or storage limit. The adapter owns connection cleanup.
pub async fn read_body<R: BodyRead>(
    reader: &mut R,
    output: &mut [u8],
    max_bytes: usize,
) -> Result<usize, BodyError<R::Error>> {
    let capacity = output.len().min(max_bytes);
    let mut filled = 0;
    while filled < capacity {
        let count = reader.read(&mut output[filled..capacity]).await?;
        if count == 0 {
            return Ok(filled);
        }
        if count > capacity - filled {
            return Err(BodyError::Progress);
        }
        filled += count;
    }

    match reader.read(&mut [0]).await? {
        0 => Ok(filled),
        1 if max_bytes <= output.len() => Err(BodyError::Limit(max_bytes)),
        1 => Err(BodyError::OutputTooSmall(output.len())),
        _ => Err(BodyError::Progress),
    }
}

/// Write a complete body, handling short writes and explicit end-of-body.
///
/// # Errors
///
/// Returns an error for stalled writes, invalid adapter counts, or an
/// adapter deadline, cancellation, or I/O failure.
pub async fn write_body<W: BodyWrite>(
    writer: &mut W,
    input: &[u8],
) -> Result<(), BodyError<W::Error>> {
    write_all(writer, input).await?;
    Ok(writer.finish().await?)
}

pub(crate) async fn write_all<W: BodyWrite>(
    writer: &mut W,
    mut input: &[u8],
) -> Result<(), BodyError<W::Error>> {
    while !input.is_empty() {
        let written = writer.write(input).await?;
        if written == 0 || written > input.len() {
            return Err(BodyError::Progress);
        }
        input = &input[written..];
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use alloc::vec::Vec;
    use core::{
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
    };

    use super::*;

    pub(crate) fn ready<T>(future: impl Future<Output = T>) -> T {
        match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("test adapter should make immediate progress"),
        }
    }

    pub(crate) struct Fragmented<'a>(pub &'a [u8]);

    impl BodyRead for Fragmented<'_> {
        type Error = ();

        async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<()>> {
            if let Some((byte, rest)) = self.0.split_first() {
                output[0] = *byte;
                self.0 = rest;
                Ok(1)
            } else {
                Ok(0)
            }
        }
    }

    #[test]
    fn reads_fragmented_bodies_with_wire_and_storage_limits() {
        let mut output = [0; 4];
        assert_eq!(
            ready(read_body(&mut Fragmented(b"abc"), &mut output, 4)).unwrap(),
            3
        );
        assert_eq!(
            ready(read_body(&mut Fragmented(b"abcd"), &mut output, 4)).unwrap(),
            4
        );
        assert_eq!(output, *b"abcd");
        assert!(matches!(
            ready(read_body(&mut Fragmented(b"abcde"), &mut output, 4)),
            Err(BodyError::Limit(4))
        ));
        assert!(matches!(
            ready(read_body(&mut Fragmented(b"abcde"), &mut output, 5)),
            Err(BodyError::OutputTooSmall(4))
        ));
        assert_eq!(
            ready(read_body(&mut Fragmented(b""), &mut [], 0)).unwrap(),
            0
        );
    }

    #[test]
    fn fixed_length_rejects_an_early_eof() {
        let mut output = [0; 4];
        let mut complete = FixedLength::new(Fragmented(b"xyz"), 3);
        assert_eq!(ready(complete.read(&mut [])).unwrap(), 0);
        assert_eq!(ready(read_body(&mut complete, &mut output, 4)).unwrap(), 3);
        assert_eq!(&output[..3], b"xyz");

        let mut truncated = FixedLength::new(Fragmented(b"xyz"), 4);
        assert!(matches!(
            ready(read_body(&mut truncated, &mut output, 4)),
            Err(BodyError::Transport(TransportError::Truncated))
        ));
    }

    struct ShortWriter {
        written: Vec<u8>,
        finished: bool,
        canceled: bool,
    }

    impl BodyWrite for ShortWriter {
        type Error = ();

        async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<()>> {
            if self.canceled {
                return Err(TransportError::Canceled);
            }
            self.written.push(input[0]);
            Ok(1)
        }

        async fn finish(&mut self) -> Result<(), TransportError<()>> {
            self.finished = true;
            Ok(())
        }
    }

    #[test]
    fn finishes_short_writes_and_reports_cancellation() {
        let mut writer = ShortWriter {
            written: Vec::new(),
            finished: false,
            canceled: false,
        };
        ready(write_body(&mut writer, b"abc")).unwrap();
        assert_eq!(writer.written, b"abc");
        assert!(writer.finished);
        writer.finished = false;
        writer.canceled = true;
        assert!(matches!(
            ready(write_body(&mut writer, b"d")),
            Err(BodyError::Transport(TransportError::Canceled))
        ));
        assert!(!writer.finished);
        assert_eq!(writer.written, b"abc");
    }
}
