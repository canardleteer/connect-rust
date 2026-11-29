use alloc::vec::Vec;
use core::{
    future::{Future, pending},
    pin::pin,
    task::{Context, Poll, Waker},
};

use super::*;
use crate::{
    Code, Header, MetadataError, Status, transport::TransportError, transport::tests::ready,
};

struct Slice<'a> {
    chunks: [&'a [u8]; 2],
    part: usize,
    reads: usize,
}

impl<'a> Slice<'a> {
    fn at(input: &'a [u8], split: usize) -> Self {
        let (first, second) = input.split_at(split);
        Self {
            chunks: [first, second],
            part: 0,
            reads: 0,
        }
    }
}

impl BodyRead for Slice<'_> {
    type Error = ();

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<()>> {
        self.reads += 1;
        while let Some(chunk) = self.chunks.get_mut(self.part) {
            let count = chunk.len().min(output.len());
            if count != 0 {
                output[..count].copy_from_slice(&chunk[..count]);
                *chunk = &chunk[count..];
                return Ok(count);
            }
            self.part += 1;
        }
        Ok(0)
    }
}

#[derive(Default)]
struct Output {
    bytes: Vec<u8>,
    flushes: usize,
    finished: bool,
}

impl BodyWrite for Output {
    type Error = ();

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<()>> {
        let count = input.len().min(2);
        self.bytes.extend_from_slice(&input[..count]);
        Ok(count)
    }

    async fn flush(&mut self) -> Result<(), TransportError<()>> {
        self.flushes += 1;
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), TransportError<()>> {
        self.finished = true;
        Ok(())
    }
}

#[test]
fn every_split_preserves_empty_exact_and_terminal_frames() {
    let wire = b"\0\0\0\0\0\0\0\0\0\x03abc\x02\0\0\0\x02{}";
    let limits = Limits {
        max_response_bytes: 3,
        max_error_bytes: 2,
        ..Limits::default()
    };
    for split in 0..=wire.len() {
        let mut body = Slice::at(wire, split);
        let mut reader = EnvelopeReader::new(Direction::Response);
        let mut storage = [0; 3];
        assert!(matches!(
            ready(reader.next(&mut body, &mut storage, &limits)),
            Ok(Some(Frame::Message(b"")))
        ));
        assert!(matches!(
            ready(reader.next(&mut body, &mut storage, &limits)),
            Ok(Some(Frame::Message(b"abc")))
        ));
        let Some(Frame::End(end)) = ready(reader.next(&mut body, &mut storage, &limits)).unwrap()
        else {
            panic!("expected a terminal response");
        };
        assert_eq!(end, EndStream::default());
        let reads = body.reads;
        assert!(
            ready(reader.next(&mut body, &mut storage, &limits))
                .unwrap()
                .is_none()
        );
        assert_eq!(body.reads, reads);
    }
}

#[test]
fn distinguishes_missing_truncated_and_invalid_terminal_frames() {
    let mut storage = [0; 16];
    let limits = Limits::default();
    for (payload, case) in [
        (b"".as_slice(), "missing"),
        (b"\0\0\0\0\0", "missing"),
        (b"\0\0\0", "truncated"),
        (b"\0\0\0\0\x03abc\x02\0\0", "truncated"),
        (b"\0\0\0\0\x03ab", "truncated"),
        (b"\0\0\0\0\x01", "truncated"),
        (b"\x02\0\0\0\x01{", "invalid"),
        (b"\x02\0\0\0\x02[]", "invalid"),
        (b"\x01\0\0\0\0", "compressed"),
    ] {
        let mut body = Slice::at(payload, 0);
        let mut reader = EnvelopeReader::new(Direction::Response);
        loop {
            match ready(reader.next(&mut body, &mut storage, &limits)) {
                Ok(Some(Frame::Message(_))) => {}
                Err(EnvelopeError::MissingEnd) if case == "missing" => break,
                Err(EnvelopeError::Truncated) if case == "truncated" => break,
                Err(EnvelopeError::EndStream(_)) if case == "invalid" => break,
                Err(EnvelopeError::Compression) if case == "compressed" => break,
                other => panic!("{case}: {other:?}"),
            }
        }
        assert!(matches!(
            ready(reader.next(&mut body, &mut storage, &limits)),
            Err(EnvelopeError::Closed)
        ));
    }
}

#[test]
fn rejects_header_limits_before_reading_payload() {
    let limits = Limits {
        max_request_bytes: 3,
        max_error_bytes: 2,
        ..Limits::default()
    };
    for (header, capacity, direction) in [
        (b"\0\0\0\0\x04", 4, Direction::Request),
        (b"\0\0\0\0\x03", 2, Direction::Request),
        (b"\x02\0\0\0\x03", 4, Direction::Response),
        (b"\x02\0\0\0\x02", 4, Direction::Request),
    ] {
        let mut body = Slice::at(header, 0);
        let mut reader = EnvelopeReader::new(direction);
        let mut scratch = [0; 4];
        let result = ready(reader.next(&mut body, &mut scratch[..capacity], &limits));
        match header[0] {
            0 if capacity == 4 => assert!(matches!(
                result,
                Err(EnvelopeError::Body(BodyError::Limit(3)))
            )),
            0 => assert!(matches!(
                result,
                Err(EnvelopeError::Body(BodyError::OutputTooSmall(2)))
            )),
            _ if direction == Direction::Request => {
                assert!(matches!(result, Err(EnvelopeError::UnexpectedEnd)))
            }
            _ => assert!(matches!(
                result,
                Err(EnvelopeError::Body(BodyError::Limit(2)))
            )),
        }
        assert_eq!(body.reads, 1);
        assert_eq!(scratch, [0; 4]);
    }
}

#[test]
fn request_eof_and_reserved_flag_bits() {
    let frame = b"\x04\0\0\0\0";
    let mut body = Slice::at(frame, frame.len());
    let limits = Limits::default();
    let mut reader = EnvelopeReader::new(Direction::Request);
    assert!(matches!(
        ready(reader.next(&mut body, &mut [], &limits)),
        Ok(Some(Frame::Message(b"")))
    ));
    assert!(
        ready(reader.next(&mut body, &mut [], &limits))
            .unwrap()
            .is_none()
    );
}

#[test]
fn short_writes_flush_messages_and_complete_once() {
    let limits = Limits {
        max_request_bytes: 3,
        ..Limits::default()
    };
    let mut body = Output::default();
    let mut writer = EnvelopeWriter::new(Direction::Request);
    assert!(matches!(
        ready(writer.message(&mut body, b"abcd", &limits)),
        Err(EnvelopeError::Body(BodyError::Limit(3)))
    ));
    assert!(body.bytes.is_empty());
    assert!(matches!(
        ready(writer.finish_response(&mut body, &EndStream::default(), &mut [], &limits)),
        Err(EnvelopeError::Direction)
    ));
    ready(writer.message(&mut body, b"abc", &limits)).unwrap();
    assert_eq!(body.bytes, b"\0\0\0\0\x03abc");
    assert_eq!(body.flushes, 1);
    assert!(!body.finished);
    ready(writer.finish_request(&mut body)).unwrap();
    assert!(body.finished);
    assert!(matches!(
        ready(writer.finish_request(&mut body)),
        Err(EnvelopeError::Closed)
    ));

    let mut body = Output::default();
    let mut writer = EnvelopeWriter::new(Direction::Response);
    assert!(matches!(
        ready(writer.finish_request(&mut body)),
        Err(EnvelopeError::Direction)
    ));
    assert!(matches!(
        ready(writer.finish_response(&mut body, &EndStream::default(), &mut [0; 1], &limits)),
        Err(EnvelopeError::EndStream(EndStreamError::OutputTooSmall(1)))
    ));
    assert!(body.bytes.is_empty());
    ready(writer.message(&mut body, b"", &limits)).unwrap();
    ready(writer.finish_response(&mut body, &EndStream::default(), &mut [0; 2], &limits)).unwrap();
    assert_eq!(body.bytes, b"\0\0\0\0\0\x02\0\0\0\x02{}");
    assert!(body.finished);
}

#[test]
fn terminal_status_and_metadata_round_trip_with_independent_limits() {
    let limits = Limits::default();
    let mut end = EndStream {
        error: Some(Status::new(Code::Unavailable)),
        ..EndStream::default()
    };
    end.metadata.append("X-Value", "one").unwrap();
    end.metadata.append("x-value", "two").unwrap();
    end.metadata
        .append_binary("trailing-bin", &[0, 255])
        .unwrap();
    let mut scratch = [0; 128];
    let written = end.encode(&mut scratch, &limits).unwrap();
    let body = &scratch[..written];
    let decoded = EndStream::decode(body, &limits).unwrap();
    assert_eq!(decoded.error, end.error);
    assert_eq!(
        decoded
            .metadata
            .binary_values("trailing-bin")
            .next()
            .unwrap(),
        [0, 255]
    );
    assert_eq!(
        decoded.metadata.iter().last(),
        Some(Header::new("x-value", b"two"))
    );

    let constrained = Limits {
        max_error_bytes: written - 1,
        ..limits.clone()
    };
    assert!(matches!(
        EndStream::decode(body, &constrained),
        Err(EndStreamError::Limit(_))
    ));
    assert!(matches!(
        end.encode(&mut [0; 128], &constrained),
        Err(EndStreamError::Limit(_))
    ));
    let constrained = Limits {
        max_header_count: 2,
        ..limits.clone()
    };
    assert!(matches!(
        EndStream::decode(body, &constrained),
        Err(EndStreamError::Metadata(MetadataError::Limit))
    ));
    assert!(matches!(
        end.encode(&mut [0; 128], &constrained),
        Err(EndStreamError::Metadata(MetadataError::Limit))
    ));
    assert!(matches!(
        EndStream::decode(br#"{"metadata":{"bad-bin":["?"]}}"#, &limits),
        Err(EndStreamError::Metadata(MetadataError::Invalid))
    ));
    let ended = EndStream::decode(br#"{"error":{"code":null,"message":"oops"}}"#, &limits).unwrap();
    let error = ended.error.unwrap();
    assert_eq!(error.code, Code::Unknown);
    assert_eq!(error.message.as_deref(), Some("oops"));
    assert_eq!(
        EndStream::decode(br#"{"error":null}"#, &limits).unwrap(),
        EndStream::default()
    );
}

struct Pending;

impl BodyRead for Pending {
    type Error = ();

    async fn read(&mut self, _: &mut [u8]) -> Result<usize, TransportError<()>> {
        pending().await
    }
}

impl BodyWrite for Pending {
    type Error = ();

    async fn write(&mut self, _: &[u8]) -> Result<usize, TransportError<()>> {
        pending().await
    }

    async fn finish(&mut self) -> Result<(), TransportError<()>> {
        pending().await
    }
}

#[test]
fn dropping_pending_io_releases_storage_and_closes_the_sequence() {
    let limits = Limits::default();
    let mut reader = EnvelopeReader::new(Direction::Request);
    let mut writer = EnvelopeWriter::new(Direction::Response);
    let mut rx = [0; 8];
    let mut input = Pending;
    let mut output = Pending;
    {
        let mut read = pin!(reader.next(&mut input, &mut rx, &limits));
        let mut write = pin!(writer.message(&mut output, b"abc", &limits));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(read.as_mut().poll(&mut cx), Poll::Pending));
        assert!(matches!(write.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert!(matches!(
        ready(reader.next(&mut input, &mut rx, &limits)),
        Err(EnvelopeError::Closed)
    ));
    assert!(matches!(
        ready(writer.message(&mut output, b"abc", &limits)),
        Err(EnvelopeError::Closed)
    ));
}
