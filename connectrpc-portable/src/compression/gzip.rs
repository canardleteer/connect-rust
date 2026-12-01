use libflate::{gzip, lz77::DefaultLz77Encoder};
use no_std_io2::io::{self, Read, Write};

use super::{CompressionError, CompressionProvider};

/// A gzip codec backed by a bounded, pure Rust DEFLATE implementation.
pub struct GzipProvider;

impl CompressionProvider for GzipProvider {
    fn name(&self) -> &'static str {
        "gzip"
    }

    fn compress(&self, input: &[u8], output: &mut [u8]) -> Result<usize, CompressionError> {
        let capacity = output.len();
        let options = gzip::EncodeOptions::with_lz77(DefaultLz77Encoder::with_window_size(8192))
            .block_size(8192);
        let mut encoder = gzip::Encoder::with_options(output, options).map_err(write_error)?;
        for block in input.chunks(8192) {
            encoder.write_all(block).map_err(write_error)?;
        }
        let tail = encoder.finish().into_result().map_err(write_error)?;
        Ok(capacity - tail.len())
    }

    fn decompress(&self, mut input: &[u8], output: &mut [u8]) -> Result<usize, CompressionError> {
        if input.is_empty() {
            return Err(CompressionError::Invalid);
        }
        let mut offset = 0;
        while !input.is_empty() {
            let mut decoder = gzip::Decoder::new(input).map_err(|_| CompressionError::Invalid)?;
            let mut count = 0;
            loop {
                let tail = &mut output[offset + count..];
                let mut extra = [0];
                let full = tail.is_empty();
                let n = decoder
                    .read(if full { &mut extra } else { tail })
                    .map_err(|_| CompressionError::Invalid)?;
                if n == 0 {
                    break;
                }
                if full {
                    return Err(CompressionError::Limit);
                }
                count += n;
            }
            // The decoder verifies the member CRC. Its remaining input starts
            // immediately after the member trailer, whose last word is ISIZE.
            let rest = decoder.into_inner();
            let consumed = input.len() - rest.len();
            let size = input
                .get(consumed.saturating_sub(4)..consumed)
                .and_then(|bytes| bytes.try_into().ok())
                .map(u32::from_le_bytes)
                .ok_or(CompressionError::Invalid)?;
            if size != count as u32 {
                return Err(CompressionError::Invalid);
            }
            offset += count;
            input = rest;
        }
        Ok(offset)
    }
}

fn write_error(error: io::Error) -> CompressionError {
    if error.kind() == io::ErrorKind::WriteZero {
        CompressionError::Limit
    } else {
        CompressionError::Invalid
    }
}
