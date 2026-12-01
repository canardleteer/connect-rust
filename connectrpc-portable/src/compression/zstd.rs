use ruzstd::{
    decoding::{
        BlockDecodingStrategy, FrameDecoder,
        errors::{FrameDecoderError, ReadFrameHeaderError},
    },
    encoding::{self, CompressionLevel},
    io::{self, Read, Write},
};

use super::{CompressionError, CompressionProvider};

/// A pure Rust zstd codec with an explicitly configured receive window.
pub struct ZstdProvider {
    max_window: usize,
}

impl ZstdProvider {
    /// Limit the zstd decode window. A codec must fit this window and its
    /// other block workspace in the endpoint's memory budget.
    pub const fn new(max_window: usize) -> Self {
        Self { max_window }
    }
}

impl CompressionProvider for ZstdProvider {
    fn name(&self) -> &'static str {
        "zstd"
    }

    fn compress(&self, input: &[u8], output: &mut [u8]) -> Result<usize, CompressionError> {
        let mut writer = BoundedWriter {
            output,
            used: 0,
            overflow: false,
        };
        encoding::compress(input, &mut writer, CompressionLevel::Fastest);
        if writer.overflow {
            return Err(CompressionError::Limit);
        }
        Ok(writer.used)
    }

    fn decompress(&self, mut input: &[u8], output: &mut [u8]) -> Result<usize, CompressionError> {
        if input.is_empty() {
            return Err(CompressionError::Invalid);
        }
        let mut decoder = FrameDecoder::new();
        decoder.set_max_window_size(self.max_window as u64);
        let mut used = 0;
        while !input.is_empty() {
            match decoder.init(&mut input) {
                Ok(()) => {}
                Err(FrameDecoderError::ReadFrameHeaderError(ReadFrameHeaderError::SkipFrame {
                    length,
                    ..
                })) => {
                    input = input
                        .get(length as usize..)
                        .ok_or(CompressionError::Invalid)?;
                    continue;
                }
                Err(FrameDecoderError::WindowSizeTooBig { .. }) => {
                    return Err(CompressionError::Limit);
                }
                Err(_) => return Err(CompressionError::Invalid),
            }
            let advertised_size = decoder.content_size();
            if advertised_size > (output.len() - used) as u64 {
                return Err(CompressionError::Limit);
            }
            let before = used;
            loop {
                let done = decoder
                    .decode_blocks(&mut input, BlockDecodingStrategy::UptoBlocks(1))
                    .map_err(|_| CompressionError::Invalid)?;
                used += decoder
                    .read(&mut output[used..])
                    .map_err(|_| CompressionError::Invalid)?;
                if decoder.can_collect() != 0 {
                    return Err(CompressionError::Limit);
                }
                if done {
                    break;
                }
            }
            if advertised_size != 0 && advertised_size != (used - before) as u64 {
                return Err(CompressionError::Invalid);
            }
            if let Some(checksum) = decoder.get_checksum_from_data()
                && decoder.get_calculated_checksum() != Some(checksum)
            {
                return Err(CompressionError::Invalid);
            }
        }
        Ok(used)
    }
}

// The encoder treats writer errors as panics. Retain only the bounded prefix
// and return a limit error to the caller if any other bytes were produced.
struct BoundedWriter<'a> {
    output: &'a mut [u8],
    used: usize,
    overflow: bool,
}

impl Write for BoundedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> Result<usize, io::Error> {
        let count = bytes.len().min(self.output.len() - self.used);
        self.output[self.used..self.used + count].copy_from_slice(&bytes[..count]);
        self.used += count;
        self.overflow |= count != bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> Result<(), io::Error> {
        Ok(())
    }
}
