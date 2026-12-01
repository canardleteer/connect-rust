//! Bounded compression for portable RPC endpoints.

use alloc::{string::String, vec::Vec};

use crate::{
    Header,
    protocol::{ProtocolError, header},
    transport::{BodyError, BodyRead, read_body},
};

/// Default encoded message length at which compression is applied.
pub const DEFAULT_MIN_SIZE: usize = 1024;

/// A codec must consume the entire input and respect the output slice.
/// Implementations also bound their own scratch space independently of
/// sizes advertised by the peer.
pub trait CompressionProvider: Send + Sync {
    /// The codec's HTTP content coding.
    fn name(&self) -> &'static str;

    /// Encode one independent message, returning the bytes written.
    fn compress(&self, input: &[u8], output: &mut [u8]) -> Result<usize, CompressionError>;

    /// Decode one independent message, returning the bytes written.
    fn decompress(&self, input: &[u8], output: &mut [u8]) -> Result<usize, CompressionError>;
}

/// A failed codec operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompressionError {
    /// The encoded or expanded output exceeded its budget.
    #[error("compression output exceeds its limit")]
    Limit,
    /// The encoded input was truncated or invalid.
    #[error("invalid compressed payload")]
    Invalid,
}

/// An invalid registration or request encoding selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// The advertised name is invalid, reserved, or already registered.
    #[error("invalid or duplicate compression name")]
    Name,
    /// The requested encoding has not been registered.
    #[error("request compression encoding is not registered")]
    Unsupported,
}

/// Endpoint compression preferences. Codecs are advertised in registration order.
pub struct CompressionConfig {
    providers: Vec<&'static dyn CompressionProvider>,
    advertised: String,
    request: Option<&'static dyn CompressionProvider>,
    min_size: usize,
    request_wire_limit: usize,
    response_wire_limit: usize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl CompressionConfig {
    /// Shared identity configuration for adapters.
    pub const fn identity() -> &'static Self {
        &IDENTITY
    }
    /// Configure an identity endpoint with 8 KiB compressed-wire budgets.
    pub const fn new() -> Self {
        Self {
            providers: Vec::new(),
            advertised: String::new(),
            request: None,
            min_size: DEFAULT_MIN_SIZE,
            request_wire_limit: 8192,
            response_wire_limit: 8192,
        }
    }

    /// Register a provider after the existing preferences.
    pub fn register(
        &mut self,
        provider: &'static dyn CompressionProvider,
    ) -> Result<(), ConfigError> {
        let name = provider.name();
        if !is_token(name) || name.eq_ignore_ascii_case("identity") || self.lookup(name).is_some() {
            return Err(ConfigError::Name);
        }
        if !self.advertised.is_empty() {
            self.advertised.push(',');
        }
        self.advertised.push_str(name);
        self.providers.push(provider);
        Ok(())
    }

    /// Select the client request encoding. Identity clears the selection.
    pub fn set_request_encoding(&mut self, name: &str) -> Result<(), ConfigError> {
        self.request = if name.eq_ignore_ascii_case("identity") {
            None
        } else {
            Some(self.lookup(name).ok_or(ConfigError::Unsupported)?)
        };
        Ok(())
    }

    /// Set the inclusive encoded-message threshold.
    #[must_use]
    pub const fn with_min_size(mut self, bytes: usize) -> Self {
        self.min_size = bytes;
        self
    }

    /// Set per-direction compressed-wire limits in bytes.
    #[must_use]
    pub const fn with_wire_limits(mut self, request: usize, response: usize) -> Self {
        self.request_wire_limit = request;
        self.response_wire_limit = response;
        self
    }

    /// Value of the protocol's accept-encoding field.
    pub fn accept_encoding(&self) -> &str {
        if self.advertised.is_empty() {
            "identity"
        } else {
            &self.advertised
        }
    }

    fn lookup(&self, name: &str) -> Option<&'static dyn CompressionProvider> {
        self.providers
            .iter()
            .copied()
            .find(|codec| codec.name().eq_ignore_ascii_case(name))
    }

    pub(crate) fn encode_request(&self) -> Encoding {
        Encoding {
            provider: self.request,
            wire_limit: self.request_wire_limit,
            min_size: self.min_size,
        }
    }

    /// Resolve the coding of a received message before reading its body.
    pub fn decode(&self, name: Option<&str>, request: bool) -> Result<Encoding, ProtocolError> {
        let provider = match name {
            None => None,
            Some(name) if name.eq_ignore_ascii_case("identity") => None,
            Some(name) => Some(self.lookup(name).ok_or(ProtocolError::Encoding)?),
        };
        Ok(Encoding {
            provider,
            wire_limit: if request {
                self.request_wire_limit
            } else {
                self.response_wire_limit
            },
            min_size: self.min_size,
        })
    }

    /// Select the response coding in peer preference order.
    pub fn negotiate(&self, accept: Option<&str>, request: Encoding) -> Encoding {
        let provider = match accept {
            Some(list) => list
                .split(',')
                .find_map(|token| self.lookup(token.trim_ascii())),
            None => request.provider,
        };
        Encoding {
            provider,
            wire_limit: self.response_wire_limit,
            min_size: self.min_size,
        }
    }

    /// Resolve the request and negotiate the response coding from wire fields.
    pub fn prepare(
        &self,
        fields: &[Header<'_>],
        coding: &'static str,
        accept: &'static str,
    ) -> Result<(Encoding, Encoding), ProtocolError> {
        let decode = self.decode(header(fields, coding)?, true)?;
        Ok((decode, self.negotiate(header(fields, accept)?, decode)))
    }
}

pub(crate) static IDENTITY: CompressionConfig = CompressionConfig::new();

fn is_token(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// A selected coding and its per-message budget.
#[derive(Clone, Copy, Default)]
pub struct Encoding {
    provider: Option<&'static dyn CompressionProvider>,
    pub(crate) wire_limit: usize,
    min_size: usize,
}

impl core::fmt::Debug for Encoding {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Encoding")
            .field("name", &self.name())
            .field("wire_limit", &self.wire_limit)
            .finish()
    }
}

impl Encoding {
    /// Identity encoding.
    pub const IDENTITY: Self = Self {
        provider: None,
        wire_limit: 0,
        min_size: 0,
    };

    /// Name of the selected compression codec, if any.
    pub fn name(self) -> Option<&'static str> {
        self.provider.map(CompressionProvider::name)
    }

    pub(crate) fn compress(self, bytes: &[u8]) -> Result<Option<Vec<u8>>, CompressionError> {
        let Some(codec) = self.provider.filter(|_| bytes.len() >= self.min_size) else {
            return Ok(None);
        };
        let mut out = storage(self.wire_limit.min(u32::MAX as usize))?;
        let length = codec.compress(bytes, &mut out)?;
        if length > out.len() {
            return Err(CompressionError::Limit);
        }
        out.truncate(length);
        Ok(Some(out))
    }

    pub(crate) fn expand(
        self,
        payload: &[u8],
        out: &mut [u8],
        limit: usize,
    ) -> Result<usize, CompressionError> {
        let codec = self.provider.ok_or(CompressionError::Invalid)?;
        let capacity = limit.min(out.len());
        let written = codec.decompress(payload, &mut out[..capacity])?;
        if written > capacity {
            return Err(CompressionError::Limit);
        }
        Ok(written)
    }

    pub(crate) async fn read_bare<R: BodyRead>(
        self,
        reader: &mut R,
        out: &mut [u8],
        limit: usize,
    ) -> Result<usize, BodyError<R::Error>> {
        if self.provider.is_none() {
            return read_body(reader, out, limit).await;
        }
        let mut wire = storage(self.wire_limit)?;
        let length = read_body(reader, &mut wire, self.wire_limit).await?;
        if length == 0 {
            return Ok(0);
        }
        Ok(self.expand(&wire[..length], out, limit)?)
    }
}

pub(crate) fn storage(size: usize) -> Result<Vec<u8>, CompressionError> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| CompressionError::Limit)?;
    bytes.resize(size, 0);
    Ok(bytes)
}

/// Translate core content-coding fields for a gRPC framing adapter.
pub fn grpc_header(field: Header<'_>) -> Option<Header<'_>> {
    let name = match field.name {
        "content-encoding" | "connect-content-encoding" => "grpc-encoding",
        "accept-encoding" | "connect-accept-encoding" => "grpc-accept-encoding",
        _ => return None,
    };
    Some(Header::new(name, field.value))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct CopyCodec(&'static str);

    impl CompressionProvider for CopyCodec {
        fn name(&self) -> &'static str {
            self.0
        }

        fn compress(&self, bytes: &[u8], out: &mut [u8]) -> Result<usize, CompressionError> {
            out.get_mut(..bytes.len())
                .ok_or(CompressionError::Limit)?
                .copy_from_slice(bytes);
            Ok(bytes.len())
        }

        fn decompress(&self, bytes: &[u8], out: &mut [u8]) -> Result<usize, CompressionError> {
            self.compress(bytes, out)
        }
    }

    #[test]
    fn registration_preserves_preference_and_rejects_invalid_names() {
        let mut config = CompressionConfig::new();
        assert_eq!(config.accept_encoding(), "identity");
        for codec in [&CopyCodec(""), &CopyCodec("x one"), &CopyCodec("IDENTITY")] {
            assert_eq!(config.register(codec), Err(ConfigError::Name));
        }
        config.register(&CopyCodec("first")).unwrap();
        config.register(&CopyCodec("second")).unwrap();
        assert_eq!(config.register(&CopyCodec("FIRST")), Err(ConfigError::Name));
        assert_eq!(config.accept_encoding(), "first,second");
        assert_eq!(
            config.set_request_encoding("third"),
            Err(ConfigError::Unsupported)
        );
        config.set_request_encoding("SECOND").unwrap();
        assert_eq!(config.encode_request().name(), Some("second"));
        config.set_request_encoding("identity").unwrap();
        assert_eq!(config.encode_request().name(), None);
        assert_eq!(
            config.decode(Some("unknown"), false).unwrap_err(),
            ProtocolError::Encoding
        );
        assert_eq!(config.decode(Some("IDENTITY"), false).unwrap().name(), None);
    }

    #[test]
    fn effective_output_coding_respects_order_and_independent_limits() {
        let mut config = CompressionConfig::new()
            .with_min_size(3)
            .with_wire_limits(3, 4);
        config.register(&CopyCodec("first")).unwrap();
        config.register(&CopyCodec("second")).unwrap();
        let (decode, encode) = config
            .prepare(
                &[
                    Header::new("encoding", b"FIRST"),
                    Header::new("accept", b"unknown, second, first"),
                ],
                "encoding",
                "accept",
            )
            .unwrap();
        assert_eq!(decode.name(), Some("first"));
        assert_eq!(decode.wire_limit, 3);
        assert_eq!(encode.name(), Some("second"));
        assert_eq!(encode.wire_limit, 4);
        assert_eq!(config.negotiate(None, decode).name(), Some("first"));
        assert_eq!(
            config.negotiate(Some("identity,unknown"), decode).name(),
            None
        );
        assert_eq!(encode.compress(b"12").unwrap(), None);
        assert_eq!(encode.compress(b"123").unwrap().unwrap(), b"123");
        assert_eq!(encode.compress(b"12345"), Err(CompressionError::Limit));
        assert_eq!(
            decode.expand(b"123", &mut [0; 10], 2),
            Err(CompressionError::Limit)
        );
        assert_eq!(
            Encoding::IDENTITY.expand(b"123", &mut [0; 10], 10),
            Err(CompressionError::Invalid)
        );
        assert!(matches!(
            config.prepare(
                &[
                    Header::new("encoding", b"first"),
                    Header::new("encoding", b"second")
                ],
                "encoding",
                "accept"
            ),
            Err(ProtocolError::Header("encoding"))
        ));
    }
}

#[cfg(feature = "gzip")]
mod gzip;
#[cfg(feature = "gzip")]
pub use gzip::GzipProvider;

#[cfg(feature = "zstd")]
mod zstd;
#[cfg(feature = "zstd")]
pub use zstd::ZstdProvider;
