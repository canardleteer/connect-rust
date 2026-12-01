use alloc::{string::String, vec::Vec};

use base64::{
    Engine,
    alphabet::STANDARD,
    engine::{DecodePaddingMode, GeneralPurpose, general_purpose::NO_PAD},
};

use crate::Limits;

pub(crate) const BINARY: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    NO_PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// A borrowed HTTP header field. Repeated names are represented separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header<'a> {
    /// Header name and its original casing.
    pub name: &'a str,
    /// Wire value.
    pub value: &'a [u8],
}

impl<'a> Header<'a> {
    /// Construct a borrowed field for use by an HTTP adapter.
    pub const fn new(name: &'a str, value: &'a [u8]) -> Self {
        Self { name, value }
    }
}

/// A failure to accept or emit Connect metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum MetadataError {
    /// The header count or combined size exceeds the configured limit.
    #[error("header count or bytes exceed the configured limit")]
    Limit,
    /// A custom header name, value, or binary encoding is invalid.
    #[error("invalid or reserved Connect metadata")]
    Invalid,
}

/// Custom metadata with normalized names and ordered duplicate fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Metadata(Vec<(String, String)>);

impl Metadata {
    /// Append a printable ASCII value. Use base64 for names ending in `-bin`.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid names, reserved fields, non-ASCII values,
    /// or invalid base64 for a binary field.
    pub fn append(&mut self, name: &str, value: &str) -> Result<(), MetadataError> {
        validate_custom(Header::new(name, value.as_bytes()))?;
        self.0.push((name.to_ascii_lowercase(), value.into()));
        Ok(())
    }

    /// Append binary metadata as unpadded base64.
    ///
    /// # Errors
    ///
    /// Returns an error if the name is invalid or lacks the `-bin` suffix.
    pub fn append_binary(&mut self, name: &str, value: &[u8]) -> Result<(), MetadataError> {
        let name = name.to_ascii_lowercase();
        if !name.ends_with("-bin") || !valid_name(&name) || reserved(&name) {
            return Err(MetadataError::Invalid);
        }
        self.0.push((name, BINARY.encode(value)));
        Ok(())
    }

    /// Iterate over the custom header fields.
    pub fn iter(&self) -> impl Iterator<Item = Header<'_>> {
        self.0
            .iter()
            .map(|(name, value)| Header::new(name, value.as_bytes()))
    }

    #[cfg(feature = "unary")]
    pub(crate) fn vary_accept_encoding(&mut self) -> Result<(), MetadataError> {
        let mut fields = self.0.iter_mut().filter(|(name, _)| name == "vary");
        let Some((_, first)) = fields.next() else {
            return self.append("vary", "Accept-Encoding");
        };
        let covers_encoding = |value: &str| {
            value
                .split(',')
                .map(str::trim_ascii)
                .any(|field| field == "*" || field.eq_ignore_ascii_case("Accept-Encoding"))
        };
        if !covers_encoding(first) && !fields.any(|(_, value)| covers_encoding(value)) {
            if !first.trim_ascii().is_empty() {
                first.push_str(", ");
            }
            first.push_str("Accept-Encoding");
        }
        Ok(())
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn pairs(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// Decode all values of a binary metadata field. Joined HTTP values
    /// produce one item for each comma-separated base64 value.
    pub fn binary_values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = Vec<u8>> + 'a {
        self.0
            .iter()
            .filter(move |(key, _)| key.ends_with("-bin") && key.eq_ignore_ascii_case(name))
            .flat_map(|(_, value)| value.split(','))
            .filter_map(|value| BINARY.decode(value.trim_ascii()).ok())
    }
}

/// Custom metadata from the leading and trailing parts of a response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplyMetadata {
    /// Fields available from the HTTP response head.
    pub headers: Metadata,
    /// Fields announced as trailing metadata by Connect.
    pub trailers: Metadata,
}

#[cfg(feature = "unary")]
impl ReplyMetadata {
    pub(crate) fn into_unary_headers(self) -> Metadata {
        let mut headers = self.headers;
        headers.0.extend(
            self.trailers
                .0
                .into_iter()
                .map(|(name, value)| (alloc::format!("trailer-{name}"), value)),
        );
        headers
    }
}

pub(crate) fn strip_prefix<'a>(name: &'a str, prefix: &str) -> Option<&'a str> {
    let (start, rest) = name.split_at_checked(prefix.len())?;
    start.eq_ignore_ascii_case(prefix).then_some(rest)
}

pub(crate) fn reserved(name: &str) -> bool {
    strip_prefix(name, "connect-").is_some()
        || strip_prefix(name, "trailer-").is_some()
        || [
            "accept-encoding",
            "connection",
            "content-encoding",
            "content-length",
            "content-type",
            "host",
            "keep-alive",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
        ]
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

pub(crate) fn validate_custom(header: Header<'_>) -> Result<(), MetadataError> {
    if !valid_name(header.name)
        || reserved(header.name)
        || !header.value.iter().all(|byte| (b' '..=b'~').contains(byte))
    {
        return Err(MetadataError::Invalid);
    }
    let name = header.name;
    if name
        .get(name.len().saturating_sub(4)..)
        .is_some_and(|suffix| suffix.eq_ignore_ascii_case("-bin"))
    {
        for value in header.value.split(|byte| *byte == b',') {
            BINARY
                .decode(value.trim_ascii())
                .map_err(|_| MetadataError::Invalid)?;
        }
    }
    Ok(())
}

impl Limits {
    /// Check the complete HTTP header count and wire-byte budget.
    ///
    /// # Errors
    ///
    /// Returns an error if either limit is exceeded.
    pub fn check_headers<'a>(
        &self,
        headers: impl IntoIterator<Item = Header<'a>>,
    ) -> Result<(), MetadataError> {
        let mut remaining = self.max_header_bytes;
        for (index, field) in headers.into_iter().enumerate() {
            if index >= self.max_header_count {
                return Err(MetadataError::Limit);
            }
            remaining = remaining
                .checked_sub(field.name.len())
                .and_then(|bytes| bytes.checked_sub(field.value.len()))
                .ok_or(MetadataError::Limit)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;

    #[test]
    fn binary_metadata_accepts_padding_and_joined_values() {
        let mut metadata = Metadata::default();
        metadata.append("Tokens-BIN", "AA==, AQI").unwrap();
        metadata.append_binary("Tokens-BIN", &[9]).unwrap();
        assert_eq!(
            metadata.binary_values("tokens-bin").collect::<Vec<_>>(),
            vec![vec![0], vec![1, 2], vec![9]]
        );
        assert_eq!(
            metadata.iter().last(),
            Some(Header::new("tokens-bin", b"CQ"))
        );
        assert_eq!(
            metadata.append("bad-bin", "???"),
            Err(MetadataError::Invalid)
        );
        assert_eq!(
            metadata.append_binary("no-bin!", b""),
            Err(MetadataError::Invalid)
        );
    }

    #[test]
    fn refuses_reserved_names_and_newlines() {
        let mut metadata = Metadata::default();
        for name in ["CoNnEcT-x", "Tracer!", "content-length", "trailer-x"] {
            assert_eq!(metadata.append(name, "x"), Err(MetadataError::Invalid));
        }
        assert_eq!(
            metadata.append("x-key", "a\r\nb"),
            Err(MetadataError::Invalid)
        );
        metadata.append("X-Key", "a b").unwrap();
        assert_eq!(metadata.iter().next(), Some(Header::new("x-key", b"a b")));
    }

    #[test]
    fn limits_count_duplicates_and_all_wire_bytes() {
        let fields = [Header::new("x", b"a"), Header::new("x", b"bc")];
        let mut limits = Limits {
            max_header_count: 2,
            max_header_bytes: 5,
            ..Limits::default()
        };
        assert_eq!(limits.check_headers(fields), Ok(()));
        limits.max_header_count -= 1;
        assert_eq!(limits.check_headers(fields), Err(MetadataError::Limit));
        limits.max_header_count += 1;
        limits.max_header_bytes -= 1;
        assert_eq!(limits.check_headers(fields), Err(MetadataError::Limit));
    }
}
