use buffa::DecodeOptions;

/// Per-call wire and binary decoding limits for one endpoint.
///
/// Configure adapter-side HTTP parsing limits as well. Buffa's decoding
/// budgets cover specific costs and do not cap the entire global heap.
#[derive(Clone, Debug)]
pub struct Limits {
    /// Maximum request message size in bytes, for sending or receiving.
    pub max_request_bytes: usize,
    /// Maximum response message size in bytes, for sending or receiving.
    pub max_response_bytes: usize,
    /// Maximum wire bytes in a Connect JSON error or gRPC rich status message.
    pub max_error_bytes: usize,
    /// Maximum number of HTTP headers, counting repeated names separately.
    pub max_header_count: usize,
    /// Maximum total bytes in header names and values.
    pub max_header_bytes: usize,
    /// Additional budgets for decoding binary protobuf.
    pub decode: DecodeOptions,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_request_bytes: 8 * 1024,
            max_response_bytes: 8 * 1024,
            max_error_bytes: 4 * 1024,
            max_header_count: 32,
            max_header_bytes: 2 * 1024,
            decode: DecodeOptions::new()
                .with_recursion_limit(32)
                .with_unknown_field_limit(128)
                .with_element_memory_limit(64 * 1024),
        }
    }
}
