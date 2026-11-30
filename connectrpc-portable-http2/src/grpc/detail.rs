use alloc::{format, string::String, vec::Vec};

use base64::{
    Engine,
    alphabet::STANDARD,
    engine::{DecodePaddingMode, GeneralPurpose, general_purpose::NO_PAD},
};
use buffa::{DecodeError, Message};
use buffa_types::google::protobuf::Any;
use connectrpc_portable::{
    ErrorDetail, Limits, MetadataError, Status,
    streaming::{CallError, ProtocolError},
};
use connectrpc_types::google::rpc::Status as RichStatus;

use super::{GrpcError, invalid};
use crate::Error;

const BINARY: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    NO_PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

fn exhausted() -> CallError<Error> {
    ProtocolError::from(MetadataError::Limit).into()
}

fn decode(value: &[u8], budget: usize) -> Result<Vec<u8>, CallError<Error>> {
    if base64::encoded_len(budget, true).is_some_and(|max| value.len() > max) {
        return Err(exhausted());
    }
    let bytes = BINARY
        .decode(value)
        .map_err(|_| invalid(GrpcError::Status))?;
    if bytes.len() > budget {
        return Err(exhausted());
    }
    Ok(bytes)
}

pub(super) fn validate(value: &[u8], limits: &Limits) -> Result<(), CallError<Error>> {
    decode(value, limits.max_error_bytes.min(limits.max_header_bytes))?;
    Ok(())
}

pub(super) fn parse(value: &[u8], limits: &Limits) -> Result<Vec<ErrorDetail>, CallError<Error>> {
    let bytes = decode(value, limits.max_error_bytes)?;
    let rich: RichStatus = match limits.decode.decode_from_slice(&bytes) {
        Ok(rich) => rich,
        Err(
            DecodeError::MessageTooLarge
            | DecodeError::RecursionLimitExceeded
            | DecodeError::ElementMemoryLimitExceeded
            | DecodeError::UnknownFieldLimitExceeded,
        ) => return Err(exhausted()),
        // The numeric status and opaque trailing value remain available if
        // the peer's bytes cannot be interpreted as google.rpc.Status.
        Err(_) => return Ok(Vec::new()),
    };
    Ok(rich
        .details
        .into_iter()
        .map(|any| {
            let mut type_name = any.type_url;
            if let Some(separator) = type_name.rfind('/') {
                type_name = type_name.split_off(separator + 1);
            }
            ErrorDetail {
                type_name,
                value: BINARY.encode(any.value),
                debug: None,
            }
        })
        .collect())
}

pub(super) fn encode(
    status: &Status,
    code: i32,
    limits: &Limits,
) -> Result<Option<String>, CallError<Error>> {
    if status.details.is_empty() {
        return Ok(None);
    }
    let budget = limits.max_error_bytes.min(limits.max_header_bytes);
    let message = status.message.as_deref().unwrap_or_default();
    let mut remaining = budget.checked_sub(message.len()).ok_or_else(exhausted)?;
    let mut rich = RichStatus {
        code,
        message: message.into(),
        ..Default::default()
    };
    for detail in &status.details {
        let prefix = if detail.type_name.contains('/') {
            ""
        } else {
            "type.googleapis.com/"
        };
        // Each Any has at least the tag and length of its enclosing field.
        remaining = remaining
            .checked_sub(prefix.len())
            .and_then(|left| left.checked_sub(detail.type_name.len()))
            .and_then(|left| left.checked_sub(2))
            .ok_or_else(exhausted)?;
        let value = decode(detail.value.as_bytes(), remaining)?;
        remaining -= value.len();
        rich.details.push(Any {
            type_url: format!("{prefix}{}", detail.type_name),
            value: value.into(),
            ..Default::default()
        });
    }
    let mut bytes = Vec::new();
    rich.try_encode_bounded(u32::try_from(budget).unwrap_or(u32::MAX), &mut bytes)
        .map_err(|_| exhausted())?;
    Ok(Some(BINARY.encode(bytes)))
}
