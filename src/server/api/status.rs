//! The one place that maps error types to HTTP status codes.

use axum::http::StatusCode;

use super::decode::DecodeError;
use crate::engine::{QueryError, WriteError};
use crate::server::query_executor::QueryExecutorError;

pub(super) fn write_error_status(write_error: &WriteError) -> StatusCode {
    match write_error {
        WriteError::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        WriteError::Unavailable(_) | WriteError::Overloaded { .. } => {
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

pub(super) fn query_error_status(query_error: &QueryError) -> StatusCode {
    match query_error {
        QueryError::InvalidTimeRange { .. } => StatusCode::BAD_REQUEST,
        QueryError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
        QueryError::Unavailable(_) | QueryError::Cancelled(_) => StatusCode::SERVICE_UNAVAILABLE,
        QueryError::TooManySamples(_) => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

pub(super) fn decode_error_status(decode_error: &DecodeError) -> StatusCode {
    match decode_error {
        DecodeError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        DecodeError::Snappy(_)
        | DecodeError::Truncated
        | DecodeError::Varint
        | DecodeError::WireType(..)
        | DecodeError::Utf8
        | DecodeError::EmptyLabelName
        | DecodeError::DuplicateLabel(_)
        | DecodeError::NegativeTimestamp(_)
        | DecodeError::Labels(_) => StatusCode::BAD_REQUEST,
    }
}

pub(super) fn query_executor_error_status(query_executor_error: &QueryExecutorError) -> StatusCode {
    match query_executor_error {
        QueryExecutorError::ShutDown
        | QueryExecutorError::Overloaded
        | QueryExecutorError::TimedOut
        | QueryExecutorError::QueueTimedOut => StatusCode::SERVICE_UNAVAILABLE,
        QueryExecutorError::Panicked => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
