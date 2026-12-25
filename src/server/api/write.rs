use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};

use super::ApiConfig;
use super::decode;
use super::status::{decode_error_status, write_error_status};
use crate::engine::metrics::Metric;
use crate::engine::{Db, WriteBatch, WriteError};

const OVERLOADED_RETRY_AFTER_SECONDS: u64 = 1;

pub(super) async fn remote_write(
    State(db): State<Arc<Db>>,
    State(api_config): State<ApiConfig>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(e) = check_remote_headers(&headers) {
        return e.into_response();
    }

    match decode::decompress(&body, api_config.max_decompressed_body_bytes.get())
        .and_then(|raw| decode::decode_write_request(&raw))
    {
        Ok(series) => write(&db, WriteBatch { series }).await,
        Err(decode_error) => {
            (decode_error_status(&decode_error), decode_error.to_string()).into_response()
        }
    }
}

fn check_remote_headers(headers: &HeaderMap) -> Result<(), (StatusCode, String)> {
    let value = |name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };

    let content_type = value(header::CONTENT_TYPE);
    let mut parts = content_type.split(';').map(str::trim);
    let supported = parts
        .next()
        .is_some_and(|media| media.eq_ignore_ascii_case("application/x-protobuf"))
        && parts
            .filter_map(|param| param.strip_prefix("proto="))
            .all(|proto| proto.trim_matches('"') == "prometheus.WriteRequest");

    if !supported {
        let msg = format!("unsupported content type {content_type:?}");
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, msg));
    }

    if !value(header::CONTENT_ENCODING).eq_ignore_ascii_case("snappy") {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected Content-Encoding: snappy".into(),
        ));
    }

    Ok(())
}

pub(super) async fn write(db: &Db, batch: WriteBatch) -> Response {
    db.metrics()
        .add(Metric::ClientSamples, batch.sample_count());

    match db.write(batch) {
        Ok(lsn) => {
            db.wait(lsn).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(write_error) => {
            let mut response =
                (write_error_status(&write_error), write_error.to_string()).into_response();

            if matches!(write_error, WriteError::Overloaded { .. }) {
                response.headers_mut().insert(
                    header::RETRY_AFTER,
                    HeaderValue::from(OVERLOADED_RETRY_AFTER_SECONDS),
                );
            }

            response
        }
    }
}
