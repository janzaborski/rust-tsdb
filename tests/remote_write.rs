use std::num::NonZeroUsize;
use std::sync::Arc;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use snap::raw::Encoder;
use tempfile::TempDir;
use tower::ServiceExt;
use tsdb::{
    ApiConfig, DEFAULT_MAX_QUEUED_QUERIES, DEFAULT_QUERY_TIMEOUT, Db, DbConfig, QueryExecutor,
    QueryRuntime, router,
};

const WRITE_REQUEST: &str = "application/x-protobuf; proto=prometheus.WriteRequest";
type Labels<'a> = &'a [(&'a str, &'a [u8])];

fn varint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        bytes.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

fn message(bytes: &mut Vec<u8>, field: u8, value: &[u8]) {
    bytes.push((field << 3) | 2);
    varint(bytes, value.len() as u64);
    bytes.extend_from_slice(value);
}

// Prometheus Remote Write v1. The repeated fields are encoded independently of TSDB's decoder.
fn series(request: &mut Vec<u8>, labels: Labels<'_>, samples: &[(i64, f64)]) {
    let mut time_series = Vec::new();
    for (name, value) in labels {
        let mut label = Vec::new();
        message(&mut label, 1, name.as_bytes());
        message(&mut label, 2, value);
        message(&mut time_series, 1, &label);
    }
    for (timestamp, value) in samples {
        let mut sample = vec![0x09]; // Field 1, fixed64.
        sample.extend_from_slice(&value.to_le_bytes());
        sample.push(0x10); // Field 2, varint.
        varint(&mut sample, *timestamp as u64);
        message(&mut time_series, 2, &sample);
    }
    message(request, 1, &time_series);
}

fn snappy(bytes: &[u8]) -> Vec<u8> {
    Encoder::new().compress_vec(bytes).unwrap()
}

async fn write(
    app: &Router,
    content_type: &str,
    encoding: &str,
    body: Vec<u8>,
) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/write")
                .header("content-type", content_type)
                .header("content-encoding", encoding)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

/// A router over a fresh database, with the query runtime and the directory it
/// needs. Bind all three: dropping the runtime fails queries, and dropping the
/// directory deletes it under the open database.
fn app() -> (TempDir, QueryRuntime, Router) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(DbConfig::new(dir.path())).unwrap();
    let query_runtime = QueryRuntime::build(
        NonZeroUsize::MIN,
        DEFAULT_MAX_QUEUED_QUERIES,
        DEFAULT_QUERY_TIMEOUT,
    )
    .unwrap();
    let router = router(
        Arc::new(db),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    (dir, query_runtime, router)
}

async fn read(app: &Router) -> Value {
    let response = app
        .clone()
        .oneshot(Request::get("/debug/read").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    body["data"]["result"]
        .as_array_mut()
        .unwrap()
        .sort_by_key(|series| series["metric"]["host"].as_str().unwrap().to_owned());
    body
}

#[tokio::test]
async fn remote_write_preserves_samples_and_canonicalizes_label_order() {
    let (_dir, _query_runtime, app) = app();
    let mut request = Vec::new();
    series(
        &mut request,
        &[("host", b"a"), ("__name__", b"temperature")],
        &[(1250, -2.5), (2000, 3.25)],
    );
    series(
        &mut request,
        &[("__name__", b"temperature"), ("host", b"b")],
        &[(1250, 7.0)],
    );
    assert_eq!(
        write(&app, WRITE_REQUEST, "snappy", snappy(&request)).await,
        (StatusCode::NO_CONTENT, String::new())
    );

    request.clear();
    series(
        &mut request,
        &[("__name__", b"temperature"), ("host", b"a")],
        &[(3000, 5.0)],
    );
    assert_eq!(
        write(&app, "application/x-protobuf", "Snappy", snappy(&request)).await,
        (StatusCode::NO_CONTENT, String::new())
    );
    assert_eq!(
        read(&app).await,
        json!({
            "status":"success",
            "data":{"resultType":"matrix","result":[
                {"metric":{"__name__":"temperature","host":"a"},"values":[[1.25,"-2.5"],[2.0,"3.25"],[3.0,"5"]]},
                {"metric":{"__name__":"temperature","host":"b"},"values":[[1.25,"7"]]}
            ]}
        })
    );
}

#[tokio::test]
async fn remote_write_ignores_unknown_protobuf_fields_and_series_without_samples() {
    let (_dir, _query_runtime, app) = app();

    // Field 15 is unknown at each level. Exercise each supported wire encoding.
    let mut name = vec![0x78, 0x96, 0x01]; // Varint 150.
    message(&mut name, 1, b"__name__");
    message(&mut name, 2, b"temperature");
    let mut label = Vec::new();
    message(&mut label, 1, b"host");
    message(&mut label, 2, b"a");

    let mut sample = vec![0x79]; // Fixed64.
    sample.extend_from_slice(&123_u64.to_le_bytes());
    sample.push(0x09);
    sample.extend_from_slice(&7.5_f64.to_le_bytes());
    sample.push(0x10);
    varint(&mut sample, 1250);

    let mut time_series = vec![0x7d]; // Fixed32.
    time_series.extend_from_slice(&456_u32.to_le_bytes());
    message(&mut time_series, 1, &name);
    message(&mut time_series, 1, &label);
    message(&mut time_series, 2, &sample);

    let mut request = Vec::new();
    message(&mut request, 15, b"extra field");
    series(
        &mut request,
        &[("__name__", b"temperature"), ("host", b"empty")],
        &[],
    );
    message(&mut request, 1, &time_series);

    assert_eq!(
        write(&app, WRITE_REQUEST, "snappy", snappy(&request)).await,
        (StatusCode::NO_CONTENT, String::new())
    );
    assert_eq!(
        read(&app).await["data"]["result"],
        json!([{"metric":{"__name__":"temperature","host":"a"},"values":[[1.25,"7.5"]]}])
    );
}

#[tokio::test]
async fn remote_write_rejects_bad_headers_and_payloads_without_ingesting() {
    let (_dir, _query_runtime, app) = app();
    let mut seed = Vec::new();
    series(
        &mut seed,
        &[("__name__", b"temperature"), ("host", b"seed")],
        &[(1000, 7.0)],
    );
    assert_eq!(
        write(&app, WRITE_REQUEST, "snappy", snappy(&seed)).await.0,
        StatusCode::NO_CONTENT
    );
    let before = read(&app).await;

    let mut valid = Vec::new();
    series(
        &mut valid,
        &[("__name__", b"temperature"), ("host", b"extra")],
        &[(2000, 9.0)],
    );
    for (content_type, encoding, error) in [
        ("application/json", "snappy", "unsupported content type"),
        (
            "application/x-protobuf; proto=io.prometheus.write.v2.Request",
            "snappy",
            "unsupported content type",
        ),
        (WRITE_REQUEST, "gzip", "expected Content-Encoding"),
    ] {
        let (status, body) = write(&app, content_type, encoding, snappy(&valid)).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{body}");
        assert!(body.contains(error), "{body}");
        assert_eq!(read(&app).await, before);
    }

    for (body, error) in [
        (vec![0xff], "snappy:"),
        (snappy(&[0x0a, 0x04, 0x00]), "truncated message"),
        (snappy(&[0x08, 0x01]), "unexpected wire type"),
        (snappy(&[0xff; 10]), "malformed varint"),
    ] {
        let (status, body) = write(&app, WRITE_REQUEST, "snappy", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains(error), "{body}");
        assert_eq!(read(&app).await, before);
    }

    let invalid_series: [(Labels<'_>, i64, &str); 4] = [
        (
            &[("host", b"a"), ("host", b"b")],
            2000,
            "duplicate label name",
        ),
        (&[("", b"a")], 2000, "empty label name"),
        (&[("host", b"\xff")], 2000, "invalid UTF-8"),
        (&[("host", b"a")], -1, "negative timestamp"),
    ];
    for (labels, timestamp, error) in invalid_series {
        let mut request = valid.clone(); // A malformed later series must reject the entire batch.
        series(&mut request, labels, &[(timestamp, 10.0)]);
        let (status, body) = write(&app, WRITE_REQUEST, "snappy", snappy(&request)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains(error), "{body}");
        assert_eq!(read(&app).await, before);
    }

    assert_eq!(
        write(&app, WRITE_REQUEST, "snappy", snappy(&valid)).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        read(&app).await["data"]["result"],
        json!([
            {"metric":{"__name__":"temperature","host":"extra"},"values":[[2.0,"9"]]},
            {"metric":{"__name__":"temperature","host":"seed"},"values":[[1.0,"7"]]}
        ])
    );
}

#[tokio::test]
async fn remote_write_enforces_compressed_and_decompressed_limits() {
    let (_dir, _query_runtime, app) = app();
    let (status, _) = write(&app, WRITE_REQUEST, "snappy", vec![0; (16 << 20) + 1]).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    let oversized = snappy(&vec![0; (32 << 20) + 1]);
    assert!(oversized.len() < 16 << 20);
    let (status, body) = write(&app, WRITE_REQUEST, "snappy", oversized).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert!(body.contains("more than the limit"), "{body}");
    assert_eq!(read(&app).await["data"]["result"], json!([]));

    let mut request = Vec::new();
    series(
        &mut request,
        &[("__name__", b"temperature"), ("host", b"a")],
        &[(1000, 7.0)],
    );
    assert_eq!(
        write(&app, WRITE_REQUEST, "snappy", snappy(&request))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        read(&app).await["data"]["result"],
        json!([
            {"metric":{"__name__":"temperature","host":"a"},"values":[[1.0,"7"]]}
        ])
    );
}
