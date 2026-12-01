use super::*;
use axum::{body::Body, extract::OriginalUri, http::Request, routing::post};
use http_body_util::BodyExt;
use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tower::ServiceExt;

const PRICE: &str = "9007199254740993.000000000000000001";

#[derive(Default)]
struct Source {
    requests: Mutex<Vec<(String, Value)>>,
    changed: AtomicBool,
    heads: AtomicBool,
    partial_coverage: AtomicBool,
    raw_no_trade: AtomicBool,
    hostile_raw: AtomicBool,
    raw_times: Vec<i64>,
    latest: Option<i64>,
}

struct Fixture {
    app: Router,
    auth: Arc<SessionAuth>,
    source: Arc<Source>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn tail(
    State(source): State<Arc<Source>>,
    headers: HeaderMap,
    Json(query): Json<Value>,
) -> Json<Value> {
    assert_eq!(headers["x-api-key"], "market-test-key");
    source
        .requests
        .lock()
        .unwrap()
        .push(("tail".into(), query.clone()));
    let from = query["fromUnix"].as_i64().unwrap();
    let to = query["toUnix"].as_i64().unwrap();
    let previous = !query["readGuards"][0]["previous"].is_null();
    let guard = query.get("readGuards").map(|_| json!({
        "status": if previous && source.changed.load(Ordering::SeqCst) {"invalid"} else {"valid"},
        "token": {"epoch": "fixture-epoch", "revision": "9007199254740993"},
    }));
    Json(
        json!({"checkedAt": "2026-11-30T00:00:00Z", "instruments": [{
            "instrumentId": query["instrumentIds"][0], "status": "known",
            "latestStoredOpenTimeUnix": source.latest,
            "contiguousThroughOpenTimeUnix": null, "candles": [],
            "missingRanges": [{"fromUnix": from, "toUnix": to}], "readGuard": guard,
        }]}),
    )
}

fn ohlcv() -> Value {
    json!({"open": PRICE, "high": PRICE, "low": "1.000000000000000001", "close": PRICE,
        "volume": "2.0000", "quoteTurnover": "12345678901234567890.1200"})
}

async fn saved(
    State(source): State<Arc<Source>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    assert_eq!(headers["x-api-key"], "market-test-key");
    let aggregate = uri.path().contains("aggregates");
    let coverage = uri.path().ends_with("/coverage");
    source.requests.lock().unwrap().push((
        if aggregate { "aggregate" } else { "raw" }.into(),
        json!(query),
    ));
    let from = query["fromUnix"].parse::<i64>().unwrap();
    let to = query["toUnix"].parse::<i64>().unwrap();
    if !aggregate {
        if source.hostile_raw.load(Ordering::SeqCst) {
            let mut row = ohlcv();
            row["openTimeUnix"] = json!(i64::MAX);
            return Json(json!({"candles": [row], "nextCursorUnix": null}));
        }
        let candles = source
            .raw_times
            .iter()
            .filter(|at| **at >= from && **at < to)
            .map(|at| {
                let mut row = ohlcv();
                row["openTimeUnix"] = json!(at);
                row
            })
            .collect::<Vec<_>>();
        return Json(json!({"candles": candles, "nextCursorUnix": null}));
    }
    assert_eq!(query["includeCurrent"], "false");
    assert_eq!(
        query["includePartial"],
        if coverage { "true" } else { "false" }
    );
    let end = bounds(&query["timeframe"], from).unwrap().1;
    let candle = json!({"instrumentId": 7, "timeframe": query["timeframe"],
        "openTimeUnix": from, "endTimeUnix": end, "candle": ohlcv(),
        "timeClosed": true, "realComplete": true, "current": false,
        "quality": {"fixture": true, "missingMinutes": 0, "noTradeMinutes": 0}});
    let mut candles = vec![candle.clone()];
    if coverage && source.partial_coverage.load(Ordering::SeqCst) {
        candles[0]["realComplete"] = json!(false);
        candles[0]["quality"] = json!({"missingMinutes": 3, "noTradeMinutes": 2});
        candles.push(json!({"instrumentId": 7, "timeframe": query["timeframe"],
            "openTimeUnix": end, "endTimeUnix": bounds(&query["timeframe"], end).unwrap().1,
            "candle": null, "timeClosed": true, "realComplete": false, "current": false,
            "quality": {"missingMinutes": 0, "noTradeMinutes": 5}}));
    }
    Json(json!({"candles": candles,
        "heads": if source.heads.load(Ordering::SeqCst) {vec![json!({"current": true})]} else {vec![]},
        "snapshot": {"epoch": "fixture-epoch", "revision": "9007199254740993"},
        "nextCursorUnix": null, "checkedAt": "2026-11-30T00:00:00Z"}))
}

async fn raw_coverage(
    State(source): State<Arc<Source>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    assert_eq!(headers["x-api-key"], "market-test-key");
    source
        .requests
        .lock()
        .unwrap()
        .push(("coverage".into(), json!(query)));
    let from = query["fromUnix"].parse::<i64>().unwrap();
    let to = query["toUnix"].parse::<i64>().unwrap();
    let present = source
        .raw_times
        .iter()
        .filter(|at| **at >= from && **at < to)
        .count() as i64;
    let expected = (to - from) / 60;
    let verified = if source.raw_no_trade.load(Ordering::SeqCst) {
        1
    } else {
        0
    };
    Json(
        json!({"instrumentId": 7, "fromUnix": from, "toUnix": to, "splitUnix": from,
        "expectedMinutes": expected, "presentMinutes": present, "missingMinutes": expected - present - verified,
        "verifiedMinutes": verified, "warmupExpectedMinutes": 0, "warmupPresentMinutes": 0,
        "signalExpectedMinutes": expected, "signalPresentMinutes": present,
        "gaps": [], "gapCount": 0, "offset": 0, "limit": 1,
        "checkedAt": "2026-11-30T00:00:00Z"}),
    )
}

async fn fixture() -> Fixture {
    fixture_with_pool(
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://unused@127.0.0.1:1/unused_test")
            .unwrap(),
    )
    .await
}

async fn fixture_with_pool(pool: sqlx::PgPool) -> Fixture {
    let source = Arc::new(Source {
        raw_times: vec![120, 240, 60_000],
        latest: Some(60_000),
        ..Source::default()
    });
    let source_app = Router::new()
        .route("/v1/candles/tail-batch", post(tail))
        .route("/v1/candles", get(saved))
        .route(
            "/v1/instruments/{instrumentId}/coverage-range",
            get(raw_coverage),
        )
        .route("/v1/aggregates/candles", get(saved))
        .route("/v1/aggregates/coverage", get(saved))
        .with_state(source.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, source_app).await.unwrap();
    });
    let auth = Arc::new(SessionAuth::new(&["chart-test-key".into()]));
    let app = chart_router(Arc::new(ChartState::new(
        auth.clone(),
        MarketDataClient::new(format!("http://{address}"), "market-test-key"),
        pool,
    )));
    Fixture {
        app,
        auth,
        source,
        server,
    }
}

async fn request(app: &Router, uri: &str, authenticated: bool) -> (StatusCode, Value) {
    let mut builder = Request::builder().uri(uri);
    if authenticated {
        builder = builder.header("x-api-key", "chart-test-key");
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn auth_and_validation_run_before_market_reads() {
    let f = fixture().await;
    let (status, _) = request(&f.app, "/v1/chart/bars?instrumentId=nope", false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    for query in [
        "instrumentId=0&timeframe=1m&from=0&to=60",
        "instrumentId=7&timeframe=3m&from=0&to=60",
        "instrumentId=7&timeframe=1m&from=120&to=60",
        "instrumentId=7&timeframe=1m&from=120",
        "instrumentId=7&timeframe=1m&from=0&to=60060",
        "instrumentId=7&timeframe=1m&from=0&to=60&limit=0",
        "instrumentId=7&timeframe=1m&from=0&to=60&includeCurrent=true",
    ] {
        let (status, _) = request(&f.app, &format!("/v1/chart/bars?{query}"), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
    }
    assert!(f.source.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn raw_window_rounds_outward_preserves_decimals_and_reports_real_holes() {
    let f = fixture().await;
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=1m&from=121&to=241",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (body["from"].as_i64(), body["to"].as_i64()),
        (Some(120), Some(300))
    );
    assert_eq!(body["bars"].as_array().unwrap().len(), 2);
    assert_eq!(body["bars"][0]["openAt"], 120);
    assert_eq!(body["bars"][0]["closeAt"], 180);
    assert_eq!(body["bars"][0]["open"], PRICE);
    assert_eq!(body["bars"][0]["volume"], "2.0000");
    assert_eq!(body["bars"][0]["turnover"], "12345678901234567890.1200");
    assert_eq!(body["units"]["volume"], "base");
    assert_eq!(
        body["coverage"]["missingRanges"],
        json!([{"from": 180, "to": 240}])
    );
    assert_eq!(body["readVersion"]["revision"], "9007199254740993");
    assert!(body["nextCursor"].is_null());
    let recorded = f.source.requests.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0].0, "tail");
    assert_eq!(recorded[1].0, "raw");
    assert_eq!(recorded[2].0, "coverage");
    assert_eq!(
        recorded[3].1["readGuards"][0]["previous"]["revision"],
        "9007199254740993"
    );
}

#[tokio::test]
async fn latest_minute_window_ends_at_saved_history_not_wall_clock() {
    let f = fixture().await;
    let (status, body) = request(&f.app, "/v1/chart/bars?instrumentId=7&timeframe=1m", true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["mode"], "latest");
    assert_eq!(body["to"], 60_060);
    assert_eq!(body["from"], 48_060);
    assert_eq!(body["bars"][0]["openAt"], 60_000);
    assert_eq!(
        body["latestAnchor"],
        json!({"kind": "raw_watermark", "openAt": 60_000, "closeAt": 60_060})
    );
    assert_eq!(f.source.requests.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn latest_htf_anchors_before_the_raw_watermarks_incomplete_bucket() {
    let f = fixture().await;
    let (status, body) = request(&f.app, "/v1/chart/bars?instrumentId=7&timeframe=5m", true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["from"], 0);
    assert_eq!(body["to"], 60_000);
    assert_eq!(body["latestAnchor"]["closeAt"], 60_060);
    assert_eq!(f.source.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn hostile_raw_timestamp_fails_without_panicking_or_publishing() {
    let f = fixture().await;
    f.source.hostile_raw.store(true, Ordering::SeqCst);
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=1m&from=120&to=300",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert_eq!(body["error"], "invalid_market_data");
}

#[tokio::test]
async fn changed_raw_source_does_not_publish_a_mixed_window() {
    let f = fixture().await;
    f.source.changed.store(true, Ordering::SeqCst);
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=1m&from=120&to=300",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "chart_source_changed");
    assert!(body.get("bars").is_none());
}

#[tokio::test]
async fn raw_window_distinguishes_missing_minutes_from_verified_no_trade() {
    let f = fixture().await;
    f.source.raw_no_trade.store(true, Ordering::SeqCst);
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=1m&from=120&to=300",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["bars"].as_array().unwrap().len(), 2);
    assert_eq!(body["bars"][0]["complete"], true);
    assert_eq!(body["coverage"]["missingMinutes"], 0);
    assert_eq!(body["coverage"]["noTradeMinutes"], 1);
    assert_eq!(body["coverage"]["unknownRanges"], json!([]));
}

#[tokio::test]
async fn aggregate_coverage_retains_partial_real_bars_and_marks_unknown_whitespace() {
    let f = fixture().await;
    f.source.partial_coverage.store(true, Ordering::SeqCst);
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=1M&from=1706745600&to=1714521600",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["bars"].as_array().unwrap().len(), 1);
    assert_eq!(body["bars"][0]["complete"], false);
    assert_eq!(body["bars"][0]["quality"]["missingMinutes"], 3);
    assert_eq!(body["coverage"]["missingMinutes"], 3);
    assert_eq!(body["coverage"]["noTradeMinutes"], 7);
    assert_eq!(body["coverage"]["incompleteBars"], 2);
    assert_eq!(
        body["coverage"]["unknownRanges"],
        json!([{"from": 1_711_929_600, "to": 1_714_521_600}])
    );
}

#[tokio::test]
async fn month_history_uses_calendar_bounds_source_quality_and_no_heads() {
    let f = fixture().await;
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=1M&from=1707955201&to=1708387201",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["from"], 1_706_745_600); // 2024-02-01
    assert_eq!(body["to"], 1_709_251_200); // 2024-03-01, leap February
    assert_eq!(body["bars"][0]["closeAt"], 1_709_251_200);
    assert_eq!(
        body["bars"][0]["quality"],
        json!({"fixture": true, "missingMinutes": 0, "noTradeMinutes": 0})
    );
    assert_eq!(body["readVersion"]["kind"], "aggregate");
    let recorded = f.source.requests.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "aggregate");
    assert_eq!(recorded[0].1["timeframe"], "1M");
}

#[tokio::test]
async fn unexpected_source_heads_fail_closed() {
    let f = fixture().await;
    f.source.heads.store(true, Ordering::SeqCst);
    let (status, body) = request(
        &f.app,
        "/v1/chart/bars?instrumentId=7&timeframe=5m&from=300&to=600",
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["error"], "invalid_market_data");
}

#[test]
fn calendar_and_size_boundaries_are_exact() {
    assert_eq!(
        bounds("1w", 1_704_412_800).unwrap(),
        (1_704_067_200, 1_704_672_000)
    );
    assert_eq!(
        bounds("1M", 1_735_603_200).unwrap(),
        (1_733_011_200, 1_735_689_600)
    );
    let (from, to, limited) = latest_range("1M", 1_796_083_200, 200).unwrap();
    assert!(limited);
    assert!(to - from <= MAX_RANGE);
    let date_from = Utc.timestamp_opt(from, 0).unwrap();
    let date_to = Utc.timestamp_opt(to, 0).unwrap();
    assert_eq!(
        (date_to.year() - date_from.year()) * 12 + date_to.month() as i32
            - date_from.month() as i32,
        60
    );
    let mut query = BarsQuery {
        instrument_id: 7,
        timeframe: "1m".into(),
        from: None,
        to: None,
        limit: None,
    };
    assert_eq!(normalized_range(&query, 1, 60_000).unwrap(), (0, 60_000));
    assert!(normalized_range(&query, 0, 60_001).is_err());
    query.limit = Some(200);
    assert!(normalized_range(&query, 0, 12_001).is_err());
    for value in [PRICE, "0", "0.000", "0001.20"] {
        assert!(valid_decimal(value));
    }
    for value in ["", "1.", ".1", "-1", "1e3", "NaN", "1.2.3"] {
        assert!(!valid_decimal(value));
    }
}

#[path = "chart_workspace_tests.rs"]
mod workspace;
