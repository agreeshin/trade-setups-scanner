use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::json;
use setups_mdclient::ApiCandleSource;
use setups_replay::{CandleSource, CandleSourceQuery};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Captured = Arc<Mutex<Vec<(Option<String>, HashMap<String, String>)>>>;

async fn candles_handler(
    State(captured): State<Captured>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> (StatusCode, Json<serde_json::Value>) {
    let api_key = headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    captured
        .lock()
        .expect("capture lock")
        .push((api_key, params.clone()));
    if headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        != Some("test-key")
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid api key" })),
        );
    }
    if params.contains_key("afterUnix") {
        (
            StatusCode::OK,
            Json(json!({
                "candles": [
                    { "openTimeUnix": 200, "open": "1", "high": "2", "low": "0.5", "close": "1.5", "volume": "9", "quoteTurnover": "13.5" }
                ],
                "nextCursorUnix": null
            })),
        )
    } else {
        (
            StatusCode::OK,
            Json(json!({
                "candles": [
                    { "openTimeUnix": 100, "open": "1", "high": "2", "low": "0.5", "close": "1.25", "volume": "8", "quoteTurnover": "10" }
                ],
                "nextCursorUnix": 100
            })),
        )
    }
}

async fn spawn_server() -> (String, Captured) {
    let captured: Captured = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local address");
    let app = Router::new()
        .route("/v1/candles", get(candles_handler))
        .with_state(captured.clone());
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("server serves");
    });
    (format!("http://{addr}"), captured)
}

#[tokio::test]
async fn pressure_is_shared_by_clones_without_changing_candle_reads() {
    use setups_mdclient::{CandlesQuery, MarketDataClient, TailBatchQuery};
    use std::time::Duration;
    let app = Router::new()
        .route("/v1/candles", get(|Query(params): Query<HashMap<String, String>>| async move {
            let value = if params.contains_key("afterUnix") { "bad" } else { "1" };
            ([("x-fresh-pressure", value)], Json(json!({"candles": [], "nextCursorUnix": null})))
        }))
        .route("/v1/candles/tail-batch", axum::routing::post(|| async {
            ([("x-fresh-pressure", "0")], Json(json!({"checkedAt":"now", "instruments":[{
                "instrumentId":42, "status":"not_found", "candles":[],
                "missingRanges":[{"fromUnix":0,"toUnix":60}]
            }]})))
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let pressure = setups_mdclient::FreshPressure::default();
    let client = MarketDataClient::new(&url, "test-key").with_fresh_pressure(pressure.clone());
    let adaptive = MarketDataClient::new(&url, "test-key").with_fresh_pressure(pressure.clone());
    let independent = MarketDataClient::new(&url, "test-key");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let query = CandlesQuery { instrument_id: 42, from_unix: 0, to_unix: 60, after_unix: None, limit: None };
    let timeout = Duration::from_secs(2);
    assert!(client.candles(&query, timeout).await.unwrap().candles.is_empty());
    assert_eq!(client.fresh_pressure().overloaded(), Some(true));
    assert_eq!(adaptive.fresh_pressure().overloaded(), Some(true));
    assert_eq!(independent.fresh_pressure().overloaded(), None);
    adaptive.clone().tail_batch(&TailBatchQuery { instrument_ids: vec![42], from_unix: 0, to_unix: 60 }).await.unwrap();
    assert_eq!(pressure.overloaded(), Some(false));
    independent.candles(&query, timeout).await.unwrap();
    assert_eq!(independent.fresh_pressure().overloaded(), Some(true));
    assert_eq!(client.fresh_pressure().overloaded(), Some(false));
    client.candles(&CandlesQuery { after_unix: Some(0), ..query }, timeout).await.unwrap();
    assert_eq!(client.fresh_pressure().overloaded(), None);
    server.abort();
}

#[tokio::test]
async fn api_candle_source_reads_pages_and_maps_bars() {
    let (base_url, captured) = spawn_server().await;
    let source = ApiCandleSource::new(base_url, "test-key", 42);

    let page_one = source
        .read(&CandleSourceQuery {
            from_unix: 0,
            to_unix: 1000,
            after_unix: None,
            limit: Some(5000),
        })
        .await
        .expect("first page");
    assert_eq!(page_one.bars.len(), 1);
    assert_eq!(page_one.bars[0].open_time_unix, 100);
    assert_eq!(page_one.bars[0].close, "1.25");
    assert_eq!(page_one.bars[0].volume, "8");
    assert_eq!(page_one.bars[0].quote_turnover, "10");
    assert_eq!(page_one.next_cursor_unix, Some(100));

    let page_two = source
        .read(&CandleSourceQuery {
            from_unix: 0,
            to_unix: 1000,
            after_unix: Some(100),
            limit: Some(5000),
        })
        .await
        .expect("second page");
    assert_eq!(page_two.bars[0].quote_turnover, "13.5");
    assert_eq!(page_two.next_cursor_unix, None);

    let calls = captured.lock().expect("capture lock");
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].1.get("instrumentId").map(String::as_str),
        Some("42")
    );
    assert_eq!(calls[0].1.get("limit").map(String::as_str), Some("5000"));
    assert!(!calls[0].1.contains_key("afterUnix"));
    assert_eq!(calls[1].1.get("afterUnix").map(String::as_str), Some("100"));
}

#[tokio::test]
async fn api_candle_source_error_format_matches_ts() {
    let (base_url, _captured) = spawn_server().await;
    let source = ApiCandleSource::new(base_url, "wrong-key", 42);
    let error = source
        .read(&CandleSourceQuery {
            from_unix: 0,
            to_unix: 1000,
            after_unix: None,
            limit: None,
        })
        .await
        .expect_err("unauthorized request fails");
    assert!(
        error.starts_with("market data api 401"),
        "unexpected error text: {error}"
    );
}

#[tokio::test]
async fn coverage_range_preserves_verified_no_trade_counts_and_read_only_query() {
    let captured: Captured = Arc::new(Mutex::new(Vec::new()));
    let observed = captured.clone();
    let app = Router::new().route(
        "/v1/instruments/7/coverage-range",
        get(
            move |headers: HeaderMap, Query(params): Query<HashMap<String, String>>| {
                let observed = observed.clone();
                async move {
                    observed.lock().unwrap().push((
                        headers
                            .get("x-api-key")
                            .and_then(|value| value.to_str().ok())
                            .map(str::to_string),
                        params,
                    ));
                    Json(json!({
                        "instrumentId": 7, "fromUnix": 1_792_195_200, "toUnix": 1_794_873_600,
                        "splitUnix": 1_793_404_800, "expectedMinutes": 44_640,
                        "presentMinutes": 39_421, "verifiedMinutes": 5_219, "missingMinutes": 0,
                        "warmupExpectedMinutes": 20_160, "warmupPresentMinutes": 14_941,
                        "signalExpectedMinutes": 24_480, "signalPresentMinutes": 24_480,
                        "gaps": [{"fromUnix": 1_792_195_200, "toUnix": 1_792_508_340}],
                        "gapCount": 1, "offset": 0, "limit": 50, "checkedAt": "2026-11-17T09:48:00Z"
                    }))
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = setups_mdclient::MarketDataClient::new(
        format!("http://{}", listener.local_addr().unwrap()),
        "test-key",
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let coverage = client
        .coverage_range(7, 1_792_195_200, 1_794_873_600, 1_793_404_800, 0, 50)
        .await
        .expect("producer coverage response");
    assert_eq!(coverage.verified_minutes, 5_219);
    assert_eq!(coverage.missing_minutes, 0);
    assert_eq!(
        coverage.gap_count, 1,
        "physical candle gaps include verified no-trade minutes"
    );
    assert_eq!(
        serde_json::to_value(coverage).unwrap()["verifiedMinutes"],
        5_219
    );
    let calls = captured.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.as_deref(), Some("test-key"));
    for (key, value) in [
        ("fromUnix", "1792195200"),
        ("toUnix", "1794873600"),
        ("splitUnix", "1793404800"),
        ("offset", "0"),
        ("limit", "50"),
    ] {
        assert_eq!(calls[0].1.get(key).map(String::as_str), Some(value));
    }
    drop(calls);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn coverage_summary_proxy_preserves_building_stale_and_unknown_counts() {
    let payload = json!({"instruments":[
        {"instrumentId":1,"summaryStatus":"building","totalCandles":null,"missingMinutes":null,"verifiedMinutes":null,"summaryRevision":null,"sourceRevision":"81"},
        {"instrumentId":2,"summaryStatus":"stale","totalCandles":123,"missingMinutes":4,"verifiedMinutes":2,"summaryRevision":"79","sourceRevision":"80"},
        {"instrumentId":3,"summaryStatus":"fresh","totalCandles":0,"missingMinutes":0,"verifiedMinutes":0,"summaryRevision":"0","sourceRevision":"0"},
        {"instrumentId":4,"summaryStatus":"unavailable","totalCandles":null,"missingMinutes":null,"verifiedMinutes":null}
    ]});
    let saved = payload.clone();
    let app = Router::new().route("/v1/instruments/coverage-summary", get(move |headers: HeaderMap| {
        let saved = saved.clone();
        async move {
            assert_eq!(headers.get("x-api-key").unwrap(), "test-key");
            Json(saved)
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = setups_mdclient::MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "test-key");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
    let result = client.proxy("GET", "/instruments/coverage-summary", None).await;
    server.abort();
    let _ = server.await;
    assert_eq!(result.unwrap(), (200, Some(payload)), "the generic proxy needs no lossy coverage DTO or timeout increase");
}
