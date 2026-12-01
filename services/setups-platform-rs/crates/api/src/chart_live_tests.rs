use super::*;
use axum::{Json, Router, body::Body, http::Request, routing::get};
use http_body_util::BodyExt;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering as AtomicOrdering},
};
use tower::ServiceExt;

fn minute(at: i64, volume: &str, confirmed: bool) -> ChartLiveMinute {
    ChartLiveMinute {
        open_at: at,
        close_at: at + 60,
        open: "1.000000000000000001".into(),
        high: "3".into(),
        low: "1".into(),
        close: "2".into(),
        volume: volume.into(),
        turnover: volume.into(),
        confirmed,
        source_at_ms: at * 1000 + 1,
        received_at_ms: at * 1000 + 1,
    }
}

#[test]
fn one_minute_and_five_minute_replace_cumulative_values_and_close_the_same_key() {
    let mut rows = BTreeMap::new();
    for at in [0, 60, 120, 180] {
        rows.insert(at, minute(at, "1", true));
    }
    rows.insert(240, minute(240, "8", false));
    let first = project(&rows, "5m", 270).unwrap();
    assert_eq!(first[0].volume, "12");
    assert!(!first[0].confirmed);
    assert!(first[0].complete);
    rows.insert(240, minute(240, "11", false));
    assert_eq!(
        project(&rows, "1m", 280).unwrap().last().unwrap().volume,
        "11"
    );
    let second = project(&rows, "5m", 280).unwrap();
    assert_eq!(second[0].volume, "15");
    assert_eq!(first[0].open_at, second[0].open_at);
    rows.insert(240, minute(240, "13", true));
    let closed = project(&rows, "5m", 300).unwrap();
    assert_eq!(closed[0].volume, "17");
    assert!(closed[0].confirmed);
    assert_eq!(closed[0].open_at, 0);
    rows.insert(300, minute(300, "2", false));
    let next = project(&rows, "5m", 310).unwrap();
    assert_eq!(next.len(), 2);
    assert_eq!(next[1].open_at, 300);
    assert_eq!(next[1].volume, "2");
}

#[test]
fn partial_buckets_and_full_precision_arithmetic_are_explicit() {
    let rows = BTreeMap::from([
        (0, minute(0, "0.100000000000000000001", true)),
        (120, minute(120, "0.200000000000000000002", true)),
    ]);
    let bars = project(&rows, "5m", 300).unwrap();
    assert_eq!(bars[0].volume, "0.300000000000000000003");
    assert!(!bars[0].complete);
    assert!(bars[0].confirmed);
    assert_eq!(
        add(&"9".repeat(128), "1").unwrap(),
        format!("1{}", "0".repeat(128))
    );
    assert_eq!(compare("0001.20", "1.2"), Ordering::Equal);
    assert_eq!(add("000.00", "0").unwrap(), "0");
}

struct Source {
    snapshot: Mutex<Value>,
    saved: Vec<Value>,
    calls: AtomicUsize,
}
struct Fixture {
    app: Router,
    state: Arc<ChartState>,
    source: Arc<Source>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn live_source(State(source): State<Arc<Source>>, headers: HeaderMap) -> Json<Value> {
    assert_eq!(headers["x-api-key"], "source-test-secret");
    source.calls.fetch_add(1, AtomicOrdering::SeqCst);
    Json(source.snapshot.lock().unwrap().clone())
}
async fn saved_source(
    State(source): State<Arc<Source>>,
    headers: HeaderMap,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Json<Value> {
    assert_eq!(headers["x-api-key"], "source-test-secret");
    assert_eq!(query["limit"], "10");
    let from = query["fromUnix"].parse::<i64>().unwrap();
    let to = query["toUnix"].parse::<i64>().unwrap();
    assert!(to - from <= 600);
    let candles = source
        .saved
        .iter()
        .filter(|row| {
            row["openTimeUnix"]
                .as_i64()
                .is_some_and(|at| at >= from && at < to)
        })
        .collect::<Vec<_>>();
    Json(json!({"candles": candles, "nextCursorUnix": null}))
}
async fn fixture() -> Fixture {
    let now = crate::now_ms();
    let at = now.div_euclid(60_000) * 60;
    let mut current = minute(at, "8", false);
    current.source_at_ms = now;
    current.received_at_ms = now;
    let saved = ((at.div_euclid(300) * 300 - 300)..at).step_by(60).map(|time| json!({
        "instrumentId": 7, "source": "bybit", "openTimeUnix": time, "open": "1.000000000000000001",
        "high": "3", "low": "1", "close": "2", "volume": "1", "quoteTurnover": "1"
    })).collect();
    let source = Arc::new(Source {
        snapshot: Mutex::new(json!({"version": 1, "instrumentId": 7,
        "epoch": "fixture-epoch", "revision": "1", "status": "fresh", "reason": null,
        "checkedAtMs": now, "minutes": [current]})),
        saved,
        calls: AtomicUsize::new(0),
    });
    let app = Router::new()
        .route("/v1/chart/live", get(live_source))
        .route("/v1/candles", get(saved_source))
        .with_state(source.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let state = Arc::new(ChartState::new(
        Arc::new(crate::SessionAuth::new(&["chart-test-key".into()])),
        setups_mdclient::MarketDataClient::new(format!("http://{address}"), "source-test-secret"),
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap(),
    ));
    Fixture {
        app: super::super::chart_router(state.clone()),
        state,
        source,
        server,
    }
}
async fn connect(f: &Fixture, timeframe: &str, auth: bool) -> Response {
    let mut request = Request::builder().uri(format!(
        "/v1/chart/live?instrumentId=7&timeframe={timeframe}"
    ));
    if auth {
        request = request.header("x-api-key", "chart-test-key");
    }
    f.app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}
async fn event(body: &mut Body) -> (String, Value) {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(8), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Ok(bytes) = frame.into_data() else {
            continue;
        };
        let text = std::str::from_utf8(&bytes).unwrap();
        if text.starts_with(':') {
            continue;
        }
        let name = text
            .lines()
            .find_map(|line| {
                line.strip_prefix("event: ")
                    .or_else(|| line.strip_prefix("event:"))
            })
            .unwrap()
            .trim()
            .to_owned();
        let data = text
            .lines()
            .find_map(|line| {
                line.strip_prefix("data: ")
                    .or_else(|| line.strip_prefix("data:"))
            })
            .unwrap();
        return (name, serde_json::from_str(data).unwrap());
    }
}
fn assert_candle(value: &Value) {
    for field in [
        "openAt",
        "closeAt",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "turnover",
        "confirmed",
        "complete",
    ] {
        assert!(value.get(field).is_some(), "missing {field}: {value}");
    }
    assert_eq!(value.as_object().unwrap().len(), 10);
}

#[tokio::test]
async fn sse_auth_scope_and_capacity_precede_any_source_access() {
    let f = fixture().await;
    assert_eq!(
        connect(&f, "1m", false).await.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        connect(&f, "1h", true).await.status(),
        StatusCode::BAD_REQUEST
    );
    let permit = f
        .state
        .live_requests
        .clone()
        .acquire_many_owned(32)
        .await
        .unwrap();
    assert_eq!(
        connect(&f, "1m", true).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(f.source.calls.load(AtomicOrdering::SeqCst), 0);
    drop(permit);
}

#[tokio::test]
async fn sse_exact_snapshot_candle_status_order_and_abort_cleanup() {
    let f = fixture().await;
    let response = connect(&f, "1m", true).await;
    assert!(
        response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    assert_eq!(response.headers()["x-accel-buffering"], "no");
    assert_eq!(f.state.live_requests.available_permits(), 31);
    let mut body = response.into_body();
    let (kind, snapshot) = event(&mut body).await;
    assert_eq!(kind, "snapshot");
    assert_eq!(snapshot["version"], 1);
    assert_eq!(snapshot["instrumentId"], 7);
    assert_eq!(snapshot["timeframe"], "1m");
    assert!(snapshot.get("bars").is_none());
    let through = snapshot["closedThrough"].as_i64().unwrap();
    assert!(through >= 0 && through % 60 == 0);
    for candle in snapshot["candles"].as_array().unwrap() {
        assert_candle(candle);
        if candle["confirmed"] == true {
            assert!(candle["closeAt"].as_i64().unwrap() <= through);
        } else {
            assert!(candle["openAt"].as_i64().unwrap() >= through);
        }
    }
    let (kind, status) = event(&mut body).await;
    assert_eq!(kind, "status");
    assert_eq!(status["status"], "live");
    assert!(status.get("reason").is_none());
    {
        let mut source = f.source.snapshot.lock().unwrap();
        source["revision"] = json!("2");
        source["minutes"][0]["volume"] = json!("11");
        source["minutes"][0]["turnover"] = json!("11");
    }
    let (kind, update) = event(&mut body).await;
    assert_eq!(kind, "candle");
    assert_candle(&update["candle"]);
    assert_eq!(update["candle"]["volume"], "11");
    assert!(update.get("bar").is_none());
    drop(body);
    assert_eq!(f.state.live_requests.available_permits(), 32);
    let stopped = f.source.calls.load(AtomicOrdering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(f.source.calls.load(AtomicOrdering::SeqCst), stopped);
}

#[tokio::test]
async fn sse_five_minute_seed_and_current_minute_are_never_counted_twice() {
    let f = fixture().await;
    let mut body = connect(&f, "5m", true).await.into_body();
    let (_, snapshot) = event(&mut body).await;
    let at = f.source.snapshot.lock().unwrap()["minutes"][0]["openAt"]
        .as_i64()
        .unwrap();
    let prefix = (at % 300) / 60;
    let candles = snapshot["candles"].as_array().unwrap();
    assert!(candles.len() <= 2);
    assert_eq!(snapshot["closedThrough"], at.div_euclid(300) * 300);
    assert_eq!(candles.last().unwrap()["volume"], (prefix + 8).to_string());
    assert_eq!(candles[0]["volume"], "5");
    assert_eq!(candles[0]["confirmed"], true);
    event(&mut body).await;
    {
        let mut source = f.source.snapshot.lock().unwrap();
        source["revision"] = json!("2");
        source["minutes"][0]["volume"] = json!("11");
        source["minutes"][0]["turnover"] = json!("11");
    }
    let (kind, updated) = event(&mut body).await;
    assert_eq!(kind, "candle");
    assert_eq!(updated["candle"]["volume"], (prefix + 11).to_string());
}

#[tokio::test]
async fn recovery_resnapshots_before_more_candles_and_empty_watermark_is_valid() {
    let f = fixture().await;
    {
        let mut source = f.source.snapshot.lock().unwrap();
        source["status"] = json!("unavailable");
        source["reason"] = json!("waiting_source");
        source["minutes"] = json!([]);
    }
    let mut body = connect(&f, "5m", true).await.into_body();
    let (kind, initial) = event(&mut body).await;
    assert_eq!(kind, "snapshot");
    assert!(
        initial["closedThrough"]
            .as_i64()
            .is_some_and(|at| at >= 0 && at % 300 == 0)
    );
    assert_eq!(event(&mut body).await.1["status"], "unavailable");
    {
        let mut source = f.source.snapshot.lock().unwrap();
        source["status"] = json!("fresh");
        source["reason"] = Value::Null;
        source["revision"] = json!("2");
        let now = crate::now_ms();
        let mut row = minute(now.div_euclid(60_000) * 60, "1", false);
        row.source_at_ms = now;
        row.received_at_ms = now;
        source["minutes"] = json!([row]);
    }
    assert_eq!(event(&mut body).await.0, "snapshot");
    assert_eq!(event(&mut body).await.1["status"], "live");
}

#[test]
fn source_contract_rejects_unknown_shapes_versions_hostile_timestamps_and_order() {
    let now = crate::now_ms();
    let at = now.div_euclid(60_000) * 60;
    let mut row = minute(at, "1", false);
    row.source_at_ms = now;
    row.received_at_ms = now;
    let valid = json!({"version": 1, "instrumentId": 7, "epoch": "e", "revision": "1", "status": "fresh", "reason": null, "checkedAtMs": now, "minutes": [row]});
    let snapshot: ChartLiveSnapshot = serde_json::from_value(valid.clone()).unwrap();
    snapshot.validate(7, now).unwrap();
    for (field, value) in [
        ("version", json!(2)),
        ("status", json!("live")),
        ("instrumentId", json!(8)),
        ("extra", json!(true)),
    ] {
        let mut bad = valid.clone();
        bad[field] = value;
        assert!(
            serde_json::from_value::<ChartLiveSnapshot>(bad)
                .map_or(true, |snapshot| snapshot.validate(7, now).is_err())
        );
    }
    let mut bad = valid.clone();
    bad["minutes"][0]["openAt"] = json!(i64::MAX);
    assert!(
        serde_json::from_value::<ChartLiveSnapshot>(bad)
            .unwrap()
            .validate(7, now)
            .is_err()
    );
    let mut bad = valid;
    bad["minutes"].as_array_mut().unwrap().push(json!(row));
    assert!(
        serde_json::from_value::<ChartLiveSnapshot>(bad)
            .unwrap()
            .validate(7, now)
            .is_err()
    );
}
