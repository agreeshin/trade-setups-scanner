use super::*;
use axum::{
    body::Body,
    extract::{OriginalUri, Query},
    http::Request as HttpRequest,
    routing::{get, post},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tower::ServiceExt;

#[derive(Default)]
struct Source {
    raw: Vec<Value>,
    aggregates: Vec<Value>,
    earliest: i64,
    requests: Mutex<Vec<(String, Value)>>,
    changed: AtomicBool,
    aggregate_changed: AtomicBool,
    bad_cursor: AtomicBool,
    hostile: AtomicBool,
    heads: AtomicBool,
    incomplete: AtomicBool,
}
struct Fixture {
    app: axum::Router,
    state: Arc<ChartState>,
    source: Arc<Source>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
fn candle(at: i64, high: &str, close: &str) -> Value {
    candle_low(at, "1", high, close)
}
fn candle_low(at: i64, low: &str, high: &str, close: &str) -> Value {
    json!({"instrumentId":7,"source":"bybit","openTimeUnix":at,
        "open":close,"high":high,"low":low,"close":close,"volume":"1","quoteTurnover":"2"})
}
fn aggregate(at: i64, end: i64, tf: &str, close: &str) -> Value {
    json!({"instrumentId":7,"timeframe":tf,"openTimeUnix":at,"endTimeUnix":end,
        "candle":{"open":close,"high":close,"low":"1","close":close,"volume":"1","quoteTurnover":"2"},
        "timeClosed":true,"realComplete":true,"current":false,"quality":{},"provenance":{"source":"saved-1m"}})
}
async fn tail(State(source): State<Arc<Source>>, Json(q): Json<Value>) -> Json<Value> {
    source
        .requests
        .lock()
        .unwrap()
        .push(("guard".into(), q.clone()));
    let changed =
        !q["readGuards"][0]["previous"].is_null() && source.changed.load(Ordering::SeqCst);
    Json(json!({"checkedAt":"2026-11-30T00:00:00Z","instruments":[{
        "instrumentId":7,"status":"known","earliestStoredOpenTimeUnix":source.earliest,
        "latestStoredOpenTimeUnix":source.raw.last().map(|r|r["openTimeUnix"].clone()),
        "contiguousThroughOpenTimeUnix":null,"candles":[],"missingRanges":[{"fromUnix":0,"toUnix":60}],
        "readGuard":{"status":if changed {"invalid"} else {"valid"},"token":{"epoch":"fixture-epoch","revision":"1"}}
    }]}))
}
async fn saved(
    State(source): State<Arc<Source>>,
    OriginalUri(uri): OriginalUri,
    Query(q): Query<HashMap<String, String>>,
) -> Json<Value> {
    let agg = uri.path().contains("aggregates");
    source
        .requests
        .lock()
        .unwrap()
        .push((if agg { "aggregate" } else { "raw" }.into(), json!(q)));
    let from: i64 = q["fromUnix"].parse().unwrap();
    let to: i64 = q["toUnix"].parse().unwrap();
    let after = q.get("afterUnix").map(|s| s.parse::<i64>().unwrap());
    let limit: usize = q["limit"].parse::<usize>().unwrap().min(if source.raw.len() > MAX_INPUTS { 5000 } else { 2 });
    let rows = if agg { &source.aggregates } else { &source.raw };
    // The fixture is ordered, except deliberately malformed small test cases.
    let candidates = if source.raw.len() > MAX_INPUTS && !agg {
        let start = rows.partition_point(|r| r["openTimeUnix"].as_i64().unwrap() < from.max(after.map_or(from, |at| at + 1)));
        &rows[start..]
    } else { rows.as_slice() };
    let mut rows: Vec<Value> = candidates
        .iter()
        .filter(|r| {
            let at = r["openTimeUnix"].as_i64().unwrap();
            at >= from && at < to && after.is_none_or(|after| at > after)
        })
        .take(limit + 1)
        .cloned()
        .collect();
    let more = rows.len() > limit;
    rows.truncate(limit);
    let mut next = if more {
        rows.last().map(|r| r["openTimeUnix"].clone())
    } else {
        None
    };
    if source.bad_cursor.load(Ordering::SeqCst) {
        next = Some(json!(to));
    }
    if source.hostile.load(Ordering::SeqCst) && !rows.is_empty() {
        rows.push(rows[0].clone());
    }
    if !agg {
        return Json(json!({"candles":rows,"nextCursorUnix":next}));
    }
    assert_eq!(q["includeCurrent"], "false");
    assert_eq!(q["includePartial"], "false");
    assert!(q.contains_key("cutoffUnix"));
    if source.incomplete.load(Ordering::SeqCst) && !rows.is_empty() {
        rows[0]["realComplete"] = json!(false);
    }
    let changed =
        q.contains_key("snapshotEpoch") && source.aggregate_changed.load(Ordering::SeqCst);
    Json(
        json!({"candles":rows,"heads":if source.heads.load(Ordering::SeqCst) {vec![json!({})]} else {vec![]},
        "snapshot":{"epoch":"fixture-epoch","revision":if changed {"2"} else {"1"}},
        "nextCursorUnix":next,"checkedAt":"2026-11-30T00:00:00Z"}),
    )
}
async fn fixture(raw: Vec<Value>, aggregates: Vec<Value>, earliest: i64) -> Fixture {
    let source = Arc::new(Source {
        raw,
        aggregates,
        earliest,
        ..Source::default()
    });
    let source_app = axum::Router::new().route("/v1/candles/tail-batch", post(tail))
        .route("/v1/candles",get(saved)).route("/v1/aggregates/candles",get(saved))
        .route("/v1/instruments",get(|| async { Json(json!({"instruments":[{
            "id":7,"exchange":"bybit","category":"linear","symbol":"BTCUSDT","status":"active"
        }]})) })).with_state(source.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, source_app).await.unwrap();
    });
    let state = Arc::new(ChartState::new(
        Arc::new(crate::SessionAuth::new(&["test-key".into()])),
        setups_mdclient::MarketDataClient::new(format!("http://{address}"), "source-key"),
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://unused@127.0.0.1:1/unused_test")
            .unwrap(),
    ));
    let app = super::super::chart_router(state.clone());
    Fixture {
        app,
        state,
        source,
        server,
    }
}
async fn request(f: &Fixture, body: Value) -> (StatusCode, Value) {
    http(
        &f.app,
        "POST",
        "/v1/chart/indicator-requests",
        body,
        Some("test-key"),
        None,
        false,
    )
    .await
}
async fn http(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Value,
    key: Option<&str>,
    cookie: Option<&str>,
    origin: bool,
) -> (StatusCode, Value) {
    let mut builder = HttpRequest::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(key) = key {
        builder = builder.header("x-api-key", key);
    }
    if let Some(cookie) = cookie {
        builder = builder.header("cookie", cookie);
    }
    if origin {
        builder = builder
            .header("x-platform-request", "1")
            .header("sec-fetch-site", "same-origin");
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}
fn body(tf: &str, from: i64, to: i64, as_of: i64, instances: Vec<Value>) -> Value {
    json!({"scope":{"instrumentId":7,"timeframe":tf,"from":from,"to":to,"asOf":as_of},"instances":instances})
}
fn rsi(id: &str) -> Value {
    json!({"definitionId":"rsi-wilder","version":1,"instanceId":id,"params":{"length":2}})
}
fn pivot() -> Value {
    json!({"definitionId":"pivot-high-ray","version":1,"instanceId":"pivot","params":{"leftMinutes":1,"rightMinutes":1}})
}
fn divergence() -> Value {
    json!({"definitionId":"rsi-divergence","version":1,"instanceId":"div","params":{"length":2,"leftBars":1,"rightBars":1,"maxLag":0,"maxDistance":10,"minMultiplicity":1}})
}

#[tokio::test]
async fn rsi_divergence_uses_actual_ohlc_and_projects_zones() {
    let start = 0;
    let bars = [
        ("100", "100"),
        ("102", "102"),
        ("101", "101"),
        ("106", "106"),
        ("108", "108"),
        ("107", "107"),
        ("110", "110"),
        ("109", "109"),
        ("109", "114"),
        ("101", "101"),
    ];
    let raw: Vec<_> = bars
        .iter()
        .enumerate()
        .map(|(index, &(close, high))| candle(start + index as i64 * 60, high, close))
        .collect();
    let f = fixture(raw, vec![], start).await;
    let mut div = divergence();
    div["instanceId"] = json!("cached");
    let to = start + 10 * 60;
    let (status, response) =
        request(&f, body("1m", start, to, to, vec![div.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let instance = &response["instances"][0];
    assert_eq!(instance["instance"]["params"], json!({
        "length": 2, "leftBars": 1, "rightBars": 1,
        "maxLag": 0, "maxDistance": 10, "minMultiplicity": 1
    }));
    assert_eq!(instance["outputs"][0]["name"], "zones");
    let zones = instance["zones"].as_array().unwrap();
    assert_eq!(zones.len(), 1, "{zones:?}");
    assert_eq!(zones[0]["direction"], "bearish");
    assert_eq!(zones[0]["multiplicity"], 1);
    assert_eq!(zones[0]["startAt"], start + 7 * 60);
    assert_eq!(zones[0]["endAt"], start + 10 * 60);
    assert_eq!(zones[0]["anchor"]["price"], "108.00000000");
    assert_eq!(zones[0]["anchor"]["priceAt"], start + 4 * 60);

    let history = f.state.indicator_divergence_history.lock().await.clone().unwrap();
    let (status, cached) = request(
        &f,
        body("1m", start, to, to, vec![div.clone(), divergence()]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cached}");
    assert_eq!(
        cached["instances"][0]["zones"],
        response["instances"][0]["zones"]
    );
    assert!(Arc::ptr_eq(&history,f.state.indicator_divergence_history.lock().await.as_ref().unwrap()));
    div["version"] = json!(2);
    let (status, mixed) = request(&f, body("1m", start, to, to, vec![div, divergence()])).await;
    assert_eq!(status, StatusCode::OK, "{mixed}");
    assert_eq!(mixed["instances"][0]["zones"], json!([]));
    assert_eq!(mixed["instances"][1]["zones"], response["instances"][0]["zones"]);
}

#[path = "chart_indicator_cases.rs"]
mod cases;

#[tokio::test]
async fn imbalance_http_is_causal_and_independent_of_chart_timeframe() {
    let raw = (0..60).map(|i| match i {
        0..=14 => candle_low(i * 60, "98", "100", "99"),
        15..=29 => candle_low(i * 60, "99", "102", "100"),
        30..=44 => candle_low(i * 60, "101", "103", "102"),
        45 => candle_low(i * 60, "100.5", "103", "102"),
        _ => candle_low(i * 60, "101", "103", "102"),
    }).collect();
    let f = fixture(raw, vec![], 0).await;
    let node = json!({"definitionId":"imbalance","version":1,"instanceId":"fvg","params":{"timeframes":["15m"],"minWidthPercent":1}});
    let (status, early) = request(&f, body("1m", 0, 2700, 2640, vec![node.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{early}");
    assert_eq!(early["instances"][0]["imbalanceSegments"], json!([]));
    let (status, formed) = request(&f, body("1m", 0, 2760, 2700, vec![node.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{formed}");
    assert_eq!(formed["instances"][0]["imbalanceSegments"][0]["startAt"], 2700);
    assert!(formed["instances"][0]["imbalanceSegments"][0]["endAt"].is_null());
    let (status, after) = request(&f, body("1m", 0, 3600, 3600, vec![node.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    let pieces = after["instances"][0]["imbalanceSegments"].as_array().unwrap();
    assert_eq!(pieces.len(), 2, "{after}");
    assert_eq!(pieces[0]["endAt"], 2760);
    assert_eq!(pieces[0]["lower"], "100.50000000");
    assert_eq!(pieces[1]["upper"], "100.50000000");
    assert!(pieces[1]["endAt"].is_null());
    let (status, other) = request(&f, body("1h", 0, 3600, 3600, vec![node])).await;
    assert_eq!(status, StatusCode::OK, "{other}");
    assert_eq!(other["instances"][0]["imbalanceSegments"], after["instances"][0]["imbalanceSegments"]);
}

#[tokio::test]
async fn wave_divergence_http_confirms_fight_at_close_on_real_hourly_hlc() {
    let rows = include_str!("../../indicators/tests/rsi-waves-market.tsv").lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            if fields.next()? != "FIGHTUSDT" { return None; }
            let at = fields.next()?.parse::<i64>().unwrap();
            if at < 1795752000 { return None; }
            let (high, low, close) = (fields.next()?, fields.next()?, fields.next()?);
            let mut row = aggregate(at, at + 3600, "1h", close);
            row["candle"]["high"] = json!(high); row["candle"]["low"] = json!(low);
            Some(row)
        }).collect();
    let f = fixture(vec![candle(1795752000, "1", "1")], rows, 1795752000).await;
    let to = 1796094000;
    let (status, data) = request(&f, body("1h", 1795910400, to, to, vec![json!({"definitionId":"rsi-divergence","version":2,"instanceId":"waves"})])).await;
    assert_eq!(status, StatusCode::OK, "{data}");
    let zones = data["instances"][0]["zones"].as_array().unwrap();
    assert_eq!(zones.len(), 1, "{zones:?}");
    assert_eq!(zones[0]["direction"], "bearish");
    assert_eq!(zones[0]["startAt"], 1796072400);
    assert_eq!(zones[0]["endAt"], to);
}
#[path = "chart_indicator_geometry_tests.rs"]
mod geometry;
#[path = "chart_indicator_validation_tests.rs"]
mod validation;
