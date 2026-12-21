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
    second_page: tokio::sync::Notify,
    changed: AtomicBool,
    repaired: AtomicBool,
    aggregate_changed: AtomicBool,
    bad_cursor: AtomicBool,
    hostile: AtomicBool,
    heads: AtomicBool,
    incomplete: AtomicBool,
    full_pages: AtomicBool,
}
struct Fixture {
    url: String,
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
    let previous = &q["readGuards"][0]["previous"];
    let repaired = source.repaired.load(Ordering::SeqCst);
    let changed = (!previous.is_null() && source.changed.load(Ordering::SeqCst))
        || (repaired && previous["revision"] == "1");
    Json(json!({"checkedAt":"2026-11-30T00:00:00Z","instruments":[{
        "instrumentId":7,"status":"known","earliestStoredOpenTimeUnix":source.earliest,
        "latestStoredOpenTimeUnix":source.raw.last().map(|r|r["openTimeUnix"].clone()),
        "contiguousThroughOpenTimeUnix":null,"candles":[],"missingRanges":[{"fromUnix":0,"toUnix":60}],
        "readGuard":{"status":if changed {"invalid"} else {"valid"},"token":{"epoch":"fixture-epoch","revision":if repaired {"2"} else {"1"}}}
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
    if !agg && from == 0 && after == Some(4999 * 60) {
        source.second_page.notify_one();
    }
    let limit: usize = q["limit"].parse::<usize>().unwrap().min(if source.raw.len() > MAX_INPUTS || source.full_pages.load(Ordering::SeqCst) { 5000 } else { 2 });
    let rows = if agg { &source.aggregates } else { &source.raw };
    // The fixture is ordered, except deliberately malformed small test cases.
    let candidates = if source.raw.len() > MAX_INPUTS && !agg {
        let start = rows.partition_point(|r| r["openTimeUnix"].as_i64().unwrap() < from.max(after.map_or(from, |at| at + 1)));
        let stop = rows.partition_point(|r| r["openTimeUnix"].as_i64().unwrap() < to);
        &rows[start..stop]
    } else { rows.as_slice() };
    let mut rows: Vec<Value> = candidates
        .iter()
        .filter(|r| {
            let at = r["openTimeUnix"].as_i64().unwrap();
            at >= from && at < to && after.is_none_or(|after| at > after)
                && (!agg || r["endTimeUnix"].as_i64().unwrap() <= to)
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
        let mut response = json!({"nextCursorUnix":next});
        response["candles"] = Value::Array(rows);
        return Json(response);
    }
    assert_eq!(q["includeCurrent"], "false");
    assert_eq!(q["includePartial"], "false");
    assert!(q.contains_key("cutoffUnix"));
    if source.incomplete.load(Ordering::SeqCst) && !rows.is_empty() {
        rows[0]["realComplete"] = json!(false);
    }
    // market-data computes max(revision) on the requested range BEFORE pagination.
    let mut revision = source.aggregates.iter().filter(|row| {
        (from..to).contains(&row["openTimeUnix"].as_i64().unwrap())
    }).map(|row| row["revision"].as_u64().unwrap_or(1)).max().unwrap_or(0);
    if q.contains_key("snapshotEpoch") && source.aggregate_changed.load(Ordering::SeqCst) {
        revision += 1;
    }
    Json(
        json!({"candles":rows,"heads":if source.heads.load(Ordering::SeqCst) {vec![json!({})]} else {vec![]},
        "snapshot":{"epoch":"fixture-epoch","revision":revision.to_string()},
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
        url: format!("http://{address}"),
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
async fn triangle_daily_history_crosses_input_budget() {
    let f = fixture(vec![], vec![], 0).await;
    let end = 1_767_312_000;
    let start = end - 567 * 86400;
    let mut node = triangles(json!(["1h", "30m", "15m", "4h"]));
    node["definitionId"] = json!("triangles_bullish");
    node["params"]["maxBars"] = json!(180);
    node["params"]["maxPoleBars"] = json!(10);
    let (code, r) = request(&f, body("1d", start, end, end, vec![node])).await;
    assert_eq!(code, StatusCode::OK, "{r}");
    assert_eq!(r["manifests"][0]["inputCount"], 99433);
    assert_eq!(r["manifests"][0]["missingBuckets"], 99433);
}

fn triangles(tfs: Value) -> Value {
    json!({"definitionId":"triangles","version":1,"instanceId":"tri","params":{"timeframes":tfs}})
}

#[test]
fn triangle_contract_preserves_priority_and_rejects_bad_periods() {
    let normalize = |tfs| serde_json::from_value::<Request>(body("1m", 0, 60, 60, vec![triangles(tfs)])).unwrap().normalize();
    for bad in [json!([]), json!(["3m"]), json!(["3h"]), json!(["1h","1h"])] {
        assert!(normalize(bad).is_err());
    }
    let tfs = json!(["1M","1w","1d","4h","2h","1h","30m","15m","10m","5m","2m","1m"]);
    let req = normalize(tfs.clone()).unwrap();
    assert_eq!(json!(req.instances[0])["params"]["timeframes"], tfs);
    let defs = json!(catalog::catalog(1));
    let defs = defs["definitions"].as_array().unwrap();
    assert!(!defs.iter().any(|d| d["id"] == "triangles"));
    for (side, other, label) in [("bullish", "bearish", "Бычьи треугольники"), ("bearish", "bullish", "Медвежьи треугольники")] {
        let id = format!("triangles_{side}");
        let def = defs.iter().find(|d| d["id"] == id).unwrap();
        assert_eq!(def["name"], label);
        assert_eq!(def["outputs"][0]["name"], "triangles");
        let mut node = triangles(json!(["1m"]));
        node["definitionId"] = json!(id);
        let parsed = serde_json::from_value::<Instance>(node.clone()).unwrap();
        let params = &json!(parsed)["params"];
        assert_eq!(def["parameters"].as_array().unwrap().len(), params.as_object().unwrap().len());
        for suffix in ["Ascending", "Descending", "Symmetrical"] {
            assert_eq!(params[format!("{side}{suffix}")], true);
        }
        for field in ["bullish".into(), "bearish".into(), "direction".into(), format!("{other}Ascending"), format!("{other}Descending"), format!("{other}Symmetrical")] {
            assert!(params.get(&field).is_none());
            let mut bad = node.clone();
            bad["params"][field] = json!(false);
            assert!(serde_json::from_value::<Instance>(bad).is_err());
        }
        node["version"] = json!(2);
        assert!(serde_json::from_value::<Request>(body("1m", 0, 60, 60, vec![node])).unwrap().normalize().is_err());
    }
}

#[tokio::test]
async fn triangle_joint_cache_reuses_both_streams_and_only_steps_the_tail() {
    let mut rows = vec![];
    for (start, initial) in [(0, "20"), (13, "180")] {
        for i in 0..12 {
            let at = (start + i) * 60;
            rows.push(if i == 0 { candle_low(at, initial, initial, initial) } else {
                candle_low(at, match i { 4 => "80", 8 => "88", _ => "98" },
                    if matches!(i, 2 | 6 | 10) { "120" } else { "102" }, "100")
            });
        }
    }
    rows.push(candle_low(1500, "98", "102", "100"));
    let f = fixture(rows, vec![], 0).await;
    let nodes = ["triangles_bullish", "triangles_bearish"].map(|id| json!({
        "definitionId":id,"instanceId":id,"version":1,"params":{"timeframes":["1m"],
        "leftBars":1,"rightBars":1,"atrPeriod":2,"minWaveAtr":0.2,"minHeightAtr":1.0,"minCompressionPct":20.0}}));
    let get = async |at| {
        let (code, response) = request(&f, body("1h", 0, 3600, at, nodes.to_vec())).await;
        assert_eq!(code, StatusCode::OK, "{response}");
        response["instances"].clone()
    };
    let first = get(1500).await;
    for i in [0, 1] {
        assert_eq!(first[i]["triangles"][0]["direction"], ["bullish", "bearish"][i], "{first}");
        assert_eq!(first[i]["triangles"][0]["availableAt"], [720, 1500][i]);
    }
    let cache = &f.state.indicator_triangles;
    assert_eq!(cache.lock().await.steps, 50);
    assert_eq!(get(1500).await, first);
    assert_eq!(cache.lock().await.steps, 50);
    let extended = get(1560).await;
    {
        let mut c = cache.lock().await;
        assert_eq!(c.steps, 52);
        assert_eq!(c.entries.len(), 2);
        assert!(c.entries.iter().all(|h| h.processed_minutes == 1));
        c.check_joint_limits();
        c.entries.clear();
    }
    assert_eq!(get(1560).await, extended);
    assert_eq!(cache.lock().await.steps, 104);
}

#[tokio::test]
async fn triangle_mixed_rejects_before_page_129() {
    // Two rows per response: 43 aggregate pages plus 86 minute pages.
    let raw = (0..172).map(|i| candle_low(i*60,"1","3","2")).collect();
    let pairs = (0..86).map(|i| aggregate(i*120,i*120+120,"2m","2")).collect();
    let f = fixture(raw,pairs,0).await;
    let node = json!({"definitionId":"triangles_bullish","instanceId":"mixed","version":1,
        "params":{"timeframes":["2m","1m"]}});
    let (code,r) = request(&f,body("1h",0,10800,172*60,vec![node])).await;
    assert_eq!(code,limit().0,"{r}");
    let requests = f.source.requests.lock().unwrap();
    let count = |kind: &str| requests.iter().filter(|(k,_)| k==kind).count();
    assert_eq!(count("aggregate"),43);
    assert_eq!(count("raw"),85);
}

#[tokio::test]
async fn triangle_mixed_chart_matches_live() {
    use setups_detector::triangles::TriangleFrameDetector;
    use setups_domain::triangles::VersionedTrianglesParams;
    use setups_indicators::{Fixed, TriangleBar};
    async fn compare<const B: bool>(version: u8) {
        let mut p = json!({"timeframes":["2m","1m"],"leftBars":1,"rightBars":1,"atrPeriod":2,
            "minWaveAtr":0.2,"breakoutAtr":0.0,"minHeightAtr":1.0,"minCompressionPct":20.0});
        let params = if version == 2 {
            p.as_object_mut().unwrap().extend(json!({"multiScale":true,"minAmplitudePct":60,
                "minWaveTransitions":2,"useWicks":true,"minQuality":0}).as_object().unwrap().clone());
            VersionedTrianglesParams::<B>::V2(serde_json::from_value(p.clone()).unwrap())
        } else { VersionedTrianglesParams::<B>::V1(serde_json::from_value(p.clone()).unwrap()) };
        let mut detector = TriangleFrameDetector::new_versioned(&params).unwrap();
        let mut raw = Vec::new();
        let mut saved = Vec::new();
        let mut figures = Vec::<ChartTriangle>::new();
        let mut expected = Vec::new();
        let fixed = |v:i128| Fixed::from_units(v*Fixed::SCALE).unwrap();
        for i in 0..13 {
            let at = i*120;
            let (h,l,c) = match i {
                0 => (72,68,70), 2|6|10 => (120,98,100), 4 => (102,80,100),
                8 => (102,88,100), 12 => (145,55,140), _ => (102,98,100),
            };
            let (h,l,c) = if B {(h,l,c)} else {(200-l,200-h,200-c)};
            let mut row = aggregate(at,at+120,"2m",&c.to_string());
            row["candle"]["high"] = json!(h.to_string());
            row["candle"]["low"] = json!(l.to_string());
            row["candle"]["volume"] = json!("2");
            row["highTimeUnix"] = json!(at);
            row["lowTimeUnix"] = json!(at);
            saved.push(row);
            for t in [at,at+60] {
                raw.push(candle_low(t,&l.to_string(),&h.to_string(),&c.to_string()));
                let bar = TriangleBar {open_at:t,open:fixed(c),high:fixed(h),low:fixed(l),close:fixed(c),volume:fixed(1)};
                let mut group = vec![];
                if t != at { group.push(("2m",Some(TriangleBar {open_at:at,volume:fixed(2),..bar}),Some((at,at)))); }
                group.push(("1m",Some(bar),Some((t,t))));
                detector.step_group(t+60,&group).unwrap();
                for (figure,quality) in detector.figures() {
                    let item = ChartTriangle {figure:figure.clone(),quality:*quality};
                    if let Some(old) = figures.iter_mut().find(|f| f.figure.id == figure.id) { *old=item; }
                    else { figures.push(item); }
                }
                if i>=11 { expected.push((t+60,json!(figures))); }
            }
        }
        assert!(figures.iter().any(|f| f.figure.timeframe=="2m"),"{B} v{version}");
        let f = fixture(raw,saved,0).await;
        let id = if B {"triangles_bullish"} else {"triangles_bearish"};
        let node = json!({"definitionId":id,"instanceId":id,"version":version,"params":p});
        for (at,want) in expected {
            let (code,r) = request(&f,body("1h",0,3600,at,vec![node.clone()])).await;
            assert_eq!(code,StatusCode::OK,"{r}");
            assert_eq!(r["instances"][0]["triangles"],want,"{B} v{version} at {at}");
        }
    }
    for version in [1,2] { compare::<true>(version).await; compare::<false>(version).await; }
}

#[tokio::test]
async fn triangle_saved_closes_and_missing_extrema() {
    for warm in [0, 60, 600] {
        check_saved_closes::<true>(warm).await;
        check_saved_closes::<false>(warm).await;
    }
}

async fn check_saved_closes<const BULL: bool>(warm: i64) {
    let id = if BULL { "triangles_bullish" } else { "triangles_bearish" };
    let offset = warm*120;
    let rows: Vec<_> = (-warm..13).map(|i| {
        let at = offset+i*120;
        let high = match i {2|6|10 => 120,12 => 145,_ => 102};
        let low = match i {4 => 80,8 => 88,12 => 55,_ => 98};
        let close = if i == 12 { 140 } else { 100 };
        let (high, low, close) = if BULL { (high, low, close) } else { (200-low, 200-high, 200-close) };
        let mut row = aggregate(at,at+120,"2m",&close.to_string());
        row["candle"]["high"] = json!(high.to_string());
        row["candle"]["low"] = json!(low.to_string());
        row["highTimeUnix"] = json!(at);
        row["lowTimeUnix"] = json!(at);
        row
    }).collect();
    for missing in [false,true] {
        let mut data = rows.clone();
        if missing { data[warm as usize+10]["lowTimeUnix"] = Value::Null; }
        let f = fixture(vec![],data,0).await;
        let mut v1 = json!({"definitionId":id,"instanceId":"old","version":1,
            "params":{"timeframes":["2m"],"leftBars":1,"rightBars":1,"atrPeriod":2,
            "minWaveAtr":0.2,"breakoutAtr":0.0,"minHeightAtr":1.0,"minCompressionPct":20.0}});
        let mut old = v1.clone();
        v1["version"] = json!(2);
        v1["instanceId"] = json!("geometry");
        if warm == 60 {
            for item in [&mut old,&mut v1] {
                item["params"]["maxBars"] = json!(32);
                item["params"]["maxPoleBars"] = json!(16);
            }
        }
        v1["params"].as_object_mut().unwrap().extend(json!({"multiScale":true,"minAmplitudePct":60,
            "minWaveTransitions":2,"useWicks":true,"minQuality":0}).as_object().unwrap().clone());
        for at in [1440,1560] {
            if warm == 600 && at == 1440 {
                let (_,error) = request(&f,body("1h",offset,offset+3600,offset+at,vec![old.clone(),v1.clone()])).await;
                assert_eq!(error["error"],"indicator_resource_limit");
                f.source.full_pages.store(true,Ordering::SeqCst);
            }
            let (code,r) = request(&f,body("1h",offset,offset+3600,offset+at,vec![old.clone(),v1.clone()])).await;
            assert_eq!(code,StatusCode::OK,"{r}");
            let items = &r["instances"];
            assert_ne!(items[0]["sourceManifestId"],items[1]["sourceManifestId"]);
            assert_eq!(items[0]["triangles"].as_array().unwrap().len(),usize::from(at==1560),"{r}");
            assert_eq!(items[1]["triangles"].as_array().unwrap().len(),usize::from(at==1560 && !missing),"{r}");
            if warm == 60 && !missing && at == 1560 {
                // Place the 45-day 2m window boundary between pivots 6 and 10.
                let shift = 45 * 86400 - offset - 8 * 120;
                let mut shifted = rows.clone();
                for row in &mut shifted {
                    for field in ["openTimeUnix", "endTimeUnix", "highTimeUnix", "lowTimeUnix", "dataThroughUnix", "maxMinuteUnix"] {
                        if let Some(t) = row[field].as_i64() { row[field] = json!(t + shift); }
                    }
                }
                let split = fixture(vec![], shifted, 0).await;
                let end = offset + shift + at;
                for absent in [true, false] {
                    let mut interrupted = rows.clone();
                    if absent { interrupted.remove(20); } else { interrupted[20]["highTimeUnix"] = Value::Null; }
                    let after_gap = fixture(vec![], interrupted, 0).await;
                    let (status, result) = request(&after_gap, body("1d", 0, 86400, offset + at, vec![v1.clone()])).await;
                    assert_eq!(status, StatusCode::OK, "{result}");
                    assert_eq!(result["instances"][0]["triangles"], items[1]["triangles"]);
                }
                let run = |start| request(&split, body("1d", start, 46*86400, end, vec![old.clone(),v1.clone()]));
                let (code, whole) = run(44*86400).await;
                assert_eq!(code, StatusCode::OK,"{whole}");
                let (code, paged) = run(0).await;
                assert_eq!(code, StatusCode::OK,"{paged}");
                for n in 0..2 {
                    let expected = &whole["instances"][n]["triangles"];
                    assert_eq!(expected.as_array().unwrap().len(), 1);
                    assert_eq!(paged["instances"][n]["triangles"], *expected);
                }
            }
            for (index, instance) in [&old, &v1].into_iter().enumerate() {
                use setups_worker::triangle_frames::{load_versioned_frames, replay_versioned_frames};
                let mut config = instance["params"].clone();
                config["signalMode"] = json!("breakout");
                let params = setups_domain::triangles::VersionedTrianglesParams::<BULL>::decode(
                    id, if index == 0 { "1" } else { "2" }, config,
                ).unwrap();
                let snapshot = load_versioned_frames(&f.state.market, 7, &params, offset, offset+at, true).await.unwrap();
                let signals = replay_versioned_frames(&snapshot, &params, offset, offset+at, 10, || false).unwrap();
                if warm == 60 && !missing && at == 1560 {
                    use crate::optimization::snapshot::exact::{ExactSnapshot, evaluation_tests::flat_minutes};
                    use setups_analytics::TradeDirection::{Long, Short};
                    let identity = (id, if index == 0 { "1" } else { "2" }, if BULL { Long } else { Short });
                    use setups_domain::triangles::VersionedTrianglesParams::{V1, V2};
                    let fields = match &params { V1(p) => json!(p), V2(p) => json!(p) };
                    let replay = ExactSnapshot::directional_params(identity, &fields).unwrap();
                    let minutes = flat_minutes(offset + at);
                    let legacy = minutes.replay_setups(replay, offset..offset+at, 50_000, 8<<20,
                        || false, |_, _| {}).unwrap().unwrap();
                    assert_eq!((legacy.len(), signals.len()), (0, 1));
                    let mut source = crate::study_actual::test_source();
                    source.algorithm_id = id.into();
                    source.algorithm_version = identity.1.into();
                    source.direction = identity.2;
                    source.params = fields;
                    source.instruments = serde_json::from_value(json!([{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}])).unwrap();
                    source.research_period_end_unix = Some(offset + 60);
                    source.selection_from_open_unix = offset;
                    let source = Arc::new(source);
                    let mut previous = None;
                    for revision in [1, 2] {
                        let mut saved = rows.clone();
                        saved.last_mut().unwrap()["revision"] = json!(revision);
                        let raw = (0..offset+at).step_by(60).map(|t| candle_low(t,"98","102","100")).collect();
                        let market = fixture(raw, saved, 0).await;
                        market.source.full_pages.store(true, Ordering::SeqCst);
                        let actual = source.clone().directional_setups(0, offset+at, &market.url, "source-key",
                            &tokio_util::sync::CancellationToken::new(), &mut Default::default()).await.unwrap().unwrap();
                        assert_eq!(actual.events.len(), 1);
                        assert_eq!(json!(actual.events)[0]["closeTimeUnix"], offset+at);
                        assert_ne!(previous.as_ref(), Some(&actual.fingerprint));
                        previous = Some(actual.fingerprint);
                    }
                }
                let quality = &items[index]["quality"];
                let required = snapshot.warmup[0].bars;
                let observed = if missing && index == 1 { at/120-11 } else { warm+at/120 };
                if observed < i64::from(required) {
                    assert_eq!(quality["status"], "warmup");
                    assert_eq!(quality["observed"], observed);
                    assert_eq!(quality["required"], required);
                } else {
                    assert_eq!(quality["status"], "ready");
                }
                if warm == 0 {
                    assert!(signals.is_empty());
                } else {
                    assert_eq!(signals.len(), items[index]["triangles"].as_array().unwrap().len(), "{index} {at} {missing}");
                    assert!(signals.iter().all(|s| s.close_time_unix == offset+1560));
                }
            }
        }
        assert!(!f.source.requests.lock().unwrap().iter().any(|(kind,_)| kind=="raw"));
    }
}

#[tokio::test]
async fn triangle_v2_catalog_and_scored_tail_are_isolated_from_v1() {
    for (winner, price) in [(0, "140"), (1, "60")] {
        let mut rows: Vec<_> = (0..12).map(|i| {
            let high = if matches!(i, 2 | 6 | 10) { "120" } else { "102" };
            let low = match i { 4 => "80", 8 => "88", _ => "98" };
            candle_low(i * 60, low, high, "100")
        }).collect();
        rows.push(candle_low(720, "55", "145", price));
        let f = fixture(rows, vec![], 0).await;
        let (code, catalog) = http(&f.app, "GET", "/v1/chart/indicators?triangleVersion=2",
            Value::Null, Some("test-key"), None, false).await;
        assert_eq!(code, StatusCode::OK);
        let mut nodes = Vec::new();
        for id in ["triangles_bullish", "triangles_bearish"] {
            let def = catalog["definitions"].as_array().unwrap().iter().find(|d| d["id"] == id).unwrap();
            assert_eq!(def["version"], 2);
            let mut params = json!({});
            for param in def["parameters"].as_array().unwrap() {
                params[param["name"].as_str().unwrap()] = param["default"].clone();
            }
            assert_eq!(params["minAmplitudePct"], 60);
            params.as_object_mut().unwrap().extend(json!({"timeframes":["1m"],"leftBars":1,"rightBars":1,
                "atrPeriod":2,"minWaveAtr":0.2,"breakoutAtr":0.0,"minHeightAtr":1.0,"minCompressionPct":20.0}).as_object().unwrap().clone());
            nodes.push(json!({"definitionId":id,"instanceId":id,"version":2,"params":params}));
        }
        let mut old = nodes[winner].clone();
        old["version"] = json!(1);
        old["instanceId"] = json!("old");
        let valid = |n| serde_json::from_value::<Request>(body("1h", 0, 3600, 780, vec![n])).unwrap().normalize().is_ok();
        assert!(!valid(old.clone()));
        for key in ["multiScale", "minAmplitudePct", "minWaveTransitions", "useWicks", "minQuality"] {
            old["params"].as_object_mut().unwrap().remove(key);
        }
        nodes.push(old);
        let get = async |at, instances| {
            let (code, response) = request(&f, body("1h", 0, 3600, at, instances)).await;
            assert_eq!(code, StatusCode::OK, "{response}");
            response["instances"].clone()
        };
        let before = get(720, nodes.clone()).await;
        assert!(before.as_array().unwrap().iter().all(|i| i["triangles"] == json!([])));
        let after = get(780, nodes.clone()).await;
        let figure = &after[winner]["triangles"][0];
        assert_eq!(figure["availableAt"], 780, "{after}");
        let score = figure["quality"].as_u64().unwrap();
        assert!((1..100).contains(&score));
        assert_eq!(after[1-winner]["triangles"], json!([]));
        assert_eq!(after[2]["triangles"][0]["availableAt"], 780);
        assert!(after[2]["triangles"][0].get("quality").is_none());
        assert_eq!(get(780, nodes.clone()).await, after);
        assert_eq!(f.state.indicator_triangles.lock().await.steps, 39);
        let mut strict = nodes[winner].clone();
        strict["params"]["minQuality"] = json!(score + 1);
        assert_eq!(get(780, vec![strict.clone()]).await[0]["triangles"], json!([]));
        strict["params"]["minQuality"] = json!(101);
        assert!(!valid(strict));
    }
}

#[tokio::test]
async fn triangle_directional_joint_matches_solo_and_legacy_stays_neutral() {
    for (winner, price) in [(0, "140"), (1, "60")] {
        let mut rows: Vec<_> = (0..12).map(|i| {
            let high = if matches!(i, 2 | 6 | 10) { "120" } else { "102" };
            let low = match i { 4 => "80", 8 => "88", _ => "98" };
            candle_low(i * 60, low, high, "100")
        }).collect();
        rows.push(candle_low(720, "55", "145", price));
        let f = fixture(rows, vec![], 0).await;
        let nodes = ["triangles_bullish", "triangles_bearish", "triangles"].map(|id| json!({
            "definitionId":id,"instanceId":id,"version":1,"params":{"timeframes":["1m"],
            "leftBars":1,"rightBars":1,"atrPeriod":2,"minWaveAtr":0.2,"breakoutAtr":0.0,
            "minHeightAtr":1.0,"minCompressionPct":20.0}}));
        let get = async |at, instances| {
            let (code, response) = request(&f, body("1h", 0, 3600, at, instances)).await;
            assert_eq!(code, StatusCode::OK, "{response}");
            response["instances"].clone()
        };
        let mut legacy = nodes[2].clone();
        legacy["params"][if winner == 0 { "bearish" } else { "bullish" }] = json!(false);
        assert_eq!(get(720, vec![legacy]).await[0]["triangles"][0]["direction"], "neutral");
        assert_eq!(get(720, vec![nodes[winner].clone()]).await[0]["triangles"], json!([]));
        let joint = get(780, nodes.to_vec()).await;
        assert_eq!(joint[winner]["triangles"][0]["direction"], ["bullish", "bearish"][winner]);
        assert_eq!(joint[winner]["triangles"][0]["availableAt"], 780);
        assert_eq!(joint[1 - winner]["triangles"], json!([]));
        assert_eq!(joint[2]["triangles"][0]["availableAt"], 720);
        for i in [0, 1] {
            assert_eq!(get(780, vec![nodes[i].clone()]).await[0], joint[i]);
        }
        let mut disabled = nodes[winner].clone();
        disabled["params"][if winner == 0 { "bullishAscending" } else { "bearishAscending" }] = json!(false);
        assert_eq!(get(780, vec![disabled]).await[0]["triangles"], json!([]));
        let prefix = get(779, nodes.to_vec()).await;
        assert_eq!(prefix[0]["triangles"], json!([]));
        assert_eq!(prefix[1]["triangles"], json!([]));
        assert_eq!(prefix[2]["triangles"][0]["direction"], "neutral");
    }
}

#[tokio::test]
async fn triangle_http_decimal_params_and_exact_recognition_boundary() {
    let rows = (0..12).map(|i| {
        let high = if matches!(i, 2 | 6 | 10) { "120" } else { "102" };
        let low = match i { 4 => "80", 8 => "88", _ => "98" };
        candle_low(i * 60, low, high, "100")
    }).collect();
    let f = fixture(rows, vec![], 0).await;
    let mut node = triangles(json!(["1m"]));
    node["params"] = json!({"timeframes":["1m"],"leftBars":1,"rightBars":1,"atrPeriod":2,
        "minWaveAtr":0.2,"minHeightAtr":1.0,"minCompressionPct":20.0});
    let (status, before) = request(&f, body("1h", 0, 3600, 719, vec![node.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert_eq!(before["instances"][0]["triangles"], json!([]));
    let (status, after) = request(&f, body("1h", 0, 3600, 720, vec![node])).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    let t = &after["instances"][0]["triangles"][0];
    assert_eq!(t["kind"], "ascending");
    assert_eq!(t["availableAt"], 720);
    assert_eq!(t["upperStart"], "120.00000000");
    assert_eq!(t["touches"].as_array().unwrap().len(), 5);
}

#[tokio::test]
async fn triangle_gap_only_applies_after_close_and_restarts_atr() {
    let f = fixture((0..8).filter(|i| *i != 2).map(|i| candle(i * 60, "4", "2")).collect(), vec![], 0).await;
    for (as_of, status, observed) in [(239,"warmup",Some(1)),(240,"unavailable",None),(360,"warmup",Some(1))] {
        let (code, response) = request(&f, body("1h", 0, 3600, as_of, vec![triangles(json!(["2m"]))])).await;
        assert_eq!(code, StatusCode::OK, "{response}");
        let instance = &response["instances"][0];
        assert_eq!(instance["quality"]["status"], status);
        assert_eq!(instance["quality"]["observed"].as_u64(), observed);
        assert_eq!(instance["triangles"], json!([]));
        assert_eq!(response["manifests"][0]["canonicalEnd"], as_of / 60 * 60);
    }
}

#[tokio::test]
async fn triangles_continue_partial_bucket_only_on_identical_prefix() {
    let rows: Vec<_> = (0..24).map(|i| {
        let high = if matches!(i / 2, 2 | 6 | 10) { "120" } else { "102" };
        let low = match i / 2 { 4 => "80", 8 => "88", _ => "98" };
        candle_low(i * 60, low, high, "100")
    }).collect();
    let mut node = triangles(json!(["2m"]));
    node["params"] = json!({"timeframes":["2m","5m"],"leftBars":1,"rightBars":1,
        "atrPeriod":2,"minWaveAtr":0.2,"minHeightAtr":1.0,"minCompressionPct":20.0});
    let query = |minutes: i64| body("1m", 0, 1440, minutes * 60, vec![node.clone()]);
    let seed = fixture(rows.clone(), vec![], 0).await;
    assert_eq!(request(&seed, query(23)).await.0, StatusCode::OK);
    let prefix = seed.state.indicator_triangles.lock().await.entries.back().unwrap().clone();
    assert_eq!(prefix.processed_minutes, 23);
    for (change, expected) in [("same", 1), ("volume", 24), ("gap", 24)] {
        let mut input = rows.clone();
        match change {
            "volume" => input[4]["volume"] = json!("7"),
            "gap" => { input.remove(4); }
            _ => {}
        }
        let f = fixture(input, vec![], 0).await;
        f.state.indicator_triangles.lock().await.entries.push_back(prefix.clone());
        let (status, extended) = request(&f, query(24)).await;
        assert_eq!(status, StatusCode::OK);
        let history = f.state.indicator_triangles.lock().await.entries.pop_back().unwrap();
        assert!(f.state.indicator_triangles.lock().await.entries.is_empty());
        assert_eq!(history.processed_minutes, expected, "{change}");
        let (status, fresh) = request(&f, query(24)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(extended["instances"], fresh["instances"], "{change}");
        let figures = extended["instances"][0]["triangles"].as_array().unwrap();
        assert_eq!(figures.len(), usize::from(change != "gap"));
    }
}

#[tokio::test]
async fn triangles_guard_partial_raw_block_and_rehash_gaps_before_promotion() {
    let boundary = 32_768_i64;
    let at = (boundary - 2) * 60;
    let query = |end: i64| body("1m", end - 600, end, end, vec![triangles(json!(["5m"]))]);
    // Missing minutes before and within the old tail, then a real append.
    let rows = vec![candle(0, "4", "2"), candle(at - 180, "4", "2"),
        candle(at, "5", "2"), candle(at + 120, "6", "2")];
    let f = fixture(rows.clone(), vec![], 0).await;
    let (status, initial) = request(&f, query(at)).await;
    assert_eq!(status, StatusCode::OK);
    let mut previous = at;
    for end in [at, at + 60, at + 120, at + 180] {
        f.source.requests.lock().unwrap().clear();
        let (status, result) = request(&f, query(end)).await;
        assert_eq!(status, StatusCode::OK);
        {
            let calls = f.source.requests.lock().unwrap();
            let guards: Vec<_> = calls.iter().filter(|(k, _)| k == "guard").map(|(_, q)| &q["readGuards"][0]).collect();
            assert_eq!(guards.len(), 4);
            assert_eq!(guards[1]["previous"]["revision"], "1");
            assert_eq!(guards[1]["fromUnix"], 0);
            assert_eq!(guards[1]["toUnix"], previous);
            assert_eq!(guards[3]["toUnix"], end);
            let raw: Vec<_> = calls.iter().filter(|(k, _)| k == "raw").collect();
            assert_eq!(raw.len(), usize::from(end > previous));
            if end > previous {
                assert_eq!(raw[0].1["fromUnix"], previous.to_string());
                assert_eq!(raw[0].1["toUnix"], end.to_string());
            }
        }
        let fresh = fixture(rows.clone(), vec![], 0).await;
        let (status, reference) = request(&fresh, query(end)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["manifests"], reference["manifests"]);
        assert_eq!(result["instances"], reference["instances"]);
        previous = end;
    }
    let (_, rollback) = request(&f, query(at)).await;
    assert_eq!(rollback["manifests"], initial["manifests"]);
    // Late insertion: only the cached revision is invalid, current guards succeed.
    let mut repaired = rows;
    repaired.insert(2, candle(at - 60, "9", "2"));
    let updated = fixture(repaired, vec![], 0).await;
    updated.source.repaired.store(true, Ordering::SeqCst);
    *updated.state.indicator_raw_prefix.lock().await = std::mem::take(&mut *f.state.indicator_raw_prefix.lock().await);
    let (status, result) = request(&updated, query(at)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["manifests"][0]["missingBuckets"], boundary - 5);
    assert_ne!(result["manifests"][0]["orderedInputDigest"], initial["manifests"][0]["orderedInputDigest"]);
    assert!(updated.source.requests.lock().unwrap().iter().any(|(k, q)| k == "raw" && q["fromUnix"] == "0"));
}

#[tokio::test]
async fn triangles_raw_page_budget_is_per_request() {
    let start = 32_768_i64 * 60;
    let mut rows = vec![candle(0, "4", "2")];
    rows.extend((0..=130).map(|i| candle(start + i * 60, "5", "2")));
    let f = fixture(rows.clone(), vec![], 0).await;
    let query = |end: i64| body("1m", end - 600, end, end, vec![triangles(json!(["5m"]))]);
    let mut end = start + 60;
    assert_eq!(request(&f, query(end)).await.0, StatusCode::OK);
    for step in 1..=130 {
        f.source.requests.lock().unwrap().clear();
        let (status, _) = request(&f, query(end + 60)).await;
        assert_eq!(status, StatusCode::OK);
        let calls = f.source.requests.lock().unwrap();
        let mut raw = calls.iter().filter(|(kind, _)| kind == "raw");
        let (_, q) = raw.next().unwrap();
        assert_eq!(q["fromUnix"], end.to_string(), "append {step}");
        end += 60;
        assert_eq!(q["toUnix"], end.to_string());
        assert!(raw.next().is_none());
    }
    f.source.requests.lock().unwrap().clear();
    let (status, repeat) = request(&f, query(end)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!f.source.requests.lock().unwrap().iter().any(|(kind, _)| kind == "raw"));
    let fresh = fixture(rows, vec![], 0).await;
    let (status, reference) = request(&fresh, query(end)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(repeat["manifests"], reference["manifests"]);
    assert_eq!(repeat["instances"], reference["instances"]);
}

#[tokio::test]
async fn triangles_reuse_canonical_prefix_beyond_input_page_limit() {
    let count = MAX_INPUTS as i64 + 2;
    let end = count * 60;
    let f = fixture((0..count).map(|i| candle(i * 60, "4", "2")).collect(), vec![], 0).await;
    let node = triangles(json!(["1h","15m"]));
    for (minutes, expected) in [(16_383_i64, 16_383), (16_384, 1), (16_385, 1)] {
        let at = minutes * 60;
        let (status, _) = request(&f, body("1m", at - 600, at, at, vec![node.clone()])).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(f.state.indicator_triangles.lock().await.entries.back().unwrap().processed_minutes, expected);
    }
    let (status, first) = request(&f, body("1m", end - 600, end, end, vec![node.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["manifests"][0]["inputCount"], count);
    assert_eq!(first["instances"][0]["quality"]["status"], "ready");
    let cached = f.state.indicator_triangles.lock().await.entries.back().unwrap().clone();
    f.source.requests.lock().unwrap().clear();
    let (status, second) = request(&f, body("5m", end - 1200, end, end, vec![node])).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert!(Arc::ptr_eq(&cached, f.state.indicator_triangles.lock().await.entries.back().unwrap()));
    assert!(!f.source.requests.lock().unwrap().iter().any(|(kind, _)| kind == "raw"));
}

#[tokio::test]
#[ignore = "mixed cold reads; run alone with --ignored --exact --nocapture"]
async fn triangles_mixed_load_and_permit_recovery() {
    use std::time::Instant;
    let count = 66_572_i64;
    let rows = (0..count).map(|i| {
        let high = if matches!(i % 256, 2 | 6 | 10) { "120" } else { "102" };
        let low = match i % 256 { 4 => "80", 8 => "88", _ => "98" };
        candle_low(i * 60, low, high, "100")
    }).collect();
    let f = fixture(rows, vec![], 0).await;
    let permits = &f.state.requests;
    let capacity = permits.available_permits();
    let check_recovery = || {
        assert_eq!(permits.available_permits(), capacity);
        let all = permits.try_acquire_many(capacity as u32).unwrap();
        assert_eq!(permits.available_permits(), 0);
        drop(all);
        assert_eq!(permits.available_permits(), capacity);
    };
    let mut node = triangles(json!(["1m"]));
    node["params"] = json!({"timeframes":["1m","15m","1h"],"leftBars":1,"rightBars":1,
        "atrPeriod":2,"minWaveAtr":0.2,"minHeightAtr":1.0,"minCompressionPct":20.0});
    let end = count * 60;
    let heavy = |at| body("5m", end - 86400, end, at, vec![node.clone()]);
    let short = body("1m", 0, 3600, 3600, vec![rsi("short")]);
    // Drop the actual handler future only after the first page was consumed.
    {
        let cancelled = request(&f, heavy(end));
        tokio::pin!(cancelled);
        tokio::select! {
            _ = f.source.second_page.notified() => assert_eq!(permits.available_permits(), capacity - 1),
            _ = &mut cancelled => panic!("request ended before cancellation"),
        }
    }
    check_recovery();
    assert!(f.state.indicator_triangles.lock().await.entries.is_empty());
    f.source.requests.lock().unwrap().clear();

    let shared = &f;
    let timed = |label: &'static str, payload| async move {
        let start = Instant::now();
        let (status, result) = request(shared, payload).await;
        eprintln!("{label}: {:?}", start.elapsed());
        assert_eq!(status, StatusCode::OK, "{label}: {}", result["error"]);
        result
    };
    let a = timed("cold A", heavy(end - 60));
    let b = timed("cold B", heavy(end));
    tokio::pin!(a, b);
    // Each reader can signal only once. Keep polling both during the light requests.
    let light = async {
        let cursor = (4999 * 60).to_string();
        loop {
            f.source.second_page.notified().await;
            let calls = f.source.requests.lock().unwrap();
            if calls.iter().filter(|(k, q)| k == "raw" && q["afterUnix"] == cursor).count() == 2 {
                break;
            }
        }
        assert_eq!(permits.available_permits(), capacity - 2);
        let (result, ()) = tokio::join!(timed("RSI", short.clone()), async {
            let start = Instant::now();
            let (status, _) = http(&f.app, "GET", "/v1/chart/indicators", Value::Null, Some("test-key"), None, false).await;
            eprintln!("catalog: {:?}", start.elapsed());
            assert_eq!(status, StatusCode::OK);
        });
        assert_eq!(permits.available_permits(), capacity - 2);
        result
    };
    let r = tokio::select! {
        result = light => result,
        _ = &mut a => panic!("A completed before light requests"),
        _ = &mut b => panic!("B completed before light requests"),
    };
    let (a, b) = tokio::join!(a, b);
    check_recovery();
    assert_eq!(a["instances"][0]["triangles"].as_array().unwrap().len(), 5);
    assert_eq!(b["instances"][0]["triangles"].as_array().unwrap().len(), 6);
    for (payload, result) in [(heavy(end - 60), a), (heavy(end), b), (short, r)] {
        let fresh = super::super::chart_router(Arc::new(ChartState::new(
            f.state.auth.clone(), f.state.market.clone(), f.state.pool.clone(),
        )));
        let (status, reference) = http(&fresh, "POST", "/v1/chart/indicator-requests", payload, Some("test-key"), None, false).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["manifests"], reference["manifests"]);
        assert_eq!(result["instances"], reference["instances"]);
    }
    eprintln!("permits={capacity} recovered after cancellation and completion; parity=3/3");
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        if let Some(peak) = status.lines().find(|line| line.starts_with("VmHWM:")) {
            eprintln!("test process {peak}");
        }
    }
}

#[tokio::test]
#[ignore = "long synthetic history; run alone for process RSS"]
async fn triangles_asof_resource_parity() {
    use std::time::Instant;
    // Five alternating pivots per 256 minutes. The very last minute confirms one more.
    let count = 66_571_i64;
    let rows = (0..=count).map(|i| {
        let high = if matches!(i % 256, 2 | 6 | 10) { "120" } else { "102" };
        let low = match i % 256 { 4 => "80", 8 => "88", _ => "98" };
        candle_low(i * 60, low, high, "100")
    }).collect();
    let f = fixture(rows, vec![], 0).await;
    let mut node = triangles(json!(["1m"]));
    node["params"] = json!({"timeframes":["1m","15m","1h"],"leftBars":1,"rightBars":1,
        "atrPeriod":2,"minWaveAtr":0.2,"minHeightAtr":1.0,"minCompressionPct":20.0});
    let end = (count + 1) * 60;
    let measure = |app: &axum::Router, phase: &'static str, as_of: i64| {
        let app = app.clone();
        let source = &f.source;
        let payload = body("5m", end - 3600 * 24, end, as_of, vec![node.clone()]);
        async move {
            source.requests.lock().unwrap().clear();
            let start = Instant::now();
            let (status, response) = http(&app, "POST", "/v1/chart/indicator-requests", payload, Some("test-key"), None, false).await;
            let elapsed = start.elapsed();
            assert_eq!(status, StatusCode::OK, "{phase}: {}", response["error"]);
            assert_eq!(response["manifests"][0]["inputCount"], as_of / 60);
            let result = &response["instances"][0];
            assert_eq!(result["quality"]["status"], "ready");
            let figures = result["triangles"].as_array().unwrap();
            assert!(!figures.is_empty());
            // Dense fixture: count each paginated interval once, not once per cursor.
            let requests = source.requests.lock().unwrap();
            let mut minutes = 0;
            let mut pages = 0;
            for (_, q) in requests.iter().filter(|(kind, _)| kind == "raw") {
                pages += 1;
                if q.get("afterUnix").is_none() {
                    minutes += (q["toUnix"].as_str().unwrap().parse::<i64>().unwrap()
                        - q["fromUnix"].as_str().unwrap().parse::<i64>().unwrap()) / 60;
                }
            }
            eprintln!("{phase}: {elapsed:?} raw_minutes={minutes} pages={pages} figures={}", figures.len());
            (result.clone(), minutes)
        }
    };
    let cold = measure(&f.app, "cold", end - 60);
    tokio::pin!(cold);
    tokio::select! {
        biased;
        _ = &mut cold => panic!("cold finished before catalog"),
        response = http(&f.app, "GET", "/v1/chart/indicators", Value::Null, Some("test-key"), None, false) => {
            assert_eq!(response.0, StatusCode::OK);
        }
    }
    let (first, full) = cold.await;
    let (repeat, reused) = measure(&f.app, "repeat", end - 60).await;
    let (extended, tail) = measure(&f.app, "asOf+60", end).await;
    let processed = f.state.indicator_triangles.lock().await.entries.back().unwrap().processed_minutes;
    eprintln!("asOf+60 adapter_minutes={processed}");
    assert_eq!(processed, 1);
    let fresh = super::super::chart_router(Arc::new(ChartState::new(
        f.state.auth.clone(), f.state.market.clone(), f.state.pool.clone(),
    )));
    let (reference, reread) = measure(&fresh, "fresh", end).await;
    assert_eq!((full, reread), (count, count + 1));
    assert_eq!((reused, tail), (0, 1));
    assert_eq!(first, repeat);
    assert_eq!(extended, reference);
    assert_eq!(extended["triangles"].as_array().unwrap().last().unwrap()["availableAt"], end);
    assert_ne!(first["triangles"], extended["triangles"]);
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        if let Some(peak) = status.lines().find(|line| line.starts_with("VmHWM:")) {
            eprintln!("test process {peak}");
        }
    }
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
