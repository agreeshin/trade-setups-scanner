use super::*;
use axum::{body::Body, extract::OriginalUri, http::Request};
use http_body_util::BodyExt;
use std::sync::Mutex;
use tower::ServiceExt;

const EXACT_PRICE: &str = "9007199254740993.000000000000000001";

fn saved_context() -> Value {
    json!({"version":1,"view":{"timeframe":"5m","from":0,"to":900},"causes":[
        {"id":"ray:old","label":"Сохранённая причина","anchorAt":120,"availableAt":540,"price":EXACT_PRICE,
         "indicator":{"id":"pivot-high-ray","version":1,"params":{"leftMinutes":2,"rightMinutes":7}},
         "end":{"at":480,"price":"1.2300"}},
        {"id":"rsi:signal","label":"RSI","anchorAt":600,"availableAt":600,"price":"5.00",
         "indicator":{"id":"rsi-wilder","version":1,"params":{"length":14}}}
    ]})
}

fn payload() -> Value {
    json!({"exchange":"bybit","category":"linear","symbol":"BTCUSDT","algorithmId":"saved-not-current",
        "algorithmVersion":"historical.7","params":{"length":25,"exact":EXACT_PRICE},
        "details":{"unrelated":{"legacy":true},"chartContext":saved_context()},
        "recommendation":{"direction":"short","entryPrice":EXACT_PRICE,"unknownSavedExtension":{"keep":true}},
        "outcome":{"status":"tp","exitAt":777,"exitPrice":"1.2300"}})
}

fn at() -> DateTime<Utc> {
    Utc.timestamp_opt(600, 0).unwrap()
}

fn item(id: i64, exchange: &str, category: &str, symbol: &str) -> CatalogInstrument {
    CatalogInstrument {
        id,
        exchange: exchange.into(),
        category: category.into(),
        symbol: symbol.into(),
        status: "delisted".into(),
    }
}

fn catalog() -> Vec<CatalogInstrument> {
    vec![
        item(1, "other", "linear", "BTCUSDT"),
        item(2, "bybit", "spot", "BTCUSDT"),
        item(3, "bybit", "linear", "btcusdt"),
        item(7, "bybit", "linear", "BTCUSDT"),
    ]
}

#[derive(Default)]
struct Source {
    catalog: Mutex<Value>,
    calls: Mutex<Vec<String>>,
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

async fn source(
    State(source): State<Arc<Source>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Json<Value> {
    assert_eq!(headers["x-api-key"], "saved-market-key");
    source.calls.lock().unwrap().push(uri.to_string());
    assert_eq!(
        uri.path(),
        "/v1/instruments",
        "candles/indicators/replay/exchange access is forbidden"
    );
    assert!(uri.query().is_none());
    Json(source.catalog.lock().unwrap().clone())
}

async fn fixture(pool: PgPool) -> Fixture {
    let source_state = Arc::new(Source {
        catalog: Mutex::new(json!({"instruments":catalog()})),
        ..Source::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new()
        .fallback(source)
        .with_state(source_state.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let auth = Arc::new(SessionAuth::new(&["saved-chart-key".into()]));
    let app = chart_router(Arc::new(ChartState::new(
        auth.clone(),
        MarketDataClient::new(format!("http://{address}"), "saved-market-key"),
        pool,
    )));
    Fixture {
        app,
        auth,
        source: source_state,
        server,
    }
}

async fn send(f: &Fixture, id: &str, key: bool, cookie: Option<&str>) -> (StatusCode, Value) {
    let mut request = Request::builder().uri(format!("/v1/chart/setup-context/{id}"));
    if key {
        request = request.header("x-api-key", "saved-chart-key");
    }
    if let Some(cookie) = cookie {
        request = request.header("cookie", cookie);
    }
    // There is no client-selected owner; headers/query cannot override access.
    let response = f
        .app
        .clone()
        .oneshot(
            request
                .header("x-owner-id", "other-owner")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(bytes.len() <= MAX_JSON_BYTES);
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn auth_and_invalid_ids_precede_db_and_all_source_io() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://unused@127.0.0.1:1/unused_test")
        .unwrap();
    let f = fixture(pool).await;
    for id in ["1", "garbage", "0", "2147483648"] {
        assert_eq!(send(&f, id, false, None).await.0, StatusCode::UNAUTHORIZED);
    }
    for id in [
        "0",
        "-1",
        "+1",
        "01",
        "nope",
        "1.0",
        "2147483648",
        "9999999999999999999999999999",
        "%20",
        "%FF",
    ] {
        assert_eq!(
            send(&f, id, true, None).await,
            (StatusCode::BAD_REQUEST, json!({"error":"invalid_setup_id"})),
            "{id}"
        );
    }
    let (token, _) = f.auth.issue_session(crate::now_ms());
    let cookie = format!("{}={token}", crate::COOKIE_NAME);
    assert_eq!(
        send(&f, "0", false, Some(&cookie)).await.0,
        StatusCode::BAD_REQUEST
    );
    f.auth.logout(Some(&cookie));
    assert_eq!(
        send(&f, "1", false, Some(&cookie)).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert!(f.source.calls.lock().unwrap().is_empty());
}

#[test]
fn exact_available_fixture_and_legacy_missing_parts_are_saved_only() {
    let saved = payload();
    let response = prepare(saved.clone(), at()).unwrap();
    assert_eq!(
        response,
        json!({"version":1,"instrument":{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"},
        "signalAt":600,"algorithm":{"id":"saved-not-current","version":"historical.7","params":saved["params"]},
        "view":{"status":"available","value":saved_context()["view"]},
        "causes":{"status":"available","value":saved_context()["causes"]},
        "recommendation":{"status":"available","value":saved["recommendation"]},
        "outcome":{"status":"available","value":saved["outcome"]}})
    );
    for details in [
        Value::Null,
        json!({}),
        json!({"chartContext":null}),
        json!({"originalUnknownDetails":true}),
    ] {
        let mut old = payload();
        old["details"] = details;
        old["algorithmVersion"] = Value::Null;
        old["params"] = json!({"currentViewWouldBe":"1h"});
        old["recommendation"] = Value::Null;
        old["outcome"] = Value::Null;
        let value = prepare(old, at()).unwrap();
        for field in ["view", "causes", "recommendation", "outcome"] {
            assert_eq!(value[field], unavailable("not_saved"));
        }
        assert_eq!(value["algorithm"]["version"], Value::Null);
    }
    let mut saved = payload();
    saved["details"]["chartContext"] = json!({"version":1,"causes":[]});
    let response = prepare(saved.clone(), at()).unwrap();
    assert_eq!(response["view"], unavailable("not_saved"));
    assert_eq!(response["causes"], available(json!([])));
    saved["details"]["chartContext"]["version"] = json!(2);
    let response = prepare(saved, at()).unwrap();
    assert_eq!(response["view"], unavailable("invalid_saved_context"));
    assert_eq!(response["causes"], unavailable("invalid_saved_context"));
}

fn malformed() -> Vec<Value> {
    let mut cases = Vec::new();
    for (pointer, replacement) in [
        ("/version", json!(0)),
        ("/unknown", json!(true)),
        ("/view/extra", json!(true)),
        ("/view/timeframe", json!("3m")),
        ("/view/from", json!(1)),
        ("/view/to", json!(600)),
        ("/view/from", json!(-300)),
        ("/view/to", json!(i64::MAX)),
        ("/view/from", json!(0.5)),
        ("/view/to", json!(300_600)),
        ("/view/timeframe", json!({})),
        ("/causes/0/anchorAt", json!(-1)),
        ("/causes/0/availableAt", json!(601)),
        ("/causes/0/anchorAt", json!(541)),
        ("/causes/0/extra", json!(true)),
        ("/causes/0/end/at", json!(541)),
        ("/causes/0/end/price", json!("1e3")),
        ("/causes/0/end", Value::Null),
        ("/causes/0/label", json!("x".repeat(257))),
        ("/causes/0/id", json!("bad\ntext")),
        ("/causes/0/price", json!("0.000")),
        ("/causes/0/price", json!("-1")),
        ("/causes/0/price", json!(1.25)),
        ("/causes/0/price", json!("1".repeat(261))),
        ("/causes/0/price", json!("1.")),
        ("/causes/0/indicator/version", json!(0)),
        ("/causes/0/indicator/extra", json!(true)),
        ("/causes/0/indicator/params", json!([])),
        (
            "/causes/0/indicator/params/deep",
            json!({"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":1}}}}}}}}),
        ),
    ] {
        let mut value = saved_context();
        // Insert unknown final keys explicitly; other cases replace one exact
        // field without damaging unrelated fixture data.
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        value
            .pointer_mut(parent)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert(key.to_owned(), replacement.clone());
        assert_eq!(
            value.pointer(pointer),
            Some(&replacement),
            "mutation {pointer}"
        );
        cases.push(value);
    }
    let mut duplicate = saved_context();
    duplicate["causes"][1]["id"] = duplicate["causes"][0]["id"].clone();
    cases.push(duplicate);
    let mut excessive = saved_context();
    excessive["causes"] = json!(
        (0..65)
            .map(|id| {
                let mut cause = saved_context()["causes"][0].clone();
                cause["id"] = json!(format!("cause:{id}"));
                cause
            })
            .collect::<Vec<_>>()
    );
    cases.push(excessive);
    cases.extend([json!([]), json!({}), json!({"version":1,"causes":{}})]);
    cases
}

#[test]
fn malformed_contexts_fail_for_the_intended_mutation_and_saved_times_are_exact() {
    for (index, context) in malformed().into_iter().enumerate() {
        let mut saved = payload();
        saved["details"]["chartContext"] = context.clone();
        let error = prepare(saved, at()).expect_err(&format!("case {index}: {context}"));
        assert_eq!(
            (error.0, error.1),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid_saved_setup_context"
            )
        );
    }
    for at in [
        Utc.timestamp_opt(-1, 0).unwrap(),
        Utc.timestamp_opt(MAX_UNIX + 1, 0).unwrap(),
        Utc.timestamp_opt(600, 1).unwrap(),
    ] {
        assert_eq!(
            prepare(payload(), at).unwrap_err().1,
            "invalid_saved_setup_context"
        );
    }
    for (field, replacement) in [
        ("params", json!([])),
        ("recommendation", json!([1])),
        ("outcome", json!("bad")),
        ("symbol", json!("BTC USDT")),
        ("algorithmId", json!("bad\ntext")),
        ("params", json!({"text":"x".repeat(4097)})),
        ("params", json!({"list":vec![0;257]})),
    ] {
        let mut saved = payload();
        saved[field] = replacement;
        assert_eq!(
            prepare(saved, at()).unwrap_err().1,
            "invalid_saved_setup_context",
            "field {field}"
        );
    }
}

#[test]
fn saved_json_numbers_round_trip_without_silent_decimal_rounding() {
    // Classification from native JSON.stringify(JSON.parse(token)), comparing
    // decimal values rather than spellings. The token budget is tested too.
    for number in [
        "0",
        "-0",
        "1",
        "42",
        "-42",
        "1.00",
        "-0.00",
        "0.1",
        "0.125",
        "1e-6",
        "1e20",
        "1e+20",
        "1e-7",
        "5e-324",
        "1.7976931348623157e308",
        "9007199254740991",
        "9007199254740992",
        "9007199254740994",
        "9007199254740996",
        "-9007199254740994",
        "1000000000000000100",
        "1000000000000000.2",
        "-1000000000000000.2",
        "1000000000000000.8",
        "1152921504606847000",
        "18446744073709552000",
        "0.30000000000000004",
        "0.300000000000000040",
        "1e+21",
        "1e21",
        "1E+021",
        "100e-8",
        "1000000000000000000000",
        "1e23",
        "1e-323",
        "-5e-324",
        "2.2250738585072014e-308",
        "2.9802322387695312e-8",
        "1424953923781206.2",
        "10e-324",
        "0e-1000",
        "-0e1000",
        "0e999999999999999999999999999999",
        "-0e-999999999999999999999999999999",
        "0e9999999999999999999999999999999999999999999999999999999",
        "-0e-9999999999999999999999999999999999999999999999999999999",
        &format!("0.{}1", "0".repeat(125)),
    ] {
        let value = decode_payload(&format!("{{\"n\":{number}}}")).unwrap();
        validate_json(&value, 0, &mut 0).expect(number);
    }
    for number in [
        "9007199254740993",
        "9007199254740995",
        "18446744073709551615",
        "18446744073709551616",
        "18446744073709551617",
        "1152921504606846976",
        "1000000000000000128",
        "1000000000000000.25",
        "1000000000000000.3",
        "-1000000000000000.25",
        "-1000000000000000.3",
        "1000000000000000.7",
        "1000000000000000.75",
        "0.10000000000000001",
        "0.1000000000000000055511151231257827021181583404541015625",
        "1.2345678901234567e+21",
        "2.2250738585072012e-308",
        "1.7976931348623158e308",
        "1.7976931348623159e308",
        "1e-1000",
        "-1e-1000",
        "2.9802322387695313e-8",
        "1424953923781206.3",
        "1e1000",
        "-1e1000",
        "1e-324",
        "2e-324",
        "3e-324",
        "4.9406564584124654e-324",
        "1e2147483647",
        "1e-2147483648",
        "1e9999999999999999999999999999999999999999999999999999999",
        "1e-9999999999999999999999999999999999999999999999999999999",
        &"1".repeat(129),
        &format!("0.{}1", "0".repeat(126)),
    ] {
        let value = decode_payload(&format!("{{\"n\":{number}}}")).unwrap();
        assert_eq!(
            validate_json(&value, 0, &mut 0).expect_err(number).1,
            "invalid_saved_setup_context"
        );
    }
    let value = json!({"text":"\\\"0.10000000000000001\\\\1e1000", "number":0.125});
    assert_eq!(decode_payload(&value.to_string()).unwrap(), value);
}

#[test]
fn shortest_float_decimal_identity_matches_ecmascript_boundary_oracle() {
    // JSON.stringify(DataView.getFloat64(bits)) in native ECMAScript. Includes
    // halfway ties where std f64 Display can differ, layout thresholds, signed
    // zero, subnormals and integers outside the safe-integer interval.
    for (bits, browser) in [
        (0x0000_0000_0000_0000, "0"),
        (0x8000_0000_0000_0000, "0"),
        (0x0000_0000_0000_0001, "5e-324"),
        (0x8000_0000_0000_0001, "-5e-324"),
        (0x7fef_ffff_ffff_ffff, "1.7976931348623157e+308"),
        (0xffef_ffff_ffff_ffff, "-1.7976931348623157e+308"),
        (0x4340_0000_0000_0000, "9007199254740992"),
        (0x4340_0000_0000_0001, "9007199254740994"),
        (0x43ab_c16d_674e_c801, "1000000000000000100"),
        (0x4430_0000_0000_0000, "295147905179352830000"),
        (0x44b5_2d02_c7e1_4af5, "9.999999999999997e+22"),
        (0x44b5_2d02_c7e1_4af6, "1e+23"),
        (0x44b5_2d02_c7e1_4af7, "1.0000000000000001e+23"),
        (0x3eb0_c6f7_a0b5_ed8c, "9.999999999999997e-7"),
        (0x3eb0_c6f7_a0b5_ed8d, "0.000001"),
        (0x3e60_0000_0000_0000, "2.9802322387695312e-8"),
        (0x4314_3ff3_c1cb_0959, "1424953923781206.2"),
    ] {
        let formatted = serde_json::Number::from_f64(f64::from_bits(bits))
            .unwrap()
            .to_string();
        assert_eq!(
            decimal_identity(&formatted),
            decimal_identity(browser),
            "ECMAScript decimal mismatch for f64 bits {bits:016x}: {formatted} vs {browser}"
        );
    }
    assert_eq!(decimal_identity("1.00"), Some((false, "1".into(), 0)));
    assert_eq!(
        decimal_identity("-12.300E+2"),
        Some((true, "123".into(), 1))
    );
    assert_eq!(decimal_identity("10e-324"), Some((false, "1".into(), -323)));
    assert_eq!(
        decimal_identity("-0e999999999999999999999999999999999999"),
        Some((false, String::new(), 0))
    );
    assert_eq!(
        decimal_identity("1e999999999999999999999999999999999999"),
        None
    );
    assert_eq!(decimal_identity("1.0e-2147483648"), None);
}

#[test]
fn lossy_numbers_in_each_saved_section_reject_the_whole_context_without_rewriting_safe_values() {
    for (input, output) in [
        ("/params", "/algorithm/params"),
        ("/recommendation", "/recommendation/value"),
        ("/outcome", "/outcome/value"),
        (
            "/details/chartContext/causes/0/indicator/params",
            "/causes/value/0/indicator/params",
        ),
    ] {
        for number in [
            "9007199254740993",
            "18446744073709551615",
            "0.10000000000000001",
            "1e-1000",
            "1000000000000000.3",
            "-1000000000000000.3",
        ] {
            let mut saved = payload();
            saved.pointer_mut(input).unwrap()["numericExtension"] =
                decode_payload(&format!("[{{\"n\":{number}}}]")).unwrap();
            let error = prepare(saved, at()).expect_err(&format!("{input}: {number}"));
            assert_eq!(
                (error.0, error.1),
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "invalid_saved_setup_context"
                )
            );
        }
        let mut saved = payload();
        let safe = decode_payload(
            "[{\"n\":1.00,\"zero\":-0.00,\"exponent\":1e+20,\"large\":9007199254740994,\"positiveMidpoint\":1000000000000000.2,\"negativeMidpoint\":-1000000000000000.2,\"decimalString\":\"0.10000000000000001\"}]",
        )
        .unwrap();
        let before = safe.to_string();
        saved.pointer_mut(input).unwrap()["numericExtension"] = safe;
        let response = prepare(saved, at()).unwrap();
        assert_eq!(
            response.pointer(output).unwrap()["numericExtension"].to_string(),
            before,
            "accepted {input} numeric tokens and decimal strings must not be rewritten"
        );
    }
}

#[test]
fn identity_catalog_requires_one_exact_triple_and_unconflicted_bounded_ids() {
    let instrument = prepare(payload(), at()).unwrap()["instrument"].clone();
    assert_eq!(resolve(catalog(), &instrument).unwrap(), 7);
    let mut ambiguous = catalog();
    ambiguous.push(item(8, "bybit", "linear", "BTCUSDT"));
    let mut duplicate_id = catalog();
    duplicate_id.push(item(7, "other", "linear", "OTHER"));
    for rows in [vec![], catalog()[..3].to_vec(), ambiguous, duplicate_id] {
        let error = resolve(rows, &instrument).unwrap_err();
        assert_eq!(
            (error.0, error.1),
            (StatusCode::BAD_GATEWAY, "chart_setup_instrument_unresolved")
        );
    }
    for rows in [
        vec![item(0, "bybit", "linear", "BTCUSDT")],
        vec![item(i64::MAX, "bybit", "linear", "BTCUSDT")],
        vec![item(7, "bybit", "linear", "BTC USDT")],
        vec![item(7, "bybit", "linear", &"A".repeat(61))],
        (1..=10_001)
            .map(|id| item(id, "bybit", "linear", "OTHER"))
            .collect(),
    ] {
        assert_eq!(
            resolve(rows, &instrument).unwrap_err().1,
            "invalid_market_data"
        );
    }
}

#[tokio::test]
async fn postgres_fixed_live_writer_round_trips_saved_context_without_fallback() {
    use setups_domain::{AlgorithmParams, SetupDetails, SpikeParams, SpikeSetup};
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; isolated writer/reader round-trip skipped");
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(
        options
            .get_database()
            .is_some_and(|db| db.ends_with("_test"))
    );
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let name = format!(
        "chart_writer_{}_{}_test",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    );
    sqlx::query(&format!("create database {name}"))
        .execute(&admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let child = pool.clone();
    let result=tokio::task::LocalSet::new().run_until(async move {tokio::task::spawn_local(async move {
        let baseline=include_str!("../../db/migrations/0010_baseline.sql").lines()
            .filter(|line|!line.starts_with('\\')&&!line.starts_with("SET transaction_timeout")&&!line.contains("set_config('search_path'"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&baseline).execute(&child).await.unwrap();
        sqlx::raw_sql("set search_path to public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0009_fixture','fixture')")
            .execute(&child).await.unwrap();
        setups_db::migrate::ensure_migrations(&child).await.unwrap();
        setups_db::settings_set(&child,"live",&json!({"enabled":true})).await.unwrap();
        let params=AlgorithmParams::Spike(SpikeParams::default());
        let raw=SpikeSetup {algorithm_id:params.algorithm_id().into(),algorithm_version:params.algorithm_version().into(),
            params,open_time_unix:59_940,close_time_unix:60_000,close_price:EXACT_PRICE.into(),
            details:Some(SetupDetails {growth_pct:Some("12.3400".into()),volume_long_ratio:Some(EXACT_PRICE.into()),
                volume_short_ratio:None,over_long:true,over_short:false,missing_minutes:0})};
        let id=setups_db::continuous::outbox::commit_fixed_setup(&child,"bybit","linear","BTCUSDT",&raw).await.unwrap().unwrap();
        let expected=json!({"version":1,"view":{"timeframe":"1m","from":48_000,"to":72_000},"causes":[]});
        let saved:Value=sqlx::query_scalar("select details from live_setups where id::bigint=$1").bind(id).fetch_one(&child).await.unwrap();
        assert_eq!(saved["chartContext"],expected);
        assert_eq!(saved["volumeLongRatio"],EXACT_PRICE);
        // Delete settings/workspace temptation: GET must read the stored context,
        // not call the writer or derive a window from current algorithm values.
        sqlx::query("update settings set value='{\"enabled\":false,\"params\":{\"windowMinutes\":999}}' where key like 'algorithm:%'")
            .execute(&child).await.unwrap();
        let f=fixture(child.clone()).await;
        let (status,response)=send(&f,&id.to_string(),true,None).await;
        assert_eq!(status,StatusCode::OK,"{response}");
        assert_eq!(response["signalAt"],60_000);
        assert_eq!(response["algorithm"]["params"],json!(raw.params));
        assert_eq!(response["view"],available(expected["view"].clone()));
        assert_eq!(response["causes"],available(json!([])));
        assert_eq!(response["recommendation"],unavailable("not_saved"));
        assert_eq!(response["outcome"],unavailable("not_saved"));
        assert_eq!(f.source.calls.lock().unwrap().as_slice(),["/v1/instruments"]);
        assert_eq!(sqlx::query_scalar::<_,Value>("select details from live_setups where id::bigint=$1").bind(id).fetch_one(&child).await.unwrap(),saved);
    }).await}).await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with(force)"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}

#[tokio::test]
async fn postgres_single_user_visibility_exact_route_failure_and_no_computation_io() {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; isolated setup-context PostgreSQL contract skipped");
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(
        options
            .get_database()
            .is_some_and(|db| db.ends_with("_test"))
    );
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let name = format!(
        "chart_setup_{}_{}_test",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    );
    sqlx::query(&format!("create database {name}"))
        .execute(&admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let child = pool.clone();
    let result = tokio::task::LocalSet::new().run_until(async move { tokio::task::spawn_local(async move {
        // Only live_setups exists: touching config/indicators/replay/profile tables
        // would fail. No fake production database or exchange connection is used.
        sqlx::raw_sql("create table live_setups(id int primary key,exchange_code text,category text,symbol text,algorithm_id text,algorithm_version text,params jsonb,details jsonb,recommendation jsonb,trade_outcome jsonb,close_time timestamptz,adaptive_slot_id bigint)")
            .execute(&child).await.unwrap();
        let p = payload();
        sqlx::query("insert into live_setups values(1,'bybit','linear','BTCUSDT','saved-not-current','historical.7',$1,$2,$3,$4,to_timestamp(600),null)")
            .bind(&p["params"]).bind(&p["details"]).bind(&p["recommendation"]).bind(&p["outcome"]).execute(&child).await.unwrap();
        sqlx::query("insert into live_setups select 2,exchange_code,category,symbol,algorithm_id,null,'{}',null,null,null,close_time,999 from live_setups where id=1")
            .execute(&child).await.unwrap();
        let f = fixture(child.clone()).await;
        assert_eq!(send(&f,"3",true,None).await,(StatusCode::NOT_FOUND,json!({"error":"setup_not_found"})));
        assert!(f.source.calls.lock().unwrap().is_empty());
        let (status,response) = send(&f,"1",true,None).await;
        let mut expected = prepare(p,at()).unwrap();
        expected["setupId"] = json!(1); expected["instrument"]["instrumentId"] = json!(7);
        assert_eq!((status,response),(StatusCode::OK,expected));
        let (token,_) = f.auth.issue_session(crate::now_ms());
        let cookie = format!("{}={token}",crate::COOKIE_NAME);
        let (status,legacy) = send(&f,"2",false,Some(&cookie)).await;
        assert_eq!(status,StatusCode::OK,"no adaptive profile/rec ownership gate may hide a history row");
        for field in ["view","causes","recommendation","outcome"] { assert_eq!(legacy[field],unavailable("not_saved")); }
        assert_eq!(f.source.calls.lock().unwrap().as_slice(),["/v1/instruments","/v1/instruments"]);
        f.source.calls.lock().unwrap().clear();
        for context in malformed() {
            sqlx::query("update live_setups set details=$1 where id=1").bind(json!({"chartContext":context})).execute(&child).await.unwrap();
            assert_eq!(send(&f,"1",true,None).await,(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"invalid_saved_setup_context"})));
        }
        assert!(f.source.calls.lock().unwrap().is_empty(),"malformed saved rows must fail before catalog reads");
        sqlx::query("update live_setups set details=$1 where id=1").bind(payload()["details"].clone()).execute(&child).await.unwrap();
        // Exercise the real jsonb -> bounded SQL text -> decoder -> validator
        // path, before any catalog I/O. Restore params for the assertions below.
        for raw in [r#"{"numericExtension":[9007199254740993]}"#, r#"{"numericExtension":[1000000000000000.3]}"#] {
            sqlx::query("update live_setups set params=$1::jsonb where id=1").bind(raw)
                .execute(&child).await.unwrap();
            assert_eq!(send(&f,"1",true,None).await,(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"invalid_saved_setup_context"})));
        }
        assert!(f.source.calls.lock().unwrap().is_empty(),"lossy saved numbers must fail before catalog reads");
        sqlx::query("update live_setups set params=$1 where id=1").bind(payload()["params"].clone()).execute(&child).await.unwrap();
        for rows in [vec![],vec![item(7,"bybit","linear","BTCUSDT"),item(8,"bybit","linear","BTCUSDT")]] {
            *f.source.catalog.lock().unwrap() = json!({"instruments":rows});
            assert_eq!(send(&f,"1",true,None).await,(StatusCode::BAD_GATEWAY,json!({"error":"chart_setup_instrument_unresolved"})));
        }
        f.source.calls.lock().unwrap().clear();
        sqlx::query("update live_setups set details=jsonb_build_object('unrelated',repeat('x',65537)) where id=1").execute(&child).await.unwrap();
        assert_eq!(send(&f,"1",true,None).await,(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"invalid_saved_setup_context"})));
        assert!(f.source.calls.lock().unwrap().is_empty());
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&child).await.unwrap(),2);
    }).await }).await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with(force)"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}
