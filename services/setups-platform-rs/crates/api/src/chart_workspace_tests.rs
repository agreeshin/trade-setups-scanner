use super::*;
use setups_db::chart_workspace as db;

async fn send(
    app: &Router,
    body: String,
    key: bool,
    cookie: Option<&str>,
    origin: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("PATCH")
        .uri("/v1/chart/workspace")
        .header("content-type", "application/json");
    if key {
        builder = builder.header("x-api-key", "chart-test-key");
    }
    if let Some(cookie) = cookie {
        builder = builder.header("cookie", cookie);
    }
    if let Some(origin) = origin {
        builder = builder
            .header("x-platform-request", "1")
            .header("host", "platform.test")
            .header("origin", origin)
            .header("sec-fetch-site", "same-origin");
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn select(revision: i64, id: i64) -> String {
    json!({"revision": revision, "operation": {"kind": "select", "instrumentId": id}}).to_string()
}

fn saved_view() -> Value {
    json!({"timeframe": "5m", "from": 120, "to": 600, "priceRange": {"min": -0.125, "max": 123.45678901234567}})
}

fn saved_indicators() -> Value {
    let mut params = json!(setups_indicators::TriangleParams::default());
    params["timeframes"] = json!(["1M", "2m", "1m", "1w"]);
    params["gapRightMinutes"] = json!(0);
    params["minPoleRatio"] = json!(1.375);
    params["touchAtr"] = json!(0.2);
    json!([
        {"computation":{"instanceId":"pivot:one","definitionId":"pivot-high-ray","version":1,"params":{"leftMinutes":720,"rightMinutes":720}},"visible":false,
            "presentation":{"color":"#abc","width":2,"lineStyle":"dashed","overbought":70.5,"oversold":29.25}},
        {"computation":{"instanceId":"rsi:one","definitionId":"rsi-wilder","version":1,"params":{"length":14}},"visible":true,
            "presentation":{"color":"#123456","width":1,"lineStyle":"solid","overbought":70.0,"oversold":30.0}}
        ,{"computation":{"instanceId":"div:one","definitionId":"rsi-divergence","version":1,
            "params":{"length":14,"leftBars":3,"rightBars":2,"maxLag":1,"maxDistance":60,"minMultiplicity":2}},
            "visible":true,"presentation":{"color":"#123456","width":1,"lineStyle":"solid","overbought":70.0,"oversold":30.0,
                "bullishColor":"#26a69a","bearishColor":"#ef5350","bullishOpacity":20,"bearishOpacity":80}},
        {"computation":{"instanceId":"tri:one","definitionId":"triangles","version":1,"params":params},
            "visible":true,"presentation":{"color":"#123456","width":2,"lineStyle":"solid","overbought":70.0,"oversold":30.0,
                "triangleStyle":{
                    "bullishColor":"#2962ff","bullishWidth":2,"bullishLineStyle":"dashed",
                    "bearishColor":"#ff6d00","bearishWidth":5,"bearishLineStyle":"dotted",
                    "bullishArrowColor":"#22c55e","bearishArrowColor":"#ef4444","neutralArrowColor":"#eab308",
                    "arrowSize":16,"bullishTextColor":"#64748b","bearishTextColor":"#abcdef","textSize":11,
                    "showTouches":true,"showPole":false,"showAvailableAt":true,"showCompleted":false,"showInvalidated":true
                }}}
    ])
}

#[tokio::test]
async fn workspace_accept_view_validation_precedes_storage_or_market_access() {
    let f = fixture().await;
    let valid = json!({"revision":0,"operation":{"kind":"acceptView","instrumentId":7,"view":saved_view()}});
    let mut invalid = Vec::new();
    let mut value = valid.clone();
    value["operation"]["instrumentId"] = json!(0);
    invalid.push((value, "invalid_chart_instrument"));
    let mut value = valid.clone();
    value["operation"]["view"]["timeframe"] = json!("3m");
    invalid.push((value, "unsupported_timeframe"));
    let mut value = valid.clone();
    value["operation"]["view"]["from"] = json!(600);
    invalid.push((value, "invalid_chart_range"));
    let mut value = valid.clone();
    value["operation"]["view"]["priceRange"] = json!({"min":2,"max":1});
    invalid.push((value, "invalid_chart_price_range"));
    let mut value = valid.clone();
    value["operation"]["selectedInstrumentId"] = json!(99);
    invalid.push((value, "invalid_chart_workspace_request"));
    let mut value = valid;
    value["operation"]["view"]["extra"] = json!(true);
    invalid.push((value, "invalid_chart_workspace_request"));
    for (body, code) in invalid {
        assert_eq!(
            send(&f.app, body.to_string(), true, None, None).await,
            (StatusCode::BAD_REQUEST, json!({"error":code}))
        );
    }
    assert!(f.source.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_indicator_validation_is_specific_and_precedes_all_storage() {
    let f = fixture().await;
    let mut invalid_lists = vec![Value::Null, json!([{}])];
        let mut invalid_presentation = saved_indicators();
        invalid_presentation[2]["presentation"]["bullishOpacity"] = json!(101);
        invalid_lists.push(invalid_presentation);
        let mut invalid_presentation = saved_indicators();
        invalid_presentation[2]["presentation"]["bearishColor"] = json!("#12é");
        invalid_lists.push(invalid_presentation);
        let mut invalid_params = saved_indicators();
        invalid_params[2]["computation"]["params"]["maxLag"] = json!(9);
        invalid_lists.push(invalid_params);
    for (field, value) in [
        ("definitionId", json!("new-rsi")),
        ("version", json!(2)),
        ("params", json!({"leftMinutes":0,"rightMinutes":720})),
    ] {
        let mut list = saved_indicators();
        list[0]["computation"][field] = value;
        invalid_lists.push(list);
    }
    let mut extra = saved_indicators();
    extra[0]["presentation"]["newStyle"] = json!(true);
    invalid_lists.push(extra);
    for indicators in invalid_lists {
        let body = json!({"revision":0,"operation":{"kind":"indicators","indicators":indicators}})
            .to_string();
        assert_eq!(
            send(&f.app, body, true, None, None).await,
            (
                StatusCode::BAD_REQUEST,
                json!({"error":"invalid_chart_workspace_indicators"})
            )
        );
    }
    for ratio in [json!(0.149), json!(0.501), json!("0.25"), Value::Null] {
        let body = json!({"revision":0,"operation":{"kind":"rsiPanelRatio","rsiPanelRatio":ratio}})
            .to_string();
        assert_eq!(
            send(&f.app, body, true, None, None).await,
            (
                StatusCode::BAD_REQUEST,
                json!({"error":"invalid_chart_rsi_panel_ratio"})
            )
        );
    }
    let body=json!({"revision":0,"operation":{"kind":"rsiPanelRatio","rsiPanelRatio":0.25,"indicators":[]}}).to_string();
    assert_eq!(
        send(&f.app, body, true, None, None).await.1,
        json!({"error":"invalid_chart_rsi_panel_ratio"})
    );
    assert!(f.source.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_auth_csrf_and_validation_precede_storage_or_market_access() {
    // The deliberately unreachable DB proves these exits do not read/write it.
    let f = fixture().await;
    assert_eq!(
        request(&f.app, "/v1/chart/workspace", false).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&f.app, "not json".into(), false, None, None).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (token, _) = f.auth.issue_session(crate::now_ms());
    let cookie = format!("{}={token}", crate::COOKIE_NAME);
    assert_eq!(
        send(&f.app, select(0, 7), false, Some(&cookie), None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(
            &f.app,
            select(0, 7),
            false,
            Some(&cookie),
            Some("https://foreign.test")
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    // A same-origin browser session reaches validation without a separate key.
    assert_eq!(
        send(
            &f.app,
            select(0, 0),
            false,
            Some(&cookie),
            Some("https://platform.test")
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    for body in [
        "not json".into(),
        select(-1, 7),
        select(0, db::MAX_SAFE_INTEGER + 1),
        json!({"revision":0,"ownerId":"foreign","operation":{"kind":"select","instrumentId":7}}).to_string(),
        json!({"revision":0,"operation":{"kind":"select","instrumentId":7,"ownerId":"foreign"}}).to_string(),
        json!({"revision":0,"operation":{"kind":"select","instrumentId":1.5}}).to_string(),
        json!({"revision":0,"operation":{"kind":"select","instrumentId":"7"}}).to_string(),
        json!({"revision":0,"operation":{"kind":"replace","workspace":{}}}).to_string(),
        json!({"revision":0,"operation":{"kind":"pins","pins":[{"instrumentId":7,"color":"#12é"}]}}).to_string(),
        json!({"revision":0,"operation":{"kind":"pins","pins":[{"instrumentId":7,"color":null},{"instrumentId":7,"color":null}]}}).to_string(),
        json!({"revision":0,"operation":{"kind":"pins","pins":(1..=db::MAX_PINS+1).map(|id|json!({"instrumentId":id,"color":null})).collect::<Vec<_>>()}}).to_string(),
    ] {
        assert_eq!(send(&f.app, body.clone(), true, None, None).await.0, StatusCode::BAD_REQUEST, "{body}");
    }
    for field in [
        json!({"timeframe":"3m"}),
        json!({"from":600,"to":120}),
        json!({"from":null,"to":120}),
        json!({"to":db::MAX_UNIX+1}),
        json!({"priceRange":{"min":2,"max":1}}),
        json!({"priceRange":{"min":"1","max":2}}),
        json!({"priceRange":{"min":1,"max":2,"extra":true}}),
    ] {
        let mut view = saved_view();
        for (key, value) in field.as_object().unwrap() {
            view[key] = value.clone();
        }
        let body = json!({"revision":0,"operation":{"kind":"view","instrumentId":7,"view":view}})
            .to_string();
        assert_eq!(
            send(&f.app, body.clone(), true, None, None).await.0,
            StatusCode::BAD_REQUEST,
            "{body}"
        );
    }
    let oversized = json!({"revision":0,"operation":{"kind":"pins","pins":[{"instrumentId":7,"color":"a".repeat(65536)}]}}).to_string();
    assert_eq!(
        send(&f.app, oversized, true, None, None).await.0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert!(f.source.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_postgres_cas_persistence_isolation_and_addressed_updates() {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; isolated chart workspace test skipped");
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(
        options
            .get_database()
            .is_some_and(|name| name.ends_with("_test"))
    );
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let name = format!(
        "chart_workspace_{}_{}_test",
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
    // Keep assertion panics until the owned child DB is closed and dropped.
    let local = tokio::task::LocalSet::new();
    let result = local.run_until(async move { tokio::task::spawn_local(async move {
        sqlx::raw_sql(include_str!("../../db/migrations/0033_chart_workspace.sql")).execute(&child).await.unwrap();
        sqlx::query("insert into chart_workspaces(owner_id,revision,selected_instrument_id) values('legacy',8,7)").execute(&child).await.unwrap();
        sqlx::raw_sql(include_str!("../../db/migrations/0045_chart_drawings.sql")).execute(&child).await.unwrap();
        sqlx::raw_sql(include_str!("../../db/migrations/0046_chart_drawing_defaults.sql")).execute(&child).await.unwrap();
        assert_eq!(db::get(&child,"legacy").await.unwrap(), db::Workspace { revision:8, selected_instrument_id:Some(7), ..Default::default() });
        sqlx::query("delete from chart_workspaces where owner_id='legacy'").execute(&child).await.unwrap();
        sqlx::raw_sql("create table settings(key text primary key,value jsonb); insert into settings values('cart','[7]')").execute(&child).await.unwrap();
        let f = fixture_with_pool(child.clone()).await;
        let (status, initial) = request(&f.app, "/v1/chart/workspace", true).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(initial, json!({"revision":0,"selectedInstrumentId":null,"pins":[],"views":{},"indicators":[],"rsiPanelRatio":0.25,"zoomTimeframe":"1m","drawingsByInstrument":{},"drawingDefaults":{}}));
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from chart_workspaces").fetch_one(&child).await.unwrap(), 0, "GET must not create state");
        let (first, second) = tokio::join!(
            send(&f.app, select(0, 7), true, None, None),
            send(&f.app, select(0, 8), true, None, None),
        );
        let (winner, stale) = if first.0 == StatusCode::OK { (first, second) } else { (second, first) };
        assert_eq!(winner.0, StatusCode::OK);
        assert_eq!(winner.1["revision"], 1);
        assert_eq!(stale, (StatusCode::CONFLICT, json!({"error":"chart_workspace_conflict"})));
        let (token, _) = f.auth.issue_session(crate::now_ms());
        let cookie = format!("{}={token}", crate::COOKIE_NAME);
        let pins = json!([{"instrumentId":7,"color":"#aBc"},{"instrumentId":db::MAX_SAFE_INTEGER,"color":"#123aBc"},{"instrumentId":8,"color":null}]);
        let pin_body = json!({"revision":1,"operation":{"kind":"pins","pins":pins}}).to_string();
        let (status, pinned) = send(&f.app, pin_body, false, Some(&cookie), Some("https://platform.test")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pinned["pins"], pins);
        assert_eq!(pinned["selectedInstrumentId"], winner.1["selectedInstrumentId"]);
        let view_body = json!({"revision":2,"operation":{"kind":"view","instrumentId":7,"view":saved_view()}}).to_string();
        let parsed = serde_json::from_str::<db::Patch>(&view_body);
        assert!(parsed.is_ok(), "numeric viewport request must decode: {parsed:?}");
        let (status, viewed) = send(&f.app, view_body, true, None, None).await;
        assert_eq!(status, StatusCode::OK, "{viewed}");
        assert_eq!(viewed["views"]["7"], saved_view());
        assert!(viewed["views"]["7"]["priceRange"]["max"].is_number());
        assert_eq!(viewed["pins"], pins);
        // A stale tab cannot erase a view or pins by addressing a different field.
        assert_eq!(send(&f.app, select(2, 99), true, None, None).await.0, StatusCode::CONFLICT);
        assert_eq!(request(&f.app, "/v1/chart/workspace", true).await.1, viewed);
        let unpin = json!({"revision":3,"operation":{"kind":"pins","pins":[]}}).to_string();
        let (status, unpinned) = send(&f.app, unpin, true, None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(unpinned["views"], viewed["views"]);
        // Both global settings have their own CAS address and survive writes
        // to every existing address; they are not tied to an instrument.
        let body=json!({"revision":4,"operation":{"kind":"indicators","indicators":saved_indicators()}}).to_string();
        let (status,indicated)=send(&f.app,body,false,Some(&cookie),Some("https://platform.test")).await;
        assert_eq!(status,StatusCode::OK,"{indicated}");
        assert_eq!(indicated["indicators"],saved_indicators());
        assert_eq!(indicated["views"],unpinned["views"]);
        let body=json!({"revision":5,"operation":{"kind":"rsiPanelRatio","rsiPanelRatio":0.375}}).to_string();
        assert_eq!(send(&f.app,body,true,None,None).await.0,StatusCode::OK);
        assert_eq!(send(&f.app,select(6,8),true,None,None).await.0,StatusCode::OK);
        let body=json!({"revision":7,"operation":{"kind":"view","instrumentId":8,"view":saved_view()}}).to_string();
        assert_eq!(send(&f.app,body,true,None,None).await.0,StatusCode::OK);
        let body=json!({"revision":8,"operation":{"kind":"pins","pins":pins}}).to_string();
        let (status,persisted)=send(&f.app,body,true,None,None).await;
        assert_eq!(status,StatusCode::OK);
        assert_eq!(persisted["indicators"],saved_indicators());
        assert_eq!(persisted["rsiPanelRatio"],0.375);
        let stale=json!({"revision":5,"operation":{"kind":"indicators","indicators":[]}}).to_string();
        assert_eq!(send(&f.app,stale,true,None,None).await,(StatusCode::CONFLICT,json!({"error":"chart_workspace_conflict"})));
        assert_eq!(request(&f.app,"/v1/chart/workspace",true).await.1,persisted);
        let other = db::patch(&child, "other-owner", db::Patch { revision: 0, operation: db::Operation::Select { instrument_id: 99 } }).await.unwrap();
        assert_eq!(other.revision, 1);
        assert_eq!(other.selected_instrument_id, Some(99));
        let stored: Value = sqlx::query_scalar("select indicators from chart_workspaces where owner_id='admin'")
            .fetch_one(&child).await.unwrap();
        assert_eq!(stored, saved_indicators());
        assert_eq!(db::get(&child, "unseen-owner").await.unwrap(), db::Workspace::default());
        // Fresh chart state and a fresh browser login still see the DB owner,
        // never a particular session nonce or a caller-supplied owner header.
        let reloaded = fixture_with_pool(child.clone()).await;
        assert_eq!(request(&reloaded.app, "/v1/chart/workspace?ownerId=other-owner", true).await.1, persisted);
        let (token, _) = reloaded.auth.issue_session(crate::now_ms());
        let cookie = format!("{}={token}", crate::COOKIE_NAME);
        let response = reloaded.app.clone().oneshot(Request::builder().uri("/v1/chart/workspace").header("cookie", &cookie).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let loaded: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(loaded, persisted);
        assert_eq!(loaded["indicators"], stored);
        reloaded.auth.logout(Some(&cookie));
        assert_eq!(send(&reloaded.app, select(4, 7), false, Some(&cookie), Some("https://platform.test")).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(sqlx::query_scalar::<_,Value>("select value from settings where key='cart'").fetch_one(&child).await.unwrap(), json!([7]));
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from chart_workspaces").fetch_one(&child).await.unwrap(), 2);
        // One acceptView changes selection + the addressed view in one revision.
        // Compare canonical stored bytes for every protected JSON field too.
        let protected_before:(String,String,f64,String)=sqlx::query_as("select pins::text,indicators::text,rsi_panel_ratio,(views-'7')::text from chart_workspaces where owner_id='admin'").fetch_one(&child).await.unwrap();
        let accepted_view=json!({"timeframe":"1h","from":3600,"to":7200,"priceRange":null});
        let body=json!({"revision":9,"operation":{"kind":"acceptView","instrumentId":7,"view":accepted_view}}).to_string();
        let (status,accepted)=send(&f.app,body,true,None,None).await;
        assert_eq!(status,StatusCode::OK,"{accepted}");
        let mut expected=persisted.clone();expected["revision"]=json!(10);expected["selectedInstrumentId"]=json!(7);expected["views"]["7"]=accepted_view;
        assert_eq!(accepted,expected);
        let protected_after:(String,String,f64,String)=sqlx::query_as("select pins::text,indicators::text,rsi_panel_ratio,(views-'7')::text from chart_workspaces where owner_id='admin'").fetch_one(&child).await.unwrap();
        assert_eq!(protected_after,protected_before);
        let stale=json!({"revision":9,"operation":{"kind":"acceptView","instrumentId":99,"view":saved_view()}}).to_string();
        assert_eq!(send(&f.app,stale,true,None,None).await,(StatusCode::CONFLICT,json!({"error":"chart_workspace_conflict"})));
        assert_eq!(request(&f.app,"/v1/chart/workspace",true).await.1,accepted,"stale acceptView must not change either field");
        // Compact serde JSON and canonical PostgreSQL jsonb text have different
        // budgets: exponent-form subnormal levels expand in the stored text.
        let oversold=f64::from_bits(1);
        let overbought=f64::from_bits(2);
        assert!(oversold.is_finite() && oversold>0.0 && oversold<overbought);
        let boundary:Vec<Value>=(0..8).map(|id|json!({
            "computation":{"instanceId":format!("{id}{}","x".repeat(127)),"definitionId":"pivot-high-ray","version":1,"params":{"leftMinutes":10080,"rightMinutes":10080}},
            "visible":false,"presentation":{"color":"#123456","width":5,"lineStyle":"dashed","overbought":overbought,"oversold":oversold}
        })).collect();
        let compact=serde_json::to_string(&boundary).unwrap();
        assert!(compact.len()<=db::MAX_INDICATORS_BYTES);
        assert!(compact.contains("e-"),"fixture must exercise exponent-form JSON");
        let patch=json!({"revision":10,"operation":{"kind":"indicators","indicators":boundary}});
        db::Patch::parse(patch.clone()).expect("compact boundary must pass unchanged app validation");
        let (status,saved_boundary)=send(&f.app,patch.to_string(),true,None,None).await;
        assert_eq!(status,StatusCode::OK,"{saved_boundary}");
        assert_eq!(saved_boundary["revision"],11);
        let stored_bytes:i32=sqlx::query_scalar("select octet_length(indicators::text) from chart_workspaces where owner_id='admin'").fetch_one(&child).await.unwrap();
        assert!(stored_bytes>8192 && stored_bytes<=32768,"expected expanded canonical text, got {stored_bytes} bytes");
        eprintln!("workspace indicator boundary compact_bytes={} postgres_text_bytes={stored_bytes}",compact.len());
        let (status,reloaded_boundary)=request(&f.app,"/v1/chart/workspace",true).await;
        assert_eq!(status,StatusCode::OK);
        assert_eq!(reloaded_boundary,saved_boundary);
        let instances=reloaded_boundary["indicators"].as_array().unwrap();
        assert_eq!(instances.len(),8);
        for instance in instances {
            assert_eq!(instance["presentation"]["oversold"].as_f64().unwrap().to_bits(),oversold.to_bits());
            assert_eq!(instance["presentation"]["overbought"].as_f64().unwrap().to_bits(),overbought.to_bits());
        }
        let style = json!({"color":"#AB12ef","width":2,"lineStyle":"dashed","stopColor":"#dd1122","targetColor":"#22cc33"});
        let mut figure = style.clone();
        figure["id"]=json!("a"); figure["kind"]=json!("horizontalRay"); figure["points"]=json!([{"time":123,"price":0.125}]);
        let draw = |revision:i64, id:i64, drawings:Value| json!({"revision":revision,"operation":{"kind":"drawings","instrumentId":id,"drawings":drawings}}).to_string();
        let change = |revision:i64, drawings:Value, defaults:Value| json!({"revision":revision,"operation":{"kind":"drawings","instrumentId":7,"drawings":drawings,"defaults":defaults}}).to_string();
        assert_eq!(send(&f.app,change(11,json!([figure]),json!({"horizontalRay":style})),true,None,None).await.0, StatusCode::OK);
        assert_eq!(send(&f.app,change(11,json!([]),json!({"trend":style})),true,None,None).await.0, StatusCode::CONFLICT);
        let zoom = json!({"revision":12,"operation":{"kind":"zoomTimeframe","zoomTimeframe":"1M"}});
        assert_eq!(send(&f.app,zoom.to_string(),true,None,None).await.0, StatusCode::OK);
        assert_eq!(send(&f.app,draw(13,8,json!([figure])),true,None,None).await.0, StatusCode::OK);
        assert_eq!(send(&f.app,draw(14,8,json!([])),true,None,None).await.0, StatusCode::OK);
        let mut expected = saved_boundary.clone();
        expected["revision"] = json!(15);
        expected["zoomTimeframe"] = json!("1M");
        expected["drawingsByInstrument"] = json!({"7":[figure]});
        expected["drawingDefaults"] = json!({"horizontalRay":style});
        assert_eq!(request(&f.app,"/v1/chart/workspace",true).await.1, expected);
        let mut bad = style.clone(); bad["width"] = json!(6);
        for defaults in [json!({"trend":bad}),json!({"ray":style}),json!(null),json!({"trend":figure})] {
            assert_eq!(send(&f.app,change(15,json!([]),defaults),true,None,None).await.0, StatusCode::BAD_REQUEST);
        }
        assert_eq!(request(&f.app,"/v1/chart/workspace",true).await.1, expected);
        assert_eq!(send(&f.app,change(15,json!([]),json!({"priceRange":style})),true,None,None).await.0, StatusCode::OK);
        expected["revision"]=json!(16); expected["drawingsByInstrument"]=json!({}); expected["drawingDefaults"]["priceRange"]=style;
        assert_eq!(request(&reloaded.app,"/v1/chart/workspace",true).await.1, expected);
        let mut trend = expected["drawingDefaults"]["priceRange"].clone();
        trend["width"] = json!(4);
        let indicators = saved_indicators();
        assert_eq!(indicators[3]["presentation"]["triangleStyle"].as_object().unwrap().len(), 18);
        let update = json!({"revision":17,"operation":{"kind":"indicators","indicators":indicators}});
        for patch in [change(16,json!([figure]),json!({"trend":trend})), update.to_string(), draw(18,8,json!([figure]))] {
            assert_eq!(send(&f.app,patch,true,None,None).await.0, StatusCode::OK);
        }
        expected["revision"] = json!(19);
        expected["drawingDefaults"]["trend"] = trend;
        expected["drawingsByInstrument"] = json!({"7":[figure],"8":[figure]});
        expected["indicators"] = indicators;
        let fresh = fixture_with_pool(child.clone()).await;
        assert_eq!(request(&fresh.app,"/v1/chart/workspace",true).await, (StatusCode::OK, expected.clone()));
        eprintln!("workspace joint reload revision=19 drawings=2 defaults=3 triangle_style=18");
        let mut bull = expected["indicators"][3].clone();
        let mut bear = bull.clone();
        bull["computation"] = json!({"definitionId":"triangles_bullish","version":1,"instanceId":"tri:bull",
            "params":setups_indicators::DirectionalTriangles::<true>::default()});
        bear["computation"] = json!({"definitionId":"triangles_bearish","version":1,"instanceId":"tri:bear",
            "params":setups_indicators::DirectionalTriangles::<false>::default()});
        bull["computation"]["params"]["timeframes"] = json!(["5m","1m"]);
        bear["computation"]["params"]["timeframes"] = json!(["1m","5m"]);
        bear["computation"]["params"]["bearishDescending"] = json!(false);
        bear["computation"]["params"]["touchAtr"] = json!(0.375);
        bear["visible"] = json!(false);
        bear["presentation"]["triangleStyle"]["textSize"] = json!(14);
        let patch = |revision: i64, list: &Value| json!({"revision":revision,
            "operation":{"kind":"indicators","indicators":list}}).to_string();
        expected["indicators"].as_array_mut().unwrap().extend([bull, bear]);
        for revision in [19, 20] {
            if revision == 20 {
                let bull = &mut expected["indicators"][4];
                bull["visible"] = json!(false);
                bull["computation"]["params"]["bullishAscending"] = json!(false);
                bull["presentation"]["triangleStyle"]["showPole"] = json!(true);
            }
            assert_eq!(send(&f.app,patch(revision,&expected["indicators"]),true,None,None).await.0, StatusCode::OK);
            expected["revision"] = json!(revision + 1);
            assert_eq!(request(&fresh.app,"/v1/chart/workspace",true).await, (StatusCode::OK, expected.clone()));
        }
        let stored = async || sqlx::query_scalar::<_,String>("select indicators::text from chart_workspaces where owner_id='admin'")
            .fetch_one(&child).await.unwrap();
        let before = stored().await;
        assert_eq!(send(&f.app,select(21,42),true,None,None).await.0, StatusCode::OK);
        expected["revision"] = json!(22);
        expected["selectedInstrumentId"] = json!(42);
        assert_eq!(stored().await, before);
        assert_eq!(request(&fresh.app,"/v1/chart/workspace",true).await, (StatusCode::OK, expected.clone()));
        for (i, wrong) in [(4,"triangles_bearish"),(5,"triangles_bullish")] {
            let mut bad = expected["indicators"].clone();
            bad[i]["computation"]["definitionId"] = json!(wrong);
            assert_eq!(send(&f.app,patch(22,&bad),true,None,None).await,
                (StatusCode::BAD_REQUEST,json!({"error":"invalid_chart_workspace_indicators"})));
            assert_eq!(request(&fresh.app,"/v1/chart/workspace",true).await, (StatusCode::OK, expected.clone()));
        }
        assert_eq!(stored().await, before);
        eprintln!("workspace directional reload revision=22 legacy+bull+bear select unchanged, both swaps rejected");
        assert_eq!(db::get(&child,"other-owner").await.unwrap(), other);
        let mut unsupported=saved_indicators();unsupported[0]["computation"]["version"]=json!(2);
        sqlx::query("update chart_workspaces set indicators=$1 where owner_id='admin'").bind(&unsupported).execute(&child).await.unwrap();
        assert_eq!(request(&f.app,"/v1/chart/workspace",true).await,(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"chart_workspace_unavailable"})));
        assert_eq!(send(&f.app,select(9,7),true,None,None).await,(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"chart_workspace_unavailable"})));
        assert_eq!(sqlx::query_scalar::<_,Value>("select indicators from chart_workspaces where owner_id='admin'").fetch_one(&child).await.unwrap(),unsupported,"unknown saved versions must remain untouched, not dropped by unrelated writes");
        sqlx::query("update chart_workspaces set indicators=$1 where owner_id='admin'").bind(saved_indicators()).execute(&child).await.unwrap();
        // Simulate out-of-band corruption beyond the normal DB CHECK as well.
        sqlx::query("alter table chart_workspaces drop constraint chart_workspaces_rsi_panel_ratio_check").execute(&child).await.unwrap();
        sqlx::query("update chart_workspaces set rsi_panel_ratio=0.9 where owner_id='admin'").execute(&child).await.unwrap();
        assert_eq!(request(&f.app,"/v1/chart/workspace",true).await,(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"chart_workspace_unavailable"})));
        assert!(f.source.requests.lock().unwrap().is_empty());
        assert!(reloaded.source.requests.lock().unwrap().is_empty());
    }).await }).await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}
