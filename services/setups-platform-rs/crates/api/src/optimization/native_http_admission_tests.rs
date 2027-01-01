use super::*;
use futures::FutureExt;
use setups_domain::{SPIKE_ALGORITHM_ID, SPIKE_DROP_ALGORITHM_ID};
use setups_domain::resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION};

const KEY: &str = "native-http-admission-fixture";

fn request() -> Value {
    json!({
        "algorithmId":RESISTANCE_SHORT_ALGORITHM_ID,"algorithmVersion":RESISTANCE_SHORT_ALGORITHM_VERSION,
        "algorithmParams":setups_domain::ResistanceShortParams::default(),
        "algorithmSearch":{"requireDivergence":[false,true],"imbalance.timeframes":[["15m","2h"],["1h"]]},
        "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},
        "analyticsSearch":{},"direction":"short","fromUnix":1790812800_i64,"toUnix":1790899200_i64,
        "instruments":[{"exchange":"fixture","category":"linear","symbol":"NATIVE"}],
        "setupMaturity":0,"minSetupsPerDay":0,"horizonMinutes":60,"tpLevels":[4],"slLevels":[4],
        "minClosedPerCell":1,"seed":42,"maxTrials":2,"maxSeconds":120
    })
}

fn router(pool: PgPool, available: Arc<AtomicBool>, config: OptimizationConfig) -> Router {
    let auth = Arc::new(SessionAuth::new(&[KEY.into()]));
    Router::new()
        .merge(crate::controls::controls_router(Arc::new(crate::controls::ControlsState {
            pool:pool.clone(), auth:auth.clone(), market_url:"http://127.0.0.1:1".into(), market_key:String::new(),
        })))
        .merge(crate::continuous::continuous_router(Arc::new(crate::continuous::ContinuousState {
            pool:pool.clone(), auth:auth.clone(), config:Default::default(), notify:Arc::new(Notify::new()), available:available.clone(),
        })))
        .merge(optimization_router(Arc::new(OptimizationState {
            pool:pool.clone(), auth:auth.clone(), config, notify:Arc::new(Notify::new()), available,
        })))
        .merge(crate::study_actual::study_actual_router(Arc::new(crate::replay::ReplayState {
            pool, auth, market_url:"http://127.0.0.1:1".into(), market_key:String::new(), limits:Default::default(),
        })))
}

#[tokio::test]
async fn native_http_admission_auth_version_unknown_and_validation_precede_database() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://fixture@127.0.0.1:1/unused_test").unwrap();
    let app = router(pool.clone(), Arc::new(AtomicBool::new(false)), Default::default());
    for (method,path) in [
        ("GET","/v1/algorithms"),("PUT","/v1/algorithms/resistance_short"),
        ("GET","/v1/optimization-drafts/resistance_short"),("PUT","/v1/optimization-drafts/resistance_short"),
        ("POST","/v1/optimization-studies"),("GET","/v1/continuous-studies?algorithmId=resistance_short"),
        ("GET","/v1/continuous-studies/resistance_short"),("PUT","/v1/continuous-studies/resistance_short"),
        ("POST","/v1/continuous-studies/resistance_short/start"),("POST","/v1/continuous-studies/resistance_short/pause"),
        ("POST","/v1/continuous-studies/resistance_short/stop"),("POST","/v1/continuous-studies/resistance_short/recovery/retry"),
        ("GET","/v1/adaptive-profiles?algorithmId=resistance_short"),("GET","/v1/adaptive-profiles/1"),
        ("POST","/v1/adaptive-profiles/1/stop"),("POST","/v1/adaptive-profiles/1/play"),
        ("GET","/v1/adaptive-live/resistance_short/permission"),("PUT","/v1/adaptive-live/resistance_short/permission"),
    ] {
        let response=app.clone().oneshot(Request::builder().method(method).uri(path)
            .header("content-type","application/json").body(Body::from("{}")).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::UNAUTHORIZED,"{method} {path}");
    }
    use setups_domain::triangles::{DirectionalTrianglesParams, GeometryTrianglesParams};
    for (id,side,v1,v2) in [
        ("triangles_bullish","long",json!(DirectionalTrianglesParams::<true>::default()),json!(GeometryTrianglesParams::<true>::default())),
        ("triangles_bearish","short",json!(DirectionalTrianglesParams::<false>::default()),json!(GeometryTrianglesParams::<false>::default())),
    ] {
        for (version,params,status) in [("1",&v1,StatusCode::SERVICE_UNAVAILABLE),("2",&v2,StatusCode::SERVICE_UNAVAILABLE),
            ("2",&v1,StatusCode::BAD_REQUEST),("1",&v2,StatusCode::BAD_REQUEST),("3",&v2,StatusCode::CONFLICT)] {
            let mut r=request();
            r["algorithmId"]=json!(id);
            r["algorithmVersion"]=json!(version);
            r["direction"]=json!(side);
            r["algorithmParams"]=params.clone();
            r["algorithmSearch"]=json!({});
            let response=app.clone().oneshot(Request::builder().method("POST").uri("/v1/optimization-studies")
                .header("x-api-key",KEY).header("content-type","application/json")
                .body(Body::from(r.to_string())).unwrap()).await.unwrap();
            assert_eq!(response.status(),status,"{id}@{version}");
            if status==StatusCode::SERVICE_UNAVAILABLE {
                let bytes=axum::body::to_bytes(response.into_body(),4096).await.unwrap();
                assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["error"],"optimization_runtime_unavailable");
            }
        }
    }
    let mut legacy=request();
    legacy["algorithmId"]=json!(SPIKE_ALGORITHM_ID);
    legacy["algorithmParams"]=json!(setups_domain::SpikeParams::default());
    legacy["algorithmSearch"]=json!({});
    for (value,status,error) in [
        {let mut r=request();r["algorithmVersion"]=json!("0.0.0");(r,StatusCode::CONFLICT,"algorithm_version_changed")},
        {let mut r=legacy.clone();r["algorithmId"]=json!("manual-dispatch-fixture");r["algorithmVersion"]=json!(setups_domain::SPIKE_ALGORITHM_VERSION);(r,StatusCode::SERVICE_UNAVAILABLE,"optimization_runtime_unavailable")},
        {let mut r=legacy.clone();r["algorithmId"]=json!("manual-dispatch-fixture");r["algorithmVersion"]=json!(setups_domain::SPIKE_ALGORITHM_VERSION);r["algorithmParams"]["priceGrowthPct"]=json!("1001");(r,StatusCode::BAD_REQUEST,"invalid_request")},
        {let mut r=legacy.clone();r["algorithmVersion"]=json!("0.0.0");(r,StatusCode::CONFLICT,"algorithm_version_changed")},
        {let mut r=legacy;r["algorithmId"]=json!("unknown");(r,StatusCode::BAD_REQUEST,"unknown_algorithm")},
        {let mut r=request();r["direction"]=json!("long");(r,StatusCode::BAD_REQUEST,"invalid_request")},
        {let mut r=request();r["algorithmSearch"]=json!({"requireDivergence":["false"]});(r,StatusCode::BAD_REQUEST,"invalid_request")},
        {let mut r=request();r["instruments"]=json!([]);(r,StatusCode::BAD_REQUEST,"invalid_request")},
    ] {
        let response=app.clone().oneshot(Request::builder().method("POST").uri("/v1/optimization-studies")
            .header("x-api-key",KEY).header("content-type","application/json")
            .body(Body::from(value.to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(),status);
        let bytes=axum::body::to_bytes(response.into_body(),4096).await.unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["error"],error);
    }
    for (method,path,body) in [
        ("PUT","/v1/adaptive-live/unknown/permission",json!({"enabled":true})),
        ("POST","/v1/continuous-studies/resistance_short/slots/1/live-readmission",json!({})),
        ("PUT","/v1/algorithms/resistance_short",json!({"enabled":true})),
    ] {
        let response=app.clone().oneshot(Request::builder().method(method).uri(path)
            .header("x-api-key",KEY).header("content-type","application/json")
            .body(Body::from(body.to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::BAD_REQUEST,"{method} {path}");
    }
    pool.close().await;
    for (id, body, status, error) in [
        ("unknown", json!({}), StatusCode::BAD_REQUEST, "invalid_algorithm_id"),
        (RESISTANCE_SHORT_ALGORITHM_ID, json!({"enabled":true,"extra":1}), StatusCode::BAD_REQUEST, "invalid_live_permission"),
        (RESISTANCE_SHORT_ALGORITHM_ID, json!({"enabled":true}), StatusCode::CONFLICT, "native_activation_authority_cut_closed"),
    ] {
        let response=app.clone().oneshot(Request::builder().method("PUT").uri(format!("/v1/adaptive-live/{id}/permission"))
            .header("x-api-key",KEY).header("content-type","application/json")
            .body(Body::from(body.to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(),status);
        let bytes=axum::body::to_bytes(response.into_body(),4096).await.unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["error"],error);
    }
}

#[tokio::test]
async fn native_http_admission_uses_trusted_server_resource_ceilings_before_database() {
    use axum::{body::Body,http::Request};
    use tower::ServiceExt;
    let pool=sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://fixture@127.0.0.1:1/unused_test").unwrap();
    for (resource,config,value) in [
        {let mut c=OptimizationConfig::default();c.max_instruments=1;
            let mut r=request();r["instruments"].as_array_mut().unwrap().push(json!({"exchange":"fixture","category":"linear","symbol":"SECOND"}));("instruments",c,r)},
        {let mut c=OptimizationConfig::default();c.max_domain_values=1;("domain_values",c,request())},
        {let mut c=OptimizationConfig::default();c.max_working_bytes=1;("native_retained_bytes",c,request())},
        {let mut c=OptimizationConfig::default();c.manual.max_spec_bytes=64;("normalized_request_bytes",c,request())},
    ] {
        let app=router(pool.clone(),Arc::new(AtomicBool::new(false)),config);
        let response=app.oneshot(Request::builder().method("POST").uri("/v1/optimization-studies")
            .header("x-api-key",KEY).header("content-type","application/json")
            .body(Body::from(value.to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::TOO_MANY_REQUESTS,"{resource}");
        let bytes=axum::body::to_bytes(response.into_body(),4096).await.unwrap();
        let value:Value=serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"],"resource_limit");assert_eq!(value["resource"],resource);
    }
    pool.close().await;
}

pub(super) async fn isolated_pool(database: &str) -> PgPool {
    use sqlx::postgres::{PgConnectOptions,PgPoolOptions};
    let options:PgConnectOptions=std::env::var("TEST_DATABASE_URL").expect("isolated TEST_DATABASE_URL required").parse().unwrap();
    assert_eq!(options.get_database(),Some(database));
    let socket=options.get_socket().expect("private Unix socket required");
    assert_eq!(socket.parent(),Some(std::path::Path::new("/tmp/opencode")));
    assert!(socket.file_name().unwrap().to_str().unwrap().starts_with("native-http-admission."));
    let pool=PgPoolOptions::new().max_connections(4).acquire_timeout(Duration::from_secs(2)).connect_with(options).await.unwrap();
    let baseline=include_str!("../../../db/migrations/0010_baseline.sql").lines()
        .filter(|line|!line.starts_with('\\')&&!line.starts_with("SET transaction_timeout")&&!line.contains("set_config('search_path'"))
        .collect::<Vec<_>>().join("\n");
    sqlx::raw_sql(&baseline).execute(&pool).await.unwrap();
    sqlx::raw_sql("set search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0009_legacy','fixture')").execute(&pool).await.unwrap();
    setups_db::migrate::ensure_migrations(&pool).await.unwrap();
    pool
}

#[tokio::test]
#[ignore = "requires fresh triangle_fixed_identity_test on native-http-admission Unix socket"]
async fn triangle_fixed_identity_pg_isolates_same_minute() {
    use setups_domain::triangles::DirectionalTrianglesParams;
    let pool = isolated_pool("triangle_fixed_identity_test").await;
    let sides = [
        (DirectionalTrianglesParams::<true>::IDENTITY, serde_json::json!(DirectionalTrianglesParams::<true>::default())),
        (DirectionalTrianglesParams::<false>::IDENTITY, serde_json::json!(DirectionalTrianglesParams::<false>::default())),
    ];
    // Both sides deliberately use the same figure ID to exercise algorithm isolation.
    let insert = async |conn: &mut sqlx::PgConnection, side: usize, at: i64| {
        let (id, params) = &sides[side];
        sqlx::query_scalar::<_,i32>("insert into live_setups(exchange_code,category,symbol,algorithm_id,
            algorithm_version,params,open_time,close_time,close_price,details) values
            ('test','linear','ABC',$1,$2,$3,to_timestamp($4),to_timestamp($5),'100',$6)
            on conflict(exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,
                (coalesce(details #>> '{figure,id}', '')))
            where adaptive_slot_id is null and algorithm_id in ('triangles_bullish','triangles_bearish')
            do nothing returning id")
            .bind(id.algorithm_id).bind(id.version).bind(params).bind(at as f64).bind((at+60) as f64)
            .bind(serde_json::json!({"figure":{"id":format!("tri:v1:1m:0:{at}")}}))
            .fetch_optional(conn).await.unwrap()
    };
    let last = async |side: usize| {
        let (id, params) = &sides[side];
        setups_db::runs::last_live_setup_open_time(&pool,"test","linear","ABC",id.algorithm_id,id.version,params,None).await.unwrap()
    };
    for (first,second,at,previous) in [(0,1,660,None),(1,0,720,Some(660))] {
        let mut pending = pool.begin().await.unwrap();
        let a = insert(&mut pending,first,at).await.unwrap();
        let mut other = pool.begin().await.unwrap();
        sqlx::query("set local lock_timeout='1s'").execute(&mut *other).await.unwrap();
        let b = insert(&mut other,second,at).await.unwrap();
        assert_ne!(a,b);
        other.commit().await.unwrap();
        assert_eq!(last(second).await,Some(at));
        assert_eq!(last(first).await,previous);
        pending.commit().await.unwrap();
        for side in [first,second] {
            assert_eq!(last(side).await,Some(at));
            assert_eq!(insert(&mut *pool.acquire().await.unwrap(),side,at).await,None);
        }
        eprintln!("fixed index open={at} first={} second={} independent_commit=true duplicates=0",sides[first].0.algorithm_id,sides[second].0.algorithm_id);
    }
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where adaptive_slot_id is null").fetch_one(&pool).await.unwrap(),4);
    // The old fixed conflict target must still infer its partial index, even
    // when an unrelated details field changes between attempts.
    for algorithm in ["price_volume_spike", "price_drop_volume_spike", "resistance_short"] {
        for attempt in 0..2 {
            let inserted = sqlx::query_scalar::<_,i32>("insert into live_setups(exchange_code,category,symbol,
                algorithm_id,algorithm_version,params,open_time,close_time,close_price,details) values
                ('test','linear','ABC',$1,'1','{}',to_timestamp(660),to_timestamp(720),'100',$2)
                on conflict(exchange_code,category,symbol,algorithm_id,algorithm_version,open_time)
                where adaptive_slot_id is null and algorithm_id not in ('triangles_bullish','triangles_bearish')
                do nothing returning id")
                .bind(algorithm).bind(serde_json::json!({"figure":{"id":attempt.to_string()}}))
                .fetch_optional(&pool).await.unwrap();
            assert_eq!(inserted.is_some(), attempt == 0, "{algorithm}");
        }
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires fresh triangle_original_test on native-http-admission Unix socket"]
async fn triangle_original_pg_http_read_only() {
    use crate::study_actual::model;
    use setups_db::study_display::{ManualArchive, OriginalMinute};
    use sha2::{Digest, Sha256};
    use setups_domain::triangles::{DirectionalTrianglesParams, TrianglesParams};
    let pool = isolated_pool("triangle_original_test").await;
    let app = router(pool.clone(), Arc::new(AtomicBool::new(false)), Default::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1/optimization-studies", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(5)).build().unwrap();
    let result = std::panic::AssertUnwindSafe(async {
        let mut hashes = std::collections::BTreeSet::new();
        for (algorithm,side,params,tp,sl,wins,losses,score,tail) in [
            ("triangles_bullish","long",json!(DirectionalTrianglesParams::<true>::default()),4.,4.,2,0,1.0,60),
            ("triangles_bearish","short",json!(DirectionalTrianglesParams::<false>::default()),6.,3.,0,1,-1.0,120),
            ("triangles","short",json!(TrianglesParams::default()),3.,3.,1,1,0.0,180),
        ] {
            let hash = format!("{:x}",Sha256::digest(algorithm.as_bytes()));
            let closed = wins + losses;
            for case in ["valid","row","version","direction","missing","foreign"] {
                if algorithm == "triangles" && case != "valid" { continue; }
                let mut spec = request();
                spec["tpLevels"] = json!([tp]);
                spec["slLevels"] = json!([sl]);
                let cutoff = spec["toUnix"].as_i64().unwrap() + tail;
                spec["algorithmId"] = json!(algorithm);
                spec["algorithmVersion"] = json!(if case == "version" { "2" } else { "1" });
                spec["algorithmParams"] = params.clone();
                spec["algorithmSearch"] = json!({});
                spec["direction"] = json!(if case != "direction" { side } else if side == "long" { "short" } else { "long" });
                let mut winner = params.clone();
                if case == "missing" { winner.as_object_mut().unwrap().remove("signalMode"); }
                if case == "foreign" { winner[if side == "long" { "bearishAscending" } else { "bullishAscending" }] = json!(true); }
                let best = json!({"score":score,"partial":false,"params":winner,"trialIndex":0,"conclusions":[],
                    "analytics":{"clusterEnabled":false,"timeShiftMinutes":0,"horizonMinutes":60},
                    "matrix":[{"tpPct":tp,"slPct":sl,"riskExpectancy":score,"closedCount":closed,
                        "tpCount":wins,"slCount":losses,"unclosedCount":0,"noDataCount":0,"priceChangeFilteredCount":0}],
                    "provenance":{"optimizerVersion":"fixture","seed":42,"snapshotHash":hash,"capturedAt":"2026-10-02T01:00:00Z"},
                    "support":{"score":score,"setupCount":closed,"selectedSetupCount":closed,"evaluatedMinutes":1440,"warmupMinutes":0}});
                let id:i64 = sqlx::query_scalar("insert into optimization_studies (algorithm_id,status,spec,progress,execution_started_at,manual_execution_reserved) values ($1,'running',$2,'{}',now(),true) returning id")
                    .bind(if case == "row" { "triangles" } else { algorithm }).bind(&spec).fetch_one(&pool).await.unwrap();
                let archive = (case == "valid").then(|| ManualArchive {
                    observation_cutoff:cutoff, tp_pct:tp, sl_pct:sl, kernel:"original-manual-close-1".into(), model_daily:None,
                    minutes:(0..closed).map(|i| OriginalMinute {
                        signal_close_unix:spec["fromUnix"].as_i64().unwrap()+60*(i+1), closed_count:1,
                        tp_count:u64::from(i<wins), sl_count:u64::from(i>=wins), sum_r:if i<wins {tp/sl} else {-1.},
                    }).collect(),
                });
                db::finish_with_original_archive(&pool,id,"completed",&json!({}),Some(&json!({"best":best})),None,&json!([]),archive.as_ref()).await.unwrap();
                let data:Value = client.get(format!("{base}/{id}/actual?timeZone=UTC")).header("x-api-key",KEY)
                    .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
                assert_eq!(data["eligibility"]["eligible"],false);
                let winner = model::original_source(&pool,id,"admin").await;
                if case == "valid" && algorithm != "triangles" {
                    assert_eq!(winner.unwrap().params,best["params"]);
                } else {
                    assert_eq!(winner.unwrap_err(),match case {
                        "row" | "version" | "direction" => "algorithm_version_unavailable",
                        _ => "winning_parameters_unavailable",
                    });
                }
                if case == "valid" {
                    let source = model::original_view(&pool,id,"admin").await.unwrap();
                    assert_eq!(source.algorithm_id,algorithm);
                    assert_eq!(json!(source.direction),side);
                    assert_eq!(data["originalReport"]["originalEndpoint"]["decisionR"]["value"],score,"{data}");
                    assert_eq!(data["originalReport"]["researchPeriodEndUnix"],spec["toUnix"]);
                    let days = data["originalReport"]["display"]["daily"].as_array().unwrap();
                    assert_eq!(days.len(),1);
                    assert_eq!(days[0]["meanR"],score);
                    assert_eq!(days[0]["sumR"],score*closed as f64);
                    crate::study_presentation::initialize_study(&pool,"admin",id,&source.source_identity).await.unwrap();
                    let detail:Value = client.get(format!("{base}/{id}")).header("x-api-key",KEY).send().await.unwrap()
                        .error_for_status().unwrap().json().await.unwrap();
                    let presentation = &detail["currentPresentation"];
                    assert_eq!(presentation["status"],"available","{algorithm}: {presentation}");
                    let snapshot = &presentation["snapshot"];
                    assert_eq!(snapshot["source"],"initial");
                    assert_eq!(snapshot["revision"],1);
                    assert_eq!(snapshot["studyId"],id);
                    assert_eq!(snapshot["originalSnapshotHash"],hash);
                    assert_eq!(snapshot["observationCutoff"],cutoff);
                    assert!(snapshot["objective"]["forecast"].is_null());
                    assert_eq!(snapshot["tpPct"],tp);
                    assert_eq!(snapshot["slPct"],sl);
                    for (key,n) in [("closedCount",closed),("tpCount",wins),("slCount",losses)] {
                        assert_eq!(days[0][key],n);
                        assert_eq!(snapshot[key],n);
                    }
                    for key in ["meanR","decisionR","selectedObjectiveR"] { assert_eq!(snapshot[key],score); }
                    let response = client.get(format!("{base}/{id}/presentation.png?revision=1")).header("x-api-key",KEY)
                        .send().await.unwrap().error_for_status().unwrap();
                    assert_eq!(response.headers()["content-type"],"image/png");
                    let png = response.bytes().await.unwrap();
                    assert!(png.starts_with(b"\x89PNG\r\n\x1a\n"));
                    assert_eq!(&png[16..24], &[0,0,3,132,0,0,1,64]);
                    assert!(png.ends_with(b"IEND\xaeB`\x82"));
                    let digest = format!("{:x}",Sha256::digest(&png));
                    assert_eq!(snapshot["pngSha256"],digest);
                    eprintln!("{algorithm} cutoff={cutoff} png={} sha256={digest}",png.len());
                    assert!(hashes.insert(digest));
                } else {
                    assert!(data["originalReport"].is_null());
                    assert_eq!(data["originalReportUnavailableReason"],if matches!(case,"missing"|"foreign") {
                        "winning_parameters_unavailable"
                    } else { "algorithm_version_unavailable" },"{algorithm} {case}");
                }
            }
        }
    }).catch_unwind().await;
    server.abort();
    let _ = server.await;
    pool.close().await;
    if let Err(error) = result { std::panic::resume_unwind(error); }
}

#[tokio::test]
#[ignore = "requires fresh triangle_catalog_test on native-http-admission Unix socket"]
async fn triangle_catalog_pg_manual_and_drafts() {
    const GET: reqwest::Method = reqwest::Method::GET;
    const PUT: reqwest::Method = reqwest::Method::PUT;
    use setups_domain::triangles::DirectionalTrianglesParams;
    let pool = isolated_pool("triangle_catalog_test").await;
    let app = router(pool.clone(), Arc::new(AtomicBool::new(false)), Default::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let result = std::panic::AssertUnwindSafe(async {
        let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(5)).build().unwrap();
        let send = |method, path: &str, body: Value, status: StatusCode| {
            let request = client.request(method, format!("{base}{path}")).header("x-api-key", KEY);
            async move {
                let response = request.json(&body).send().await.unwrap();
                let actual = response.status();
                let data = response.json::<Value>().await.unwrap();
                assert_eq!(actual, status, "{data}");
                data
            }
        };
        let manual = "/v1/algorithms?scope=manual";
        let draft = "/v1/optimization-drafts/triangles";
        for path in [manual, draft] {
            assert_eq!(client.get(format!("{base}{path}")).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
        }
        let default = send(GET, "/v1/algorithms", Value::Null, StatusCode::OK).await;
        let rows = default["algorithms"].as_array().unwrap();
        assert_eq!(rows.iter().map(|r| r["id"].as_str().unwrap()).collect::<Vec<_>>(), [SPIKE_ALGORITHM_ID, SPIKE_DROP_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_ID,"triangles_bullish","triangles_bearish"]);
        let catalog = send(GET, manual, Value::Null, StatusCode::OK).await;
        let cards = catalog["algorithms"].as_array().unwrap();
        assert_eq!(cards.len(), 5);
        assert_eq!(cards, rows);
        for card in cards {
            let id = card["id"].as_str().unwrap();
            assert_eq!(card["continuousSupported"], true, "{id}");
            assert_eq!(card["actualRefreshSupported"], id != RESISTANCE_SHORT_ALGORITHM_ID, "{id}");
        }
        let mut saved_drafts = Vec::new();
        for (triangle, id, direction, params, fields) in [
            (&cards[3], "triangles_bullish", "long", json!(DirectionalTrianglesParams::<true>::default()), DirectionalTrianglesParams::<true>::fields()),
            (&cards[4], "triangles_bearish", "short", json!(DirectionalTrianglesParams::<false>::default()), DirectionalTrianglesParams::<false>::fields()),
        ] {
            assert_eq!(triangle["id"], id);
            assert_eq!(triangle["version"], "1");
            assert_eq!(triangle["manualOnly"], false);
            assert_eq!(triangle["continuousSupported"], true);
            assert_eq!(triangle["actualRefreshSupported"], true);
            assert_eq!(triangle["manualSupported"], true);
            assert_eq!(triangle["draftSupported"], true);
            assert_eq!(triangle["enabled"], false);
            assert_eq!(triangle["liveSupport"], json!({"fixed":true,"adaptive":true}));
            assert_eq!(triangle["studyDirections"], json!([direction]));
            assert_eq!(triangle["params"], params);
            assert_eq!(triangle["fields"], fields);
            let settings = format!("/v1/algorithms/{id}");
            assert_eq!(client.put(format!("{base}{settings}")).json(&json!({"enabled":true})).send().await.unwrap().status(),StatusCode::UNAUTHORIZED);
            let toggle = async |enabled:bool| send(PUT,&settings,json!({"enabled":enabled}),StatusCode::OK).await;
            assert_eq!(toggle(true).await["params"],params);
            assert_eq!(setups_db::settings_get(&pool,&format!("algorithm:{id}")).await.unwrap().unwrap()["params"],params);
            assert_eq!(&toggle(false).await,triangle);
            let saved=send(PUT,&settings,json!({"params":{"atrPeriod":2}}),StatusCode::OK).await;
            assert_eq!(saved["enabled"],false);
            assert_eq!(saved["params"]["atrPeriod"],2);
            let on=toggle(true).await;
            assert_eq!(on["enabled"],true);
            assert_eq!(on["params"],saved["params"]);
            let mut expected=default.clone();
            expected["algorithms"][if direction=="long" {3} else {4}]=on;
            assert_eq!(send(GET,manual,Value::Null,StatusCode::OK).await,expected);
            assert!(!setups_db::continuous::profiles::permission(&pool,"admin",id).await.unwrap());
            assert_eq!(toggle(false).await,saved);
            let mut geometry=triangle["geometryDraft"]["params"].clone();
            geometry["minQuality"]=json!(73);
            let selected=send(PUT,&settings,json!({"algorithmVersion":"2","params":geometry}),StatusCode::OK).await;
            assert_eq!(selected["fixedVersion"],"2");
            assert_eq!(selected["fixedParams"],geometry);
            assert_eq!(selected["enabled"],false);
            assert_eq!(selected["params"],params);
            assert_eq!(selected["geometryDraft"],triangle["geometryDraft"]);
            for bad in [json!({"algorithmVersion":"1"}),json!({"algorithmVersion":null,"params":params}),
                json!({"algorithmVersion":"1","params":geometry}),json!({"algorithmVersion":"3","params":params})] {
                send(PUT,&settings,bad,StatusCode::BAD_REQUEST).await;
            }
            send(PUT,&settings,json!({"params":params}),StatusCode::CONFLICT).await;
            assert_eq!(toggle(false).await,selected);
            assert_eq!(&send(PUT,&settings,json!({"algorithmVersion":"1","params":params}),StatusCode::OK).await,triangle);
            let path = format!("/v1/optimization-drafts/{id}");
            assert!(send(GET, &path, Value::Null, StatusCode::OK).await["value"].is_null());
            let (own, foreign, opposite, frames) = if direction == "long" {
                ("bullishAscending", "bearishAscending", "short", r#"["15m","1h"]"#)
            } else {
                ("bearishDescending", "bullishDescending", "long", r#"["1h","15m"]"#)
            };
            let value = json!({"version":1,"shared":{"scope":{"direction":direction},"algorithmDomains":{
                own:{"baseline":"false"},"timeframes":{"baseline":frames},"touchAtr":{"baseline":"0."}
            }}});
            let expected = json!({"algorithmId":id,"value":value});
            assert_eq!(send(PUT, &path, json!({"value":value}), StatusCode::OK).await, expected);
            for invalid in [json!({"scope":{"direction":opposite}}),json!({"algorithmDomains":{foreign:{}}}),json!({"algorithmDomains":{"bullish":{}}})] {
                assert_eq!(send(PUT, &path, json!({"value":{"shared":invalid}}), StatusCode::BAD_REQUEST).await["error"], "invalid_directional_draft");
            }
            saved_drafts.push((path, expected));
            let mut spec = request();
            spec["algorithmId"] = json!(id);
            spec["algorithmVersion"] = json!("1");
            spec["algorithmParams"] = params;
            spec["algorithmSearch"] = json!({});
            spec["direction"] = json!(opposite);
            assert_eq!(send(reqwest::Method::POST, "/v1/optimization-studies", spec, StatusCode::BAD_REQUEST).await["error"], "invalid_request");
        }
        assert!(send(GET, draft, Value::Null, StatusCode::OK).await["value"].is_null());
        let value = json!({"version":1,"shared":{"algorithmDomains":{
            "timeframes":{"baseline":r#"["1h","15m"]"#,"search":true,"values":r#"[["15m","1h"],["1h","15m"]]"#},
            "signalMode":{"baseline":"retest","search":true,"values":"recognition, breakout, retest"}
        }}});
        for method in [PUT, GET] {
            let saved = send(method, draft, json!({"value":value}), StatusCode::OK).await;
            assert_eq!(saved, json!({"algorithmId":"triangles","value":value}));
        }
        for (path, expected) in saved_drafts {
            assert_eq!(send(GET, &path, Value::Null, StatusCode::OK).await, expected);
        }
        for method in [GET, PUT] {
            assert_eq!(send(method, "/v1/optimization-drafts/unknown", json!({"value":{}}), StatusCode::BAD_REQUEST).await["error"], "unknown_algorithm");
        }
        for row in &rows[..3] {
            let path = format!("/v1/optimization-drafts/{}", row["id"].as_str().unwrap());
            assert!(send(GET, &path, Value::Null, StatusCode::OK).await["value"].is_null());
        }
        send(PUT, "/v1/algorithms/triangles", json!({"enabled":false}), StatusCode::NOT_FOUND).await;
        send(GET, "/v1/continuous-studies/triangles", Value::Null, StatusCode::BAD_REQUEST).await;
        send(GET, "/v1/adaptive-profiles?algorithmId=triangles", Value::Null, StatusCode::BAD_REQUEST).await;
        assert!(crate::controls::replay_adapter("triangles").is_none());
        assert!(crate::controls::actual_refresh_supported("triangles").is_none());
        assert_eq!(send(GET, "/v1/algorithms", Value::Null, StatusCode::OK).await, default);

        let history = "/v1/optimization-studies";
        let mut records = Vec::new();
        for (id, direction) in [
            (SPIKE_ALGORITHM_ID,"short"), ("triangles_bullish","long"), ("triangles","short"),
            (SPIKE_DROP_ALGORITHM_ID,"long"), ("triangles_bearish","short"),
            (RESISTANCE_SHORT_ALGORITHM_ID,"short"), ("triangles","long"), ("triangles_bullish","long"),
        ] {
            let version = manual_algorithm_version(id).unwrap_or("1");
            let spec = json!({"algorithmId":id,"algorithmVersion":version,"direction":direction});
            let study: i64 = sqlx::query_scalar("insert into optimization_studies (algorithm_id,status,spec,progress) values ($1,'completed',$2,'{}') returning id")
                .bind(id).bind(&spec).fetch_one(&pool).await.unwrap();
            records.push((study,spec));
        }
        records.reverse();
        for filter in [None, Some("triangles"), Some("triangles_bullish"), Some("triangles_bearish"),
            Some(SPIKE_ALGORITHM_ID), Some(SPIKE_DROP_ALGORITHM_ID), Some(RESISTANCE_SHORT_ALGORITHM_ID)] {
            let expected: Vec<_> = records.iter().filter(|(_,spec)| filter.is_none_or(|id| spec["algorithmId"] == id)).collect();
            for (limit,offset) in [(20,0),(1,1)] {
                let mut path = format!("{history}?limit={limit}&offset={offset}");
                if let Some(id) = filter { path.push_str(&format!("&algorithmId={id}")); }
                let page = send(GET,&path,Value::Null,StatusCode::OK).await;
                assert_eq!(page["total"],expected.len(),"{path}");
                let actual: Vec<_> = page["studies"].as_array().unwrap().iter()
                    .map(|row| (row["id"].as_i64().unwrap(),row["spec"].clone())).collect();
                assert_eq!(actual,expected.iter().copied().skip(offset).take(limit).cloned().collect::<Vec<_>>(),"{path}");
            }
        }
        assert_eq!(send(GET,&format!("{history}?algorithmId=unknown"),Value::Null,StatusCode::BAD_REQUEST).await["error"],"invalid_query");
    }).catch_unwind().await;
    server.abort();
    let _ = server.await;
    pool.close().await;
    if let Err(error) = result { std::panic::resume_unwind(error); }
}

#[tokio::test]
#[ignore = "requires isolated Unix-socket TEST_DATABASE_URL and loopback HTTP"]
async fn manual_registry_http_queue_and_history_roundtrip() {
    use setups_detector::replay_test_support::SECOND_FIXTURE;
    let pool = isolated_pool("manual_registry_test").await;
    let config = OptimizationConfig { batch_size: 1, ..Default::default() };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let market = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market_url = format!("http://{}", market.local_addr().unwrap());
    let from = request()["fromUnix"].as_i64().unwrap();
    let nested_warmup_requested = Arc::new(AtomicBool::new(false));
    let nested_market = nested_warmup_requested.clone();
    let market_app = Router::new()
        .route("/v1/instruments", axum::routing::get(|| async {
            Json(json!({"instruments":[{"id":42,"exchange":"fixture","category":"linear","symbol":"NATIVE","status":"active"}]}))
        }))
        .route("/v1/candles", axum::routing::get(move |axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>| {
            let nested_market = nested_market.clone();
            async move {
            let requested_from = query.get("fromUnix").and_then(|value| value.parse::<i64>().ok());
            if requested_from == Some(from - 5 * 60) {
                nested_market.store(true, Ordering::SeqCst);
                // Manual from_open is from-60; the maximum history is four
                // bars, then SECOND_FIXTURE emits on the second evaluated bar.
                let candles: Vec<_> = (-5..=1).map(|offset| json!({
                    "instrumentId":42,"openTimeUnix":from + offset * 60,"open":"100","high":"100",
                    "low":if offset == 1 {"90"} else {"100"},
                    "close":if offset == 1 {"95"} else {"100"},"volume":"1","quoteTurnover":"100"
                })).collect();
                return (StatusCode::OK, Json(json!({"candles":candles,"nextCursorUnix":null})));
            }
            if requested_from != Some(from - 3 * 60) {
                return (StatusCode::BAD_REQUEST, Json(json!({"error":"wrong module lookback"})));
            }
            let candles = [(from - 60, "100", "100"), (from, "90", "95")].map(|(time, low, close)| json!({
                "instrumentId":42,"openTimeUnix":time,"open":"100","high":"100","low":low,"close":close,"volume":"1","quoteTurnover":"100"
            }));
            (StatusCode::OK, Json(json!({"candles":candles,"nextCursorUnix":null})))
        }}));
    let market_server = tokio::spawn(async move { axum::serve(market, market_app).await.unwrap(); });
    let runtime = start_optimization_runtime(pool.clone(), market_url, "fixture-key".into(), config.clone()).await.unwrap();
    let app = optimization_router(Arc::new(OptimizationState {
        pool: pool.clone(), auth: Arc::new(SessionAuth::new(&[KEY.into()])), config,
        notify: runtime.notify.clone(), available: runtime.available.clone(),
    }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
    let result = std::panic::AssertUnwindSafe(async {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(3)).no_proxy().build().unwrap();
        let mut spec = request();
        spec["algorithmId"] = json!("manual-numeric-fixture");
        spec["algorithmVersion"] = json!("1");
        spec["algorithmParams"] = json!({"lookback":2});
        spec["algorithmSearch"] = json!({});
        let response = client.post(format!("{base}/v1/optimization-studies")).header("x-api-key", KEY).json(&spec).send().await.unwrap();
        let status = response.status();
        let queued: Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        assert_eq!(queued["status"], "queued");
        let id = queued["id"].as_i64().unwrap();
        let detail = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let detail: Value = client.get(format!("{base}/v1/optimization-studies/{id}")).header("x-api-key", KEY)
                    .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
                match detail["status"].as_str() {
                    Some("completed") if detail["currentPresentation"]["status"] == "available" => break detail,
                    Some("completed") if detail["currentPresentation"]["reason"] == "study_presentation_not_initialized" => tokio::time::sleep(Duration::from_millis(20)).await,
                    Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(20)).await,
                    _ => panic!("unexpected fixture outcome: {detail}"),
                }
            }
        }).await.expect("runtime must claim and complete the registered fixture");
        assert_eq!(detail["result"]["best"]["score"], 1.0);
        assert_eq!(detail["result"]["best"]["params"]["lookback"], 2);
        assert_eq!(detail["spec"]["algorithmId"], spec["algorithmId"]);
        assert_eq!(detail["spec"]["algorithmVersion"], spec["algorithmVersion"]);
        let history: Value = client.get(format!("{base}/v1/optimization-studies?algorithmId=manual-numeric-fixture"))
            .header("x-api-key", KEY).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(history["total"], 1);
        assert_eq!(history["studies"][0]["id"], id);
        assert_eq!(history["studies"][0]["status"], "completed");

        // Request pause at the first checkpoint; the worker may acknowledge it on the next batch.
        sqlx::raw_sql("create function pause_fixture_checkpoint() returns trigger language plpgsql as $$
            begin if new.checkpoint_sequence=1 then update optimization_studies set status='pausing'
            where id=new.study_id and status='running'; end if; return new; end $$;
            create trigger pause_fixture_checkpoint after update of checkpoint_sequence on manual_runtime_artifacts
            for each row execute function pause_fixture_checkpoint()").execute(&pool).await.unwrap();
        let mut nested = spec.clone();
        let mut params = (SECOND_FIXTURE.defaults)();
        assert_eq!(params, json!({"history":{"minutes":3},"label":"second"}));
        params["label"] = json!("manual-http-nested");
        nested["algorithmId"] = json!(SECOND_FIXTURE.identity.algorithm_id);
        nested["algorithmVersion"] = json!(SECOND_FIXTURE.identity.version);
        nested["algorithmParams"] = params.clone();
        nested["algorithmSearch"] = json!({"historyMinutes":[2,3,4]});
        nested["maxTrials"] = json!(3);
        let response = client.post(format!("{base}/v1/optimization-studies")).header("x-api-key", KEY)
            .json(&nested).send().await.unwrap();
        let status = response.status();
        let queued: Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        assert_eq!(queued["status"], "queued");
        let nested_id = queued["id"].as_i64().unwrap();
        assert_ne!(nested_id, id);
        let nested_detail = tokio::time::timeout(Duration::from_secs(5), async {
            let mut resumed = false;
            loop {
                let detail: Value = client.get(format!("{base}/v1/optimization-studies/{nested_id}"))
                    .header("x-api-key", KEY).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
                match detail["status"].as_str() {
                    Some("completed") if resumed => break detail,
                    Some("paused") if !resumed => {
                        assert!(matches!(detail["progress"]["evaluatedCandidates"].as_u64(), Some(1 | 2)), "{detail}");
                        let play = client.post(format!("{base}/v1/optimization-studies/{nested_id}/play"))
                            .header("x-api-key", KEY).json(&json!({"expectedControlRevision":detail["manualControl"]["revision"]}))
                            .send().await.unwrap();
                        assert_eq!(play.status(), StatusCode::ACCEPTED, "{detail}");
                        resumed = true;
                    }
                    Some("queued" | "running" | "pausing") => tokio::time::sleep(Duration::from_millis(20)).await,
                    _ => panic!("unexpected nested fixture outcome: {detail}"),
                }
            }
        }).await.expect("runtime must complete the nested replay module through the numeric executor");
        assert!(nested_warmup_requested.load(Ordering::SeqCst), "input must include maximum history 4 plus the from_open minute");
        assert_eq!(nested_detail["id"], nested_id);
        assert_eq!(nested_detail["spec"]["algorithmId"], SECOND_FIXTURE.identity.algorithm_id);
        assert_eq!(nested_detail["spec"]["algorithmVersion"], SECOND_FIXTURE.identity.version);
        assert_eq!(nested_detail["spec"]["algorithmParams"], params);
        assert_eq!(nested_detail["spec"]["algorithmSearch"], nested["algorithmSearch"]);
        assert_eq!(nested_detail["progress"]["evaluatedCandidates"], 3);
        let best = &nested_detail["result"]["best"];
        let winner = &best["params"];
        let minutes = winner["history"]["minutes"].as_i64().unwrap();
        assert!([2,3,4].contains(&minutes));
        assert_eq!(winner, &json!({"history":{"minutes":minutes},"label":"manual-http-nested"}));
        assert_eq!(best["score"], 1.0);
        assert_eq!(best["matrix"][0]["closedCount"], 1);
        assert_eq!(best["matrix"][0]["tpCount"], 1);
        assert_eq!(best["matrix"][0]["slCount"], 0);
        assert_eq!(best["support"]["warmupMinutes"], minutes);
        let (mut detector, warmup) = SECOND_FIXTURE.detector(winner).unwrap();
        assert_eq!(warmup, minutes as u64);
        let signals: Vec<_> = (-(minutes+1)..=1).filter_map(|offset| {
            let bar = setups_domain::DetectorBar { open_time_unix:from + offset * 60,
                close:(if offset == 1 {"95"} else {"100"}).into(), quote_turnover:"100".into() };
            detector(&bar).1
        }).collect();
        assert_eq!(signals, vec![json!({
            "algorithmId":SECOND_FIXTURE.identity.algorithm_id,"algorithmVersion":SECOND_FIXTURE.identity.version,
            "openTimeUnix":from,"closeTimeUnix":from+60,"closePrice":"100",
            "params":winner,"label":"manual-http-nested"
        })]);
        assert_eq!(best["support"]["setupCount"], signals.len());
        let reopened: Value = client.get(format!("{base}/v1/optimization-studies/{nested_id}"))
            .header("x-api-key", KEY).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(reopened["id"], nested_id);
        assert_eq!(reopened["status"], "completed");
        assert_eq!(reopened["result"], nested_detail["result"]);
        let nested_history: Value = client.get(format!("{base}/v1/optimization-studies?algorithmId={}", SECOND_FIXTURE.identity.algorithm_id))
            .header("x-api-key", KEY).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(nested_history["total"], 1);
        assert_eq!(nested_history["studies"][0]["id"], nested_id);
        assert_eq!(nested_history["studies"][0]["status"], "completed");
        assert_eq!(nested_history["studies"][0]["spec"]["algorithmParams"]["label"], "manual-http-nested");

        spec["maxTrials"] = json!(4);
        spec["analyticsSearch"] = json!({"clusterEnabled":[true],"clusterGapMinutes":[20,30,40]});
        let queued: Value = client.post(format!("{base}/v1/optimization-studies")).header("x-api-key", KEY)
            .json(&spec).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let id = queued["id"].as_i64().unwrap();
        let wait_status = |expected: &'static str| {
            let client = &client;
            let url = format!("{base}/v1/optimization-studies/{id}");
            tokio::time::timeout(Duration::from_secs(5), async move {
                loop {
                    let detail: Value = client.get(&url).header("x-api-key", KEY).send().await.unwrap()
                        .error_for_status().unwrap().json().await.unwrap();
                    if detail["status"] == expected { break detail; }
                    assert!(matches!(detail["status"].as_str(), Some("queued" | "running" | "pausing" | "paused" | "cancel_requested")), "{detail}");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
        };
        assert_eq!(wait_status("paused").await.unwrap()["progress"]["bestScore"], 1.0);
        assert_eq!(client.post(format!("{base}/v1/optimization-studies/{id}/cancel")).header("x-api-key", KEY)
            .send().await.unwrap().status(), StatusCode::ACCEPTED);
        let stopped = wait_status("cancelled").await.unwrap();
        assert_eq!(stopped["result"]["best"]["score"], 1.0);
        assert_eq!(stopped["result"]["best"]["partial"], true);
    }).catch_unwind().await;
    server.abort();
    let _ = server.await;
    runtime.stop().await;
    market_server.abort();
    let _ = market_server.await;
    pool.close().await;
    if let Err(panic) = result { std::panic::resume_unwind(panic); }
}

#[tokio::test]
#[ignore = "requires isolated Unix-socket TEST_DATABASE_URL and loopback HTTP"]
async fn native_http_admission_genuine_http_typed_queue_draft_and_continuous_roundtrip() {
    let pool = isolated_pool("native_http_admission_test").await;
    let mut owner=pool.acquire().await.unwrap().detach();
    // Admission ownership fixture only: no worker, claim, market IO or execution.
    sqlx::query("select pg_advisory_lock($1)").bind(db::RUNTIME_LOCK).execute(&mut owner).await.unwrap();
    let available=Arc::new(AtomicBool::new(true));
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address=listener.local_addr().unwrap();
    let (shutdown,stopped)=tokio::sync::oneshot::channel();
    let app=router(pool.clone(),available.clone(),Default::default());
    let server=tokio::spawn(async move {axum::serve(listener,app).with_graceful_shutdown(async {let _=stopped.await;}).await.unwrap();});
    let result=std::panic::AssertUnwindSafe(async {
        let client=reqwest::Client::builder().timeout(Duration::from_secs(5)).no_proxy().build().unwrap();
        let base=format!("http://{address}");
        let mut observations=Vec::new();
        let send=|method:reqwest::Method,path:&str,body:Option<Value>,key:Option<&str>| {
            let mut request=client.request(method,format!("{base}{path}")).header("x-api-key",KEY);
            if let Some(body)=body {request=request.json(&body);}
            if let Some(key)=key {request=request.header("idempotency-key",key);}
            async move {let response=request.send().await.unwrap();let status=response.status();let value=response.json::<Value>().await.unwrap();(status,value)}
        };
        let (status,catalog)=send(reqwest::Method::GET,"/v1/algorithms",None,None).await;
        assert_eq!(status,StatusCode::OK);
        let native=catalog["algorithms"].as_array().unwrap().iter().find(|a|a["id"]==RESISTANCE_SHORT_ALGORITHM_ID).unwrap();
        assert_eq!(native["fields"].as_array().unwrap().len(),16);assert_eq!(native["enabled"],false);
        observations.push(json!({"case":"native_catalog","status":status.as_u16(),"fields":16}));
        let (status,algorithm)=send(reqwest::Method::PUT,"/v1/algorithms/resistance_short",Some(json!({"enabled":false,"params":{"requireDivergence":false,"imbalance":{"timeframes":["2h","15m"]}}})),None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(algorithm["enabled"],false);
        assert_eq!(algorithm["params"]["imbalance"]["timeframes"],json!(["15m","2h"]));
        observations.push(json!({"case":"native_fixed_typed_update","status":status.as_u16()}));
        let (status,empty)=send(reqwest::Method::GET,"/v1/optimization-drafts/resistance_short",None,None).await;
        assert_eq!(status,StatusCode::OK);assert!(empty["value"].is_null());
        let draft=json!({"shared":{"scope":{"forecast":{"method":"trend"}}},"requireDivergence":false,"timeframes":["15m","2h"],"minScore":"3"});
        let (status,saved)=send(reqwest::Method::PUT,"/v1/optimization-drafts/resistance_short",Some(json!({"value":draft})),None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(saved["value"],draft);
        let (status,saved)=send(reqwest::Method::GET,"/v1/optimization-drafts/resistance_short",None,None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(saved["value"],draft);
        observations.push(json!({"case":"native_draft_roundtrip","status":status.as_u16()}));
        let manual=request();
        let (status,created)=send(reqwest::Method::POST,"/v1/optimization-studies",Some(manual.clone()),Some("native-http-manual-1")).await;
        assert_eq!(status,StatusCode::ACCEPTED,"{created}");assert_eq!(created["status"],"queued");
        let id=created["id"].as_i64().unwrap();
        let saved:(Value,Option<chrono::DateTime<chrono::Utc>>,Option<i32>)=sqlx::query_as("select spec,execution_started_at,manual_format_version from optimization_studies where id=$1").bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(saved.0["algorithmId"],RESISTANCE_SHORT_ALGORITHM_ID);assert!(saved.1.is_none());assert_eq!(saved.2,Some(1));
        assert_eq!(saved.0["algorithmSearch"]["requireDivergence"],json!([false,true]));
        assert_eq!(saved.0["algorithmSearch"]["imbalance.timeframes"],manual["algorithmSearch"]["imbalance.timeframes"]);
        available.store(false,Ordering::SeqCst);
        let (status,repeated)=send(reqwest::Method::POST,"/v1/optimization-studies",Some(manual.clone()),Some("native-http-manual-1")).await;
        assert_eq!(status,StatusCode::ACCEPTED);assert_eq!(repeated["id"],id);
        let mut changed=manual.clone();changed["seed"]=json!(43);
        let (status,_)=send(reqwest::Method::POST,"/v1/optimization-studies",Some(changed),Some("native-http-manual-1")).await;
        assert_eq!(status,StatusCode::CONFLICT);
        observations.push(json!({"case":"native_manual_typed_queue_and_idempotency","status":202,"same_id":true,"executed":false}));
        let mut study=manual;
        for field in ["fromUnix","toUnix","minSetupsPerDay","setupMaturity"] {study.as_object_mut().unwrap().remove(field);}
        let config=json!({"lookbackDays":1.0,"minSetupsPerDay":[0.0],"minMeanExpectancy":0.15,"adaptiveEnabled":false,"study":study});
        let (status,configured)=send(reqwest::Method::PUT,"/v1/continuous-studies/resistance_short",Some(config),None).await;
        assert_eq!(status,StatusCode::OK,"{configured}");
        let (status,read)=send(reqwest::Method::GET,"/v1/continuous-studies/resistance_short",None,None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(read["config"],configured["config"]);
        assert_eq!(read["config"]["adaptiveEnabled"],false);assert_eq!(read["desiredRunning"],false);
        let (status,_)=send(reqwest::Method::GET,"/v1/continuous-studies?algorithmId=resistance_short",None,None).await;assert_eq!(status,StatusCode::OK);
        let (status,_)=send(reqwest::Method::POST,"/v1/continuous-studies/resistance_short/start",None,None).await;assert_eq!(status,StatusCode::SERVICE_UNAVAILABLE);
        let (status,_)=send(reqwest::Method::POST,"/v1/continuous-studies/resistance_short/pause",None,None).await;assert_eq!(status,StatusCode::CONFLICT);
        let (status,_)=send(reqwest::Method::POST,"/v1/continuous-studies/resistance_short/recovery/retry",None,None).await;assert_eq!(status,StatusCode::CONFLICT);
        let (status,_)=send(reqwest::Method::POST,"/v1/continuous-studies/resistance_short/stop",None,None).await;assert_eq!(status,StatusCode::ACCEPTED);
        observations.push(json!({"case":"native_continuous_configure_read_and_controls","status":200,"research_started":false}));
        let (status,_)=send(reqwest::Method::GET,"/v1/adaptive-profiles?algorithmId=resistance_short",None,None).await;assert_eq!(status,StatusCode::OK);
        let (status,permission)=send(reqwest::Method::GET,"/v1/adaptive-live/resistance_short/permission",None,None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(permission["enabled"],false);
        let (status,permission)=send(reqwest::Method::PUT,"/v1/adaptive-live/resistance_short/permission",Some(json!({"enabled":false})),None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(permission["enabled"],false);
        let (status,permission)=send(reqwest::Method::PUT,"/v1/adaptive-live/resistance_short/permission",Some(json!({"enabled":true})),None).await;
        assert_eq!(status,StatusCode::CONFLICT);assert_eq!(permission["error"],"native_activation_authority_cut_closed");
        for (id, enabled, expected) in [
            (SPIKE_ALGORITHM_ID, true, [true, false]),
            (SPIKE_DROP_ALGORITHM_ID, true, [true, true]),
            (SPIKE_ALGORITHM_ID, false, [false, true]),
            (SPIKE_DROP_ALGORITHM_ID, false, [false, false]),
        ] {
            let path=format!("/v1/adaptive-live/{id}/permission");
            let (status,saved)=send(reqwest::Method::PUT,&path,Some(json!({"enabled":enabled})),None).await;
            assert_eq!(status,StatusCode::OK,"{saved}");
            assert_eq!(saved,json!({"algorithmId":id,"enabled":enabled}));
            for (algorithm,allowed) in [SPIKE_ALGORITHM_ID,SPIKE_DROP_ALGORITHM_ID].into_iter().zip(expected) {
                let path=format!("/v1/adaptive-live/{algorithm}/permission");
                let (status,permission)=send(reqwest::Method::GET,&path,None,None).await;
                assert_eq!(status,StatusCode::OK);
                assert_eq!(permission,json!({"algorithmId":algorithm,"enabled":allowed}));
            }
        }
        let (status,denied)=send(reqwest::Method::PUT,"/v1/adaptive-live/unknown/permission",Some(json!({"enabled":true})),None).await;
        assert_eq!(status,StatusCode::BAD_REQUEST);assert_eq!(denied["error"],"invalid_algorithm_id");
        let (status,denied)=send(reqwest::Method::PUT,"/v1/algorithms/resistance_short",Some(json!({"enabled":true})),None).await;
        assert_eq!(status,StatusCode::BAD_REQUEST);assert_eq!(denied["error"],"native_live_unavailable");
        let actual="/v1/optimization-studies/actual/continuous?algorithmId=resistance_short";
        let (status,settings)=send(reqwest::Method::GET,actual,None,None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(settings["enabled"],false);assert_eq!(settings["revision"],1);
        let (status,settings)=send(reqwest::Method::PUT,actual,Some(json!({"enabled":false,"fromDate":"2026-12-01","timeZone":"UTC","revision":1})),None).await;
        assert_eq!(status,StatusCode::OK,"{settings}");assert_eq!(settings["enabled"],false);assert_eq!(settings["fromDate"],"2026-12-01");assert_eq!(settings["revision"],2);
        assert_eq!(sqlx::query_scalar::<_,bool>("select enabled from study_actual_continuous where owner_id='admin' and algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap(),false);
        let (status,unsupported)=send(reqwest::Method::PUT,actual,Some(json!({"enabled":true,"fromDate":"2026-12-01","timeZone":"UTC","revision":2})),None).await;
        assert_eq!(status,StatusCode::CONFLICT);assert_eq!(unsupported["error"],"study_actual_native_refresh_unsupported");
        let (status,unchanged)=send(reqwest::Method::GET,actual,None,None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(unchanged["enabled"],false);assert_eq!(unchanged["revision"],2);
        assert!(setups_db::study_actual::continuous::next(&pool).await.unwrap().is_none(),"disabled native actual cannot enter automatic scheduler");
        let (status,unknown)=send(reqwest::Method::GET,"/v1/optimization-studies/actual/continuous?algorithmId=unknown",None,None).await;assert_eq!(status,StatusCode::BAD_REQUEST);assert_eq!(unknown["error"],"invalid_algorithm_id");
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_actualizations").fetch_one(&pool).await.unwrap(),0);
        let direct=sqlx::query("update study_actual_continuous set enabled=true where owner_id='admin' and algorithm_id='resistance_short'").execute(&pool).await;
        assert!(direct.is_err(),"database must reject native actual enablement outside HTTP");
        assert!(matches!(setups_db::study_actual::continuous::configure(&pool,"admin",RESISTANCE_SHORT_ALGORITHM_ID,2,true,"2026-12-01","UTC").await.unwrap(),setups_db::study_actual::continuous::Configure::Unsupported));
        observations.push(json!({"case":"native_actual_read_disabled_save_and_refresh_closed","status":200,"actual_jobs":0,"automatic_scheduler":"empty","database_enablement":"rejected"}));
        let permission=setups_db::continuous::profiles::permission(&pool,"admin",RESISTANCE_SHORT_ALGORITHM_ID).await.unwrap();assert!(!permission);
        assert!(crate::controls::optimization_descriptors(RESISTANCE_SHORT_ALGORITHM_ID).is_none());
        assert!(setups_optimizer::default_parameter_descriptors(RESISTANCE_SHORT_ALGORITHM_ID).is_err());
        let native_profiles:i64=sqlx::query_scalar("select count(*) from adaptive_profiles where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();assert_eq!(native_profiles,0);
        observations.push(json!({"case":"native_adaptive_read_disabled_permission","status":200,"live_enabled":false,"native_profiles":0}));
        assert!(matches!(setups_db::continuous::profiles::set_permission(&pool,"admin",RESISTANCE_SHORT_ALGORITHM_ID,true).await.unwrap(),setups_db::continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        assert!(!setups_db::continuous::profiles::permission(&pool,"admin",RESISTANCE_SHORT_ALGORITHM_ID).await.unwrap());
        println!("NATIVE_HTTP_ADMISSION_EVIDENCE {}",json!({"transport":"genuine_loopback_HTTP","database_fixture":"fresh_migrated_unix_PG; runtime advisory ownership only, no executor","observations":observations,"AUTHORITY_CUT_READY":false}));
    }).catch_unwind().await;
    let _=shutdown.send(());server.await.unwrap();owner.close().await.unwrap();pool.close().await;
    if let Err(panic)=result {std::panic::resume_unwind(panic);}
}
