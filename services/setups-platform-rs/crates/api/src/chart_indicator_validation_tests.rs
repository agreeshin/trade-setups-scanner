use super::*;

#[tokio::test]
async fn invalid_params_versions_unknown_fields_and_ids_are_rejected_before_source_io() {
    let f = fixture(vec![candle(0, "1", "1")], vec![], 0).await;
    let valid = body("1m", 0, 60, 60, vec![rsi("r")]);
    let mut invalids = vec![
        json!({}),
        body("1m", 0, 60, 60, vec![]),
        body("1m", 0, 60, 60, vec![rsi("r"), rsi("r")]),
        body(
            "1m",
            0,
            60,
            60,
            (0..9).map(|i| rsi(&format!("r{i}"))).collect(),
        ),
    ];
    for (path, value) in [
        ("/unknown", json!(true)),
        ("/scope/ownerId", json!("other")),
        ("/instances/0/params/unknown", json!(1)),
        ("/instances/0/params/length", json!(0)),
        ("/instances/0/params/length", json!(10081)),
        ("/instances/0/params/length", json!(null)),
        ("/instances/0/version", json!(2)),
        ("/instances/0/definitionId", json!("prototype")),
        ("/instances/0/instanceId", json!("")),
        ("/scope/timeframe", json!("3m")),
    ] {
        let mut request = valid.clone();
        let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
        let (last, parents) = parts.split_last().unwrap();
        let mut cursor = &mut request;
        for part in parents {
            cursor = if cursor.is_array() {
                &mut cursor[part.parse::<usize>().unwrap()]
            } else {
                &mut cursor[*part]
            };
        }
        cursor[*last] = value;
        invalids.push(request);
    }
    for bad in invalids {
        let (status, result) = request(&f, bad.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {result}");
    }
    assert!(f.source.requests.lock().unwrap().is_empty());
    let default = json!({"definitionId":"pivot-high-ray","version":1,"instanceId":"p"});
    let (_, result) = request(&f, body("1m", 0, 60, 60, vec![default])).await;
    assert_eq!(
        result["instances"][0]["instance"]["params"],
        json!({"leftMinutes":720,"rightMinutes":720})
    );
}

#[tokio::test]
async fn divergence_defaults_are_valid_and_bounds_are_rejected_before_source_io() {
    let f = fixture(vec![candle(0, "10", "10")], vec![], 0).await;
    let (_, result) = request(
        &f,
        body(
            "1m",
            0,
            60,
            60,
            vec![json!({"definitionId":"rsi-divergence","version":1,"instanceId":"d"})],
        ),
    )
    .await;
    assert_eq!(
        result["instances"][0]["instance"]["params"],
        json!({
            "length": 14,
            "leftBars": 3,
            "rightBars": 2,
            "maxLag": 1,
            "maxDistance": 60,
            "minMultiplicity": 2
        })
    );
    f.source.requests.lock().unwrap().clear();
    let mut invalid = json!({"definitionId":"rsi-divergence","version":1,"instanceId":"d","params":{
        "length":14,"leftBars":3,"rightBars":2,"maxLag":1,"maxDistance":60,"minMultiplicity":2
    }});
    for (field, value) in [
        ("length", json!(0)),
        ("leftBars", json!(257)),
        ("rightBars", json!(0)),
        ("maxLag", json!(9)),
        ("maxDistance", json!(0)),
        ("minMultiplicity", json!(33)),
        ("unknown", json!(1)),
    ] {
        let mut instance = invalid.clone();
        instance["params"][field] = value;
        assert_eq!(
            request(&f, body("1m", 0, 60, 60, vec![instance.clone()])).await.0,
            StatusCode::BAD_REQUEST,
            "{instance}"
        );
    }
    invalid["version"] = json!(3);
    assert_eq!(
        request(&f, body("1m", 0, 60, 60, vec![invalid])).await.0,
        StatusCode::BAD_REQUEST
    );
    assert!(f.source.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn source_order_cursor_precision_and_canonical_budget_are_fail_closed() {
    let f = fixture(
        vec![
            candle(0, "10", "10"),
            candle(60, "12", "12"),
            candle(120, "11", "11"),
        ],
        vec![],
        0,
    )
    .await;
    f.source.bad_cursor.store(true, Ordering::SeqCst);
    assert_eq!(
        request(&f, body("1m", 0, 180, 180, vec![rsi("r")])).await.0,
        StatusCode::BAD_GATEWAY
    );
    f.source.bad_cursor.store(false, Ordering::SeqCst);
    f.source.hostile.store(true, Ordering::SeqCst);
    assert_eq!(
        request(&f, body("1m", 0, 180, 180, vec![rsi("r")])).await.0,
        StatusCode::BAD_GATEWAY
    );
    f.source.hostile.store(false, Ordering::SeqCst);
    let end = 2_000_001 * 60;
    let (status, result) = request(&f, body("1m", end - 60, end, end, vec![rsi("r")])).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(result["error"], "indicator_resource_limit");
    let precise = fixture(vec![candle(0, "10.000000001", "10.000000001")], vec![], 0).await;
    assert_eq!(
        request(&precise, body("1m", 0, 60, 60, vec![rsi("r")]))
            .await
            .1["error"],
        "indicator_input_precision_unsupported"
    );
    assert_eq!(f.state.requests.available_permits(), 4);
}

#[test]
fn page_and_input_budgets_do_not_silently_evict_or_truncate() {
    let mut budget = source::Budget::default();
    for _ in 0..MAX_PAGES {
        budget.page().unwrap();
    }
    assert!(budget.page().is_err());
    let mut budget = source::Budget::default();
    budget.reserve(MAX_INPUTS).unwrap();
    assert!(budget.reserve(1).is_err());
    assert!(source::intervals("1m", 0, (MAX_INPUTS as i64 + 1) * 60).is_err());
}

#[tokio::test]
async fn long_raw_history_keeps_old_ray_and_reuses_verified_prefix() {
    let count = 267_000i64;
    let end = count * 60;
    let f = fixture((0..count).map(|i| candle(i * 60, if i == 1 { "9" } else { "1" }, "1")).collect(), vec![], 0).await;
    let mut p = pivot();
    p["version"] = json!(2);
    p["params"]["confirmationMinutes"] = json!(60);
    let (status, first) = request(&f, body("1m", end - 600, end, end, vec![p.clone()])).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["instances"][0]["objects"][0]["anchorAt"], 60);
    assert_eq!(first["instances"][0]["objects"][0]["availableAt"], 3600);
    let first_calls = f.source.requests.lock().unwrap().iter().filter(|(kind, _)| kind == "raw").count();
    f.source.requests.lock().unwrap().clear();
    let (status, second) = request(&f, body("5m", end - 960, end - 60, end, vec![p])).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["instances"][0]["objects"][0]["id"], first["instances"][0]["objects"][0]["id"]);
    let second_calls = f.source.requests.lock().unwrap().iter().filter(|(kind, _)| kind == "raw").count();
    assert!(second_calls < first_calls, "{second_calls} >= {first_calls}");
}
