use super::*;

#[tokio::test]
async fn browser_same_history_oracle() {
    let start = 1_796_022_000;
    let highs = [
        "11", "18", "12", "11", "15", "12", "11", "13", "12", "16", "12", "11", "12", "11", "19",
        "13", "12", "14", "12", "11",
    ];
    let closes = [
        "10", "12", "11", "10", "13", "11", "10", "12", "11", "14", "11", "10", "11", "10", "15",
        "12", "11", "13", "11", "10",
    ];
    let raw: Vec<_> = highs
        .iter()
        .zip(closes)
        .enumerate()
        .map(|(i, (high, close))| candle(start + i as i64 * 60, high, close))
        .collect();
    let f = fixture(raw.clone(), vec![], start).await;
    let from = start + 3 * 60;
    let to = start + 20 * 60;
    let (status, mut response) =
        request(&f, body("1m", from, to, to, vec![pivot(), rsi("r")])).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let rays = response["instances"][0]["objects"].as_array().unwrap();
    let old = rays
        .iter()
        .find(|ray| ray["anchorAt"] == start + 60)
        .unwrap();
    assert_eq!(old["activeAtFrom"], true);
    assert_eq!(old["endedAt"], start + 14 * 60);
    assert!(rays.iter().any(|ray| ray["endedAt"].is_null()));
    assert_eq!(
        response["instances"][1]["values"][0]["value"],
        "40.00000000"
    );
    let bars: Vec<_> = raw.iter().map(|row| {
        let at = row["openTimeUnix"].as_i64().unwrap();
        json!({"openAt":at,"closeAt":at+60,"open":row["open"],"high":row["high"],"low":row["low"],"close":row["close"],"volume":row["volume"],"turnover":row["quoteTurnover"],"complete":true})
    }).collect();
    // Wall-clock execution metadata is not part of the deterministic calculation.
    response["computedAt"] = json!(to);
    let oracle = json!({"bars":bars,"response":response});
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../../apps/web/test/chart-rust-oracle.json");
    if std::env::var_os("UPDATE_CHART_RUST_ORACLE").is_some() {
        std::fs::write(&path, serde_json::to_string_pretty(&oracle).unwrap() + "\n").unwrap();
    } else {
        let expected: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(oracle, expected, "Rust oracle fixture drift");
    }
}

#[tokio::test]
async fn catalog_auth_post_origin_and_shared_admission() {
    let f = fixture(vec![candle(0, "10", "10")], vec![], 0).await;
    for method in ["GET", "POST"] {
        let uri = if method == "GET" {
            "/v1/chart/indicators"
        } else {
            "/v1/chart/indicator-requests"
        };
        assert_eq!(
            http(&f.app, method, uri, json!({}), None, None, false)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    }
    let (status, catalog) = http(
        &f.app,
        "GET",
        "/v1/chart/indicators",
        Value::Null,
        Some("test-key"),
        None,
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(catalog["definitions"][0]["id"], "pivot-high-ray");
    assert_eq!(catalog["definitions"][0]["parameters"][0]["default"], 720);
    assert_eq!(catalog["definitions"][0]["input"]["timeframe"], "1m");
    assert_eq!(
        catalog["definitions"][1]["input"]["chartTimeframes"]
            .as_array()
            .unwrap()
            .len(),
        12
    );
    assert_eq!(
        catalog["definitions"][1]["outputs"][1]["availability"],
        "unavailable"
    );
    let (cookie, _) = f.state.auth.issue_session(crate::now_ms());
    let cookie = crate::auth::cookie_string(&cookie, 3600, false);
    assert_eq!(
        http(
            &f.app,
            "POST",
            "/v1/chart/indicator-requests",
            body("1m", 0, 60, 60, vec![rsi("r")]),
            None,
            Some(&cookie),
            false
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http(
            &f.app,
            "POST",
            "/v1/chart/indicator-requests",
            body("1m", 0, 60, 60, vec![rsi("r")]),
            None,
            Some(&cookie),
            true
        )
        .await
        .0,
        StatusCode::OK
    );
    let _held = f.state.requests.acquire_many(4).await.unwrap();
    assert_eq!(
        request(&f, body("1m", 0, 60, 60, vec![rsi("r")])).await.0,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        http(
            &f.app,
            "GET",
            "/v1/chart/indicators",
            Value::Null,
            Some("test-key"),
            None,
            false
        )
        .await
        .0,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn raw_pagination_freezes_full_causal_range_and_canonical_start_ignores_viewport() {
    let raw = ["10", "12", "11", "14"]
        .iter()
        .enumerate()
        .map(|(i, p)| candle(i as i64 * 60, p, p))
        .collect();
    let f = fixture(raw, vec![], 0).await;
    let (status, wide) = request(
        &f,
        body("1m", 0, 240, 240, vec![rsi("r"), rsi("duplicate")]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{wide}");
    let values = wide["instances"][0]["values"].as_array().unwrap();
    assert_eq!(values[2]["value"], "66.66666667");
    assert_eq!(values[3]["value"], "88.88888889");
    assert_eq!(values[3]["availableAt"], 240);
    assert_eq!(
        wide["instances"][0]["values"],
        wide["instances"][1]["values"]
    );
    assert_eq!(wide["manifests"].as_array().unwrap().len(), 1);
    let calls = f.source.requests.lock().unwrap().clone();
    assert_eq!(
        calls
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec!["guard", "raw", "raw", "guard"]
    );
    assert_eq!(calls[0].1["readGuards"][0]["fromUnix"], 0);
    assert_eq!(calls[0].1["readGuards"][0]["toUnix"], 240);
    assert_eq!(calls[2].1["afterUnix"], "60");
    assert_eq!(calls[3].1["readGuards"][0]["previous"]["revision"], "1");
    let (_, narrow) = request(&f, body("1m", 120, 240, 240, vec![rsi("r")])).await;
    assert_eq!(narrow["manifests"][0]["id"], wide["manifests"][0]["id"]);
    assert_eq!(narrow["manifests"][0]["canonicalStart"], 0);
    assert_eq!(narrow["instances"][0]["values"], json!(&values[2..]));
    f.source.changed.store(true, Ordering::SeqCst);
    let (status, error) = request(&f, body("1m", 0, 240, 240, vec![rsi("r")])).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error, json!({"error":"chart_source_changed"}));
}

#[tokio::test]
async fn gaps_are_explicit_rsi_resets_and_pivot_does_not_cross_them() {
    let raw = [
        (0, "10"),
        (60, "12"),
        (120, "11"),
        (240, "14"),
        (300, "13"),
        (360, "15"),
    ]
    .iter()
    .map(|(at, p)| candle(*at, p, p))
    .collect();
    let f = fixture(raw, vec![], 0).await;
    let (status, result) = request(&f, body("1m", 120, 420, 420, vec![rsi("r"), pivot()])).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    let values = &result["instances"][0]["values"];
    assert_eq!(values[1]["openAt"], 180);
    assert_eq!(
        values[1]["quality"],
        json!({"status":"unavailable","reason":"missing_bucket"})
    );
    assert_eq!(values[2]["quality"]["status"], "warmup");
    assert_eq!(values[2]["value"], Value::Null);
    assert_eq!(values[4]["value"], "66.66666667");
    assert_eq!(result["instances"][1]["quality"]["status"], "unavailable");
    assert!(
        result["instances"][1]["objects"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn pivot_uses_one_minute_source_and_retains_active_left_edge_without_future_end() {
    let highs = ["1", "5", "1", "2", "1", "1", "1", "1", "1", "6"];
    let f = fixture(
        highs
            .iter()
            .enumerate()
            .map(|(i, p)| candle(i as i64 * 60, p, "1"))
            .collect(),
        vec![],
        0,
    )
    .await;
    let (status, result) = request(&f, body("5m", 300, 600, 540, vec![pivot()])).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["manifests"][0]["timeframe"], "1m");
    let ray = result["instances"][0]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["anchorAt"] == 60)
        .unwrap();
    assert_eq!(ray["availableAt"], 180);
    assert_eq!(ray["activeAtFrom"], true);
    assert!(ray["endedAt"].is_null());
    assert!(
        !f.source
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(name, _)| name == "aggregate")
    );
    let (_, ended) = request(&f, body("1m", 300, 600, 600, vec![pivot()])).await;
    let ray = ended["instances"][0]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["anchorAt"] == 60)
        .unwrap();
    assert_eq!(ray["endedAt"], 540);
    assert_eq!(ray["endAvailableAt"], 600);
    assert_eq!(ray["activeAtFrom"], true);
}

#[tokio::test]
async fn minute_rsi_and_divergence_keep_warmup_outside_single_visible_bar() {
    let boundary = MAX_INPUTS as i64 * 60;
    let rows = vec![
        candle(0, "9", "9"),
        candle(boundary - 120, "10", "10"),
        candle(boundary - 60, "12", "12"),
        candle(boundary, "11", "11"),
    ];
    let f = fixture(rows, vec![], 0).await;
    let query = body("1m", boundary, boundary + 60, boundary + 60, vec![rsi("r"), divergence()]);
    let (status, result) = request(&f, query).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["manifests"][0]["canonicalStart"], 0);
    let values = result["instances"][0]["values"].as_array().unwrap();
    assert_eq!(values.len(), 1);
    assert_eq!(values[0]["openAt"], boundary);
    assert_eq!(values[0]["value"], "66.66666667");
    assert_eq!(result["instances"][1]["zones"], json!([]));
}

#[tokio::test]
async fn long_aggregate_prefix_preserves_rsi_across_chunk_boundary() {
    let boundary = MAX_INPUTS as i64 * 120;
    let rows = [(boundary - 240, "10", 10), (boundary - 120, "12", 1), (boundary, "11", 9)]
        .into_iter().map(|(at, price, revision)| {
            let mut row = aggregate(at, at + 120, "2m", price);
            row["revision"] = json!(revision);
            row
        }).collect();
    let f = fixture(vec![candle(0, "1", "1")], rows, 0).await;
    let query = body("2m", boundary, boundary + 120, boundary + 120, vec![rsi("r"), divergence()]);
    let (status, result) = request(&f, query.clone()).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["manifests"][0]["canonicalStart"], boundary - 240);
    assert_eq!(result["manifests"][0]["token"]["revision"], "10");
    {
        let calls = f.source.requests.lock().unwrap();
        let pages: Vec<_> = calls.iter().filter(|(kind, _)| kind == "aggregate").collect();
        assert_eq!(pages.len(), 10);
        for ((_, read), (_, check)) in pages[..5].iter().zip(&pages[5..]) {
            assert!(read.get("snapshotRevision").is_none());
            assert_eq!(check["fromUnix"], read["fromUnix"]);
            assert_eq!(check["toUnix"], read["toUnix"]);
            assert_eq!(check["cutoffUnix"], read["cutoffUnix"]);
            assert_eq!(check["limit"], "1");
            assert!(check["snapshotRevision"].is_string());
        }
    }
    assert_eq!(result["instances"][0]["values"][0]["value"], "66.66666667");
    assert_eq!(result["instances"][1]["zones"], json!([]));
    f.source.aggregate_changed.store(true, Ordering::SeqCst);
    assert_eq!(request(&f, query).await.0, StatusCode::CONFLICT);
}

#[tokio::test]
async fn aggregate_pages_pin_range_snapshot_cutoff_and_skip_only_leading_missing_buckets() {
    let rows = [(300, "10"), (600, "12"), (900, "11"), (1500, "14")]
        .iter()
        .map(|(at, p)| aggregate(*at, *at + 300, "5m", p))
        .collect();
    let f = fixture(vec![candle(0, "1", "1")], rows, 0).await;
    let (status, result) = request(&f, body("5m", 600, 1800, 1800, vec![rsi("r")])).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["manifests"][0]["canonicalStart"], 300);
    assert_eq!(result["instances"][0]["values"][1]["value"], "66.66666667");
    assert_eq!(
        result["instances"][0]["values"][2]["quality"]["status"],
        "unavailable"
    );
    let calls = f.source.requests.lock().unwrap();
    let pages: Vec<_> = calls.iter().filter(|(n, _)| n == "aggregate").collect();
    assert_eq!(pages.len(), 3); // two pages plus final common-snapshot validation
    assert_eq!(pages[1].1["fromUnix"], "0");
    assert_eq!(pages[1].1["afterUnix"], "600");
    assert_eq!(pages[1].1["snapshotRevision"], "1");
    assert_eq!(pages[1].1["cutoffUnix"], "1800");
}

#[tokio::test]
async fn aggregate_snapshot_changes_heads_incomplete_rows_fail_closed() {
    let rows = (0..3)
        .map(|i| aggregate(i * 300, (i + 1) * 300, "5m", "10"))
        .collect();
    let f = fixture(vec![candle(0, "1", "1")], rows, 0).await;
    f.source.aggregate_changed.store(true, Ordering::SeqCst);
    assert_eq!(
        request(&f, body("5m", 0, 900, 900, vec![rsi("r")])).await.0,
        StatusCode::CONFLICT
    );
    f.source.aggregate_changed.store(false, Ordering::SeqCst);
    f.source.heads.store(true, Ordering::SeqCst);
    assert_eq!(
        request(&f, body("5m", 0, 900, 900, vec![rsi("r")])).await.0,
        StatusCode::BAD_GATEWAY
    );
    f.source.heads.store(false, Ordering::SeqCst);
    f.source.incomplete.store(true, Ordering::SeqCst);
    assert_eq!(
        request(&f, body("5m", 0, 900, 900, vec![rsi("r")])).await.0,
        StatusCode::BAD_GATEWAY
    );
}

#[tokio::test]
async fn weekly_and_calendar_month_inputs_preserve_actual_boundaries() {
    for (tf, opens, end) in [
        ("1w", vec![1704067200, 1704672000, 1705276800], 1705881600),
        ("1M", vec![1704067200, 1706745600, 1709251200], 1711929600),
    ] {
        let mut boundaries = opens.clone();
        boundaries.push(end);
        let rows = boundaries
            .windows(2)
            .map(|pair| aggregate(pair[0], pair[1], tf, "10"))
            .collect();
        let f = fixture(vec![candle(opens[0], "10", "10")], rows, opens[0]).await;
        let (status, result) = request(&f, body(tf, opens[0], end, end, vec![rsi("r")])).await;
        assert_eq!(status, StatusCode::OK, "{tf}: {result}");
        assert_eq!(result["instances"][0]["values"][2]["value"], "50.00000000");
        assert_eq!(result["instances"][0]["values"][1]["closeAt"], opens[2]);
        assert_eq!(result["instances"][0]["values"][2]["closeAt"], end);
    }
}
