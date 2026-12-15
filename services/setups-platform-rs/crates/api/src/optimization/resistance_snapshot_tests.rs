use super::*;
use axum::{
    Json, Router,
    extract::{Query, State},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Good,
    UnknownCapture,
    MissingOrigin,
    Invalid,
    UnknownFinal,
    EpochChanged,
    RevisionRegressed,
    OriginChanged,
    Empty,
    DifferentWick,
    Oversize,
    CancelSecondPage,
    FailSecondPage,
    BadCursor,
    Hang,
    ManyPages,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CandleQuery {
    instrument_id: i64,
    from_unix: i64,
    to_unix: i64,
    after_unix: Option<i64>,
    limit: usize,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbeBody {
    read_guards: Vec<TailReadGuardQuery>,
}
struct MockState {
    mode: Mode,
    guards: Mutex<Vec<TailReadGuardQuery>>,
    pages: Mutex<Vec<CandleQuery>>,
    cancel: CancellationToken,
    close: CancellationToken,
    started: tokio::sync::Notify,
}
struct Mock {
    url: String,
    state: Arc<MockState>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.state.close.cancel();
        self.task.abort();
    }
}
fn scope() -> Vec<StudyInstrument> {
    vec![StudyInstrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "BTCUSDT".into(),
    }]
}
fn bounds() -> ResistanceSnapshotBounds {
    ResistanceSnapshotBounds {
        through_unix: 300,
        candles_from_unix: 180,
        candles_to_unix: 360,
        observation_cutoff: 360,
    }
}
fn row(at: i64, mode: Mode) -> Value {
    json!({"instrumentId":42,"openTimeUnix":at,
    "open":"9007199254740993.00000001","high":if mode==Mode::DifferentWick {"9007199254740993.00000003"} else {"9007199254740993.00000002"},
    "low":"9007199254740993.00000000","close":"9007199254740993.00000001","volume":"1.0","quoteTurnover":"2.00"})
}
async fn catalog(State(state): State<Arc<MockState>>) -> Json<Value> {
    Json(
        json!({"instruments":[{"id":42,"exchange":"bybit","category":"linear","symbol":"BTCUSDT","status":"delisted"}],
        "extra":if state.mode==Mode::Oversize {"x".repeat(2_000_000)}else{String::new()}}),
    )
}
async fn guard(State(state): State<Arc<MockState>>, Json(body): Json<ProbeBody>) -> Json<Value> {
    assert_eq!(body.read_guards.len(), 1);
    let query = body.read_guards.into_iter().next().unwrap();
    let final_read = query.previous.is_some();
    {
        let mut requests = state.guards.lock().unwrap();
        assert!(requests.len() < 32);
        requests.push(query);
    }
    let origin = if state.mode == Mode::MissingOrigin {
        None
    } else if state.mode == Mode::Empty {
        Some(600)
    } else if state.mode == Mode::OriginChanged && final_read {
        Some(0)
    } else {
        Some(60)
    };
    let status = if final_read && state.mode == Mode::Invalid {
        "invalid"
    } else if (final_read && state.mode == Mode::UnknownFinal)
        || (!final_read && state.mode == Mode::UnknownCapture)
    {
        "unknown"
    } else {
        "valid"
    };
    let epoch = if final_read && state.mode == Mode::EpochChanged {
        "another-epoch"
    } else {
        "fixture-epoch"
    };
    let revision = if final_read && state.mode == Mode::RevisionRegressed {
        "1"
    } else if final_read {
        "9007199254740994"
    } else {
        "9007199254740993"
    };
    Json(
        json!({"checkedAt":"2026-12-04T00:00:00Z","instruments":[{"instrumentId":42,"status":"known",
        "earliestStoredOpenTimeUnix":origin,"readGuard":{"status":status,"token":{"epoch":epoch,"revision":revision}},
        "candles":[],"missingRanges":[]}]}),
    )
}
async fn candles(
    State(state): State<Arc<MockState>>,
    Query(query): Query<CandleQuery>,
) -> Result<Json<Value>, axum::http::StatusCode> {
    let times: Vec<_> = if state.mode == Mode::ManyPages {
        (query
            .after_unix
            .map(|at| at + 60)
            .unwrap_or(query.from_unix)..query.to_unix)
            .step_by(60)
            .take(3)
            .collect()
    } else {
        [60, 180, 240, 300]
            .into_iter()
            .filter(|at| {
                *at >= query.from_unix
                    && *at < query.to_unix
                    && query.after_unix.is_none_or(|old| *at > old)
            })
            .collect()
    };
    let take = 2.min(query.limit);
    let more = times.len() > take;
    let rows: Vec<_> = times
        .iter()
        .take(take)
        .map(|at| row(*at, state.mode))
        .collect();
    let next = if state.mode == Mode::BadCursor {
        Some(120)
    } else if more {
        Some(*times.get(take - 1).unwrap())
    } else {
        None
    };
    let page_count = {
        let mut requests = state.pages.lock().unwrap();
        assert!(requests.len() < 256);
        requests.push(query);
        requests.len()
    };
    if state.mode == Mode::CancelSecondPage && page_count == 2 {
        state.cancel.cancel();
    }
    if state.mode == Mode::FailSecondPage && page_count == 2 {
        return Err(axum::http::StatusCode::BAD_GATEWAY);
    }
    if state.mode == Mode::Hang {
        state.started.notify_one();
        state.close.cancelled().await;
    }
    Ok(Json(json!({"candles":rows,"nextCursorUnix":next})))
}
async fn mock(mode: Mode) -> Mock {
    let state = Arc::new(MockState {
        mode,
        guards: Mutex::new(Vec::new()),
        pages: Mutex::new(Vec::new()),
        cancel: CancellationToken::new(),
        close: CancellationToken::new(),
        started: tokio::sync::Notify::new(),
    });
    let app = Router::new()
        .route("/v1/instruments", get(catalog))
        .route("/v1/candles/tail-batch", post(guard))
        .route("/v1/candles", get(candles))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Mock { url, state, task }
}
async fn acquire(mock: &Mock) -> Result<ResistanceStudyInput, JobError> {
    acquire_resistance(
        &scope(),
        bounds(),
        &mock.url,
        "fixture-key",
        1_000_000,
        &mock.state.cancel,
    )
    .await
}

#[tokio::test]
async fn exact_http_two_pages_to_triangle_stream() {
    use setups_indicators::{TriangleParams, TriangleStream};
    let server = mock(Mode::Good).await;
    let snapshot = exact::acquire(
        42,
        420,
        &server.url,
        "fixture-key",
        100_000,
        &server.state.cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        (
            snapshot.instrument_id,
            snapshot.canonical_start,
            snapshot.cutoff
        ),
        (42, 60, 420)
    );
    assert_eq!(snapshot.token.revision, "9007199254740994");
    assert!(snapshot.retained_bytes() < 100_000);
    let pages = server.state.pages.lock().unwrap();
    assert_eq!(pages.len(), 2);
    assert_eq!(
        (pages[0].after_unix, pages[1].after_unix),
        (None, Some(180))
    );
    assert!(pages.iter().all(|p| p.from_unix == 60 && p.to_unix == 420));
    let guards = server.state.guards.lock().unwrap();
    assert_eq!(guards.len(), 2);
    assert!(guards.iter().all(|g| g.from_unix == 0 && g.to_unix == 420));
    assert_eq!(
        guards[1].previous.as_ref().unwrap().revision,
        "9007199254740993"
    );
    let mut stream = TriangleStream::new(
        TriangleParams {
            timeframes: vec!["1m".into()],
            ..Default::default()
        },
        snapshot.canonical_start,
    )
    .unwrap();
    let mut states = Vec::new();
    for (at, row) in snapshot.minutes() {
        if let Some(bar) = row {
            assert_eq!(bar.open.to_string(), "9007199254740993.00000001");
            assert_eq!(bar.high.units() - bar.open.units(), 1);
            assert_eq!(bar.volume.to_string(), "1.00000000"); // turnover is 2.00
        }
        stream.step(at, row.map(Into::into)).unwrap();
        states.push((at, stream.observed(), stream.has_gap()));
    }
    assert_eq!(
        states,
        [
            (60, 1, false),
            (120, 0, true),
            (180, 1, false),
            (240, 2, false),
            (300, 3, false),
            (360, 0, true)
        ]
    );
    assert_eq!(stream.next_open_at(), 420);
    assert_eq!(snapshot.minutes().filter(|(_, r)| r.is_some()).count(), 4);
}

#[tokio::test]
async fn exact_http_errors_never_return_partial_input() {
    for (mode, budget, code, pages, guards) in [
        (
            Mode::FailSecondPage,
            100_000,
            "market_data_unavailable",
            2,
            1,
        ),
        (Mode::BadCursor, 100_000, "invalid_market_data", 1, 1),
        (Mode::CancelSecondPage, 100_000, "cancelled", 2, 1),
        (
            Mode::EpochChanged,
            100_000,
            "source_changed_or_unproven",
            2,
            2,
        ),
        (
            Mode::OriginChanged,
            100_000,
            "source_changed_or_unproven",
            2,
            2,
        ),
        (
            Mode::UnknownFinal,
            100_000,
            "source_changed_or_unproven",
            2,
            2,
        ),
        (
            Mode::MissingOrigin,
            100_000,
            "canonical_origin_unavailable",
            0,
            1,
        ),
        (Mode::Good, 4096, "resource_limit", 0, 0),
    ] {
        let server = mock(mode).await;
        let error = exact::acquire(
            42,
            420,
            &server.url,
            "fixture-key",
            budget,
            &server.state.cancel,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.code, code);
        assert_eq!(server.state.pages.lock().unwrap().len(), pages);
        assert_eq!(server.state.guards.lock().unwrap().len(), guards);
    }
    let server = mock(Mode::ManyPages).await;
    let error = exact::acquire(
        42,
        60 * 400,
        &server.url,
        "fixture-key",
        16_384,
        &server.state.cancel,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(error.code, "resource_limit");
    assert!(server.state.pages.lock().unwrap().len() > 1);
    assert_eq!(server.state.guards.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn resistance_snapshot_origin_exact_lexemes_gap_scope_and_guard_proof() {
    let mock = mock(Mode::Good).await;
    let input = acquire(&mock).await.unwrap();
    input.validate().unwrap();
    let item = &input.instruments[0];
    assert_eq!(item.source.instrument, scope()[0]);
    assert_eq!(item.source.instrument_id, 42);
    assert_eq!(item.source.source, "saved-canonical-1m-v1");
    assert_eq!(item.source.canonical_start_unix, 60);
    assert_eq!(item.source.through_unix, 300);
    assert_eq!(item.source.read_revision, "9007199254740994");
    assert_eq!(
        item.bars
            .iter()
            .map(|b| b.open_time_unix)
            .collect::<Vec<_>>(),
        [60, 180, 240]
    );
    assert_eq!(item.bars[0].high, "9007199254740993.00000002");
    assert_eq!(item.bars[0].close, "9007199254740993.00000001");
    assert_eq!(
        item.candles
            .iter()
            .map(|c| c.open_time_unix)
            .collect::<Vec<_>>(),
        [180, 240, 300]
    );
    assert_eq!(input.snapshot_hash.len(), 64);
    let guards = mock.state.guards.lock().unwrap();
    assert_eq!(guards.len(), 2);
    assert!(guards[0].previous.is_none());
    assert_eq!(
        guards[1].previous.as_ref().unwrap().revision,
        "9007199254740993"
    );
    assert!(
        guards
            .iter()
            .all(|q| q.from_unix == 0 && q.to_unix == 360 && q.instrument_id == 42)
    );
    let pages = mock.state.pages.lock().unwrap();
    assert_eq!(pages.len(), 2);
    assert!(
        pages
            .iter()
            .all(|q| q.instrument_id == 42 && q.from_unix == 60 && q.to_unix == 360)
    );
    assert_eq!(pages[1].after_unix, Some(180));
    let mut frozen = Vec::new();
    let digest = setups_optimizer::write_resistance_frozen_input(
        &input,
        &mut frozen,
        &setups_optimizer::FrozenInputCodecLimits {
            max_encoded_bytes: 1_000_000,
            max_decoded_bytes: 1_000_000,
            max_record_bytes: 4096,
            max_records: 1000,
        },
    )
    .unwrap();
    assert_eq!(digest.encoded_bytes, frozen.len() as u64);
}

#[tokio::test]
async fn resistance_snapshot_capture_unknown_is_not_proof_but_final_validation_is() {
    let source = mock(Mode::UnknownCapture).await;
    assert!(acquire(&source).await.is_ok());
    assert_eq!(source.state.guards.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn resistance_snapshot_changed_unknown_regressed_or_moved_origin_never_returns_input() {
    for mode in [
        Mode::Invalid,
        Mode::UnknownFinal,
        Mode::EpochChanged,
        Mode::RevisionRegressed,
        Mode::OriginChanged,
    ] {
        let source = mock(mode).await;
        let error = acquire(&source).await.unwrap_err();
        assert_eq!(error.code, "source_changed_or_unproven");
        assert_eq!(source.state.guards.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn resistance_snapshot_missing_origin_is_explicit_and_never_uses_zero_or_legacy_rows() {
    let source = mock(Mode::MissingOrigin).await;
    let error = acquire(&source).await.unwrap_err();
    assert_eq!(error.code, "canonical_origin_unavailable");
    assert!(source.state.pages.lock().unwrap().is_empty());
}

#[tokio::test]
async fn resistance_snapshot_known_origin_empty_instrument_and_empty_scope_remain_explicit() {
    let source = mock(Mode::Empty).await;
    let input = acquire(&source).await.unwrap();
    assert_eq!(input.instruments.len(), 1);
    assert_eq!(input.instruments[0].source.canonical_start_unix, 600);
    assert!(input.instruments[0].bars.is_empty());
    assert!(input.instruments[0].candles.is_empty());
    assert!(source.state.pages.lock().unwrap().is_empty());
    assert_eq!(source.state.guards.lock().unwrap().len(), 2);
    let empty = acquire_resistance(
        &[],
        bounds(),
        &source.url,
        "fixture-key",
        1_000_000,
        &source.state.cancel,
    )
    .await
    .unwrap();
    assert!(empty.instruments.is_empty());
    assert_ne!(input.snapshot_hash, empty.snapshot_hash);
}

#[tokio::test]
async fn resistance_snapshot_digest_binds_exact_wicks_and_requested_scope() {
    let a = mock(Mode::Good).await;
    let b = mock(Mode::DifferentWick).await;
    let first = acquire(&a).await.unwrap();
    let again = acquire(&a).await.unwrap();
    let changed = acquire(&b).await.unwrap();
    assert_eq!(first.snapshot_hash, again.snapshot_hash);
    assert_ne!(first.snapshot_hash, changed.snapshot_hash);
    let changed_bounds = ResistanceSnapshotBounds {
        through_unix: 240,
        ..bounds()
    };
    let changed_scope = acquire_resistance(
        &scope(),
        changed_bounds,
        &a.url,
        "fixture-key",
        1_000_000,
        &a.state.cancel,
    )
    .await
    .unwrap();
    assert_ne!(first.snapshot_hash, changed_scope.snapshot_hash);
}

#[tokio::test]
async fn resistance_snapshot_resource_cap_applies_before_and_during_http_acquisition() {
    let source = mock(Mode::Good).await;
    assert_eq!(
        acquire_resistance(
            &scope(),
            bounds(),
            &source.url,
            "fixture-key",
            1,
            &source.state.cancel
        )
        .await
        .unwrap_err()
        .code,
        "resource_limit"
    );
    assert!(source.state.guards.lock().unwrap().is_empty());
    assert!(source.state.pages.lock().unwrap().is_empty());
    let oversized = mock(Mode::Oversize).await;
    assert_eq!(
        acquire(&oversized).await.unwrap_err().code,
        "resource_limit"
    );
    assert!(oversized.state.guards.lock().unwrap().is_empty());

    let growing = mock(Mode::ManyPages).await;
    let large_scope = ResistanceSnapshotBounds {
        through_unix: 60_000,
        candles_from_unix: 0,
        candles_to_unix: 0,
        observation_cutoff: 60_000,
    };
    let error = acquire_resistance(
        &scope(),
        large_scope,
        &growing.url,
        "fixture-key",
        16_000,
        &growing.state.cancel,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "resource_limit");
    assert!(growing.state.pages.lock().unwrap().len() > 2);
    assert_eq!(growing.state.guards.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn resistance_snapshot_cancel_releases_partial_input_and_interrupts_pending_io() {
    let source = mock(Mode::CancelSecondPage).await;
    assert_eq!(acquire(&source).await.unwrap_err().code, "cancelled");
    assert_eq!(source.state.pages.lock().unwrap().len(), 2);
    assert_eq!(source.state.guards.lock().unwrap().len(), 1);
    let pending = mock(Mode::Hang).await;
    let url = pending.url.clone();
    let cancel = pending.state.cancel.clone();
    let task = tokio::spawn(async move {
        acquire_resistance(&scope(), bounds(), &url, "fixture-key", 1_000_000, &cancel).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        pending.state.started.notified(),
    )
    .await
    .unwrap();
    pending.state.cancel.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap_err().code, "cancelled");
}

#[tokio::test]
async fn resistance_snapshot_legacy_acquisition_still_uses_original_bounds_and_hash() {
    let source = mock(Mode::Good).await;
    let spec:setups_optimizer::StudyRequest=serde_json::from_value(json!({
        "algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","algorithmParams":setups_domain::SpikeParams::default(),"algorithmSearch":{},
        "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},"analyticsSearch":{},"instruments":scope(),
        "fromUnix":180,"toUnix":300,"direction":"short","horizonMinutes":1,"seed":42})).unwrap();
    let old_bounds = setups_optimizer::InputBounds {
        from_unix: 180,
        to_unix: 360,
        detector_from_unix: 180,
        detector_to_unix: 300,
        candles_from_unix: 180,
        candles_to_unix: 360,
        max_warmup_minutes: 0,
        max_time_shift_minutes: 0,
    };
    let input = super::super::acquire_bounds(
        &spec,
        &source.url,
        "fixture-key",
        SnapshotBudget {
            limit: 1_000_000,
            setting: "fixture",
        },
        old_bounds,
    )
    .await
    .unwrap();
    assert_eq!(
        input.instruments[0]
            .detector_bars
            .iter()
            .map(|b| b.open_time_unix)
            .collect::<Vec<_>>(),
        [180, 240]
    );
    assert!(source.state.guards.lock().unwrap().is_empty());
    assert!(
        source
            .state
            .pages
            .lock()
            .unwrap()
            .iter()
            .all(|q| q.from_unix == 180)
    );
    assert_eq!(
        input.snapshot_hash,
        "edb98a8c0b3abb9876072b1e1076c25b15336afe5e3ee0b71c9547391a95e900"
    );
    let mut expected = Sha256::new();
    expected.update(serde_json::to_vec(&old_bounds).unwrap());
    expected.update(serde_json::to_vec(&scope()[0]).unwrap());
    for at in [180, 240, 300] {
        let candle: super::super::SnapshotCandle =
            serde_json::from_value(row(at, Mode::Good)).unwrap();
        expected.update(serde_json::to_vec(&candle).unwrap());
    }
    assert_eq!(input.snapshot_hash, format!("{:x}", expected.finalize()));
}
