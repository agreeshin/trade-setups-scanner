use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortDetector};
use setups_domain::ResistanceShortParams;
use setups_indicators::{Fixed, Identity, ResistanceLimits, ResistanceReadiness, Timeframe};
use setups_replay::{
    ArrayOhlcSource, CancelToken, OhlcBarDto, OhlcPage, OhlcSource, OhlcSourceQuery,
    OhlcSourceResult, ResistanceReplayCheckpoint, ResistanceReplayError, ResistanceReplayLimits,
    ResistanceReplayOptions, ResistanceReplayStop, resistance_replay_page, resistance_replay_page_resident,
};
use std::{sync::Mutex, time::Duration};

fn identity() -> ResistanceDetectorIdentity {
    ResistanceDetectorIdentity {
        source: Identity {
            venue: "venue".into(),
            instrument: "TEST".into(),
            source: "canonical".into(),
            snapshot: "frozen-1".into(),
            timeframe: Timeframe::MINUTE,
            canonical_start: 0,
        },
        consumer: "replay-1".into(),
    }
}

#[tokio::test]
async fn owned_live_continuation_checks_native_bindings() {
    let source=ArrayOhlcSource::new(bars(2));
    for mismatch in 0..5 {
        let id=identity();let p=params();let boot=bootstrap();
        let detector=ResistanceShortDetector::new(id.clone(),p.clone(),boot,ResistanceLimits::default()).unwrap();
        let mut wanted=id.clone();let mut wanted_params=p;let mut wanted_boot=boot;let mut wanted_limits=ResistanceLimits::default();let mut cursor=0;
        match mismatch {0=>wanted.consumer="other".into(),1=>wanted_params.cooldown_minutes+=1,2=>wanted_boot=ResistanceBootstrap::CausalWarmup{emission_floor:2700},3=>wanted_limits.max_retained_bytes=1,_=>cursor=60}
        let result=setups_replay::resistance_replay_page_owned(ResistanceReplayOptions{source:&source,identity:&wanted,params:wanted_params,bootstrap:wanted_boot,from_unix:0,to_unix:61,observation_cutoff:60,detector_limits:wanted_limits,checkpoint:None,cancel:None},ResistanceReplayLimits::default(),detector,setups_replay::ResistanceReplayCursor{next_open_unix:cursor}).await;
        assert!(matches!(result,Err(ResistanceReplayError::IncompatibleCheckpoint)));
    }
}
fn params() -> ResistanceShortParams {
    serde_json::from_value(serde_json::json!({"approachDistancePct":3,"minScore":2,"cooldownMinutes":5,
        "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap()
}
fn bootstrap() -> ResistanceBootstrap {
    ResistanceBootstrap::IndependentReplay {
        emission_floor: 2700,
    }
}
fn f(v: i64) -> Fixed {
    Fixed::from_units(i128::from(v) * Fixed::SCALE).unwrap()
}
fn bars(count: usize) -> Vec<OhlcBarDto> {
    (0..count)
        .map(|i| {
            let (h, l, c) = match i {
                0 => (80, 70, 75),
                1 => (100, 1, 80),
                _ => (99, 50, if i % 2 == 0 { 99 } else { 98 }),
            };
            OhlcBarDto {
                open_time_unix: i as i64 * 60,
                close_time_unix: (i as i64 + 1) * 60,
                high: f(h),
                low: f(l),
                close: f(c),
            }
        })
        .collect()
}

#[tokio::test]
async fn manual_production_2938_long_history_survives_checkpoint_envelope_limit() {
    let count = 43_200i64;
    let data: Vec<_> = (0..count).map(|i| {
        // Deterministic market-like HLC with distinct fractional prices, not gap fillers.
        let close = 100 * Fixed::SCALE + i128::from(i % 173) * Fixed::SCALE / 100
            + i128::from(i) * 123_457;
        OhlcBarDto { open_time_unix: i * 60, close_time_unix: (i + 1) * 60,
            high: Fixed::from_units(close + Fixed::SCALE).unwrap(),
            low: Fixed::from_units(close - Fixed::SCALE).unwrap(),
            close: Fixed::from_units(close).unwrap() }
    }).collect();
    let spike = setups_replay::ArrayCandleSource::new(data.iter().map(|b| setups_replay::CandleBarDto {
        open_time_unix: b.open_time_unix, close: b.close.to_string(), volume: "10".into(), quote_turnover: "1000".into(),
    }).collect());
    let source = ArrayOhlcSource::new(data);
    let id = identity();
    let mut checkpoint = None;
    let began = std::time::Instant::now();
    let mut processed = 0;
    let mut durations = Vec::new();
    let mut peak_retained = 0;
    loop {
        let tick = std::time::Instant::now();
        let page = resistance_replay_page_resident(ResistanceReplayOptions {
            source: &source, identity: &id, params: serde_json::from_value(serde_json::json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap(),
            bootstrap: ResistanceBootstrap::IndependentReplay { emission_floor: 780_000 },
            from_unix: 780_000, to_unix: (count + 1) * 60, observation_cutoff: count * 60,
            detector_limits: ResistanceLimits::default(), checkpoint: None, cancel: None,
        }, ResistanceReplayLimits::default(), checkpoint.take()).await;
        let page = page.unwrap_or_else(|e| panic!("production-2938 manual replay failed: {e}"));
        peak_retained = peak_retained.max(page.checkpoint.retained_capacity_bytes());
        assert!(page.checkpoint.retained_capacity_bytes() < ResistanceLimits::default().max_retained_bytes);
        durations.push(tick.elapsed());
        processed += page.processed_minutes;
        if processed == 13_000 { eprintln!("manual_long prefix_bars=13000 total_us={}", began.elapsed().as_micros()); }
        let done = page.stop == ResistanceReplayStop::Complete;
        checkpoint = Some(page.checkpoint);
        if done { break; }
    }
    durations.sort();
    eprintln!("manual_long bars={count} total_us={} page_p95_us={} peak_retained_bytes={peak_retained}", began.elapsed().as_micros(), durations[(durations.len() * 95 / 100).min(durations.len()-1)].as_micros());
    assert_eq!(i64::from(processed), count);
    assert!(matches!(checkpoint.unwrap().encode_checkpoint(), Err(ResistanceReplayError::Detector(setups_detector::ResistanceDetectorError::CheckpointTooLarge))));

    let began = std::time::Instant::now();
    let result = setups_replay::replay_run(setups_replay::ReplayRunOptions {
        source: &spike, from_unix: 780_000, to_unix: (count + 1) * 60, params: None,
        warmup_unix: Some(0), last_setup_unix: None, cancel: None,
    }).await.unwrap();
    eprintln!("spike_control bars={count} total_us={} processed={} warmup={}", began.elapsed().as_micros(), result.processed_minutes, result.warmup_minutes);
}

#[tokio::test]
#[ignore = "local saved BTC comparison"]
async fn saved_btc_2938_short_spike_comparison() {
    let rows: Vec<(i64, String, String, String, String)> = serde_json::from_slice(
        &std::fs::read(std::env::var_os("RESISTANCE_REAL_BARS").unwrap()).unwrap(),
    ).unwrap();
    assert_eq!(rows.len(), 130_000);
    assert!(rows.windows(2).all(|pair| pair[1].0 - pair[0].0 == 60));
    let start = rows[0].0;
    let cutoff = rows.last().unwrap().0 + 60;
    let spike_from = cutoff - (16 * 1440 + 12 * 60 + 35) * 60;
    let short_from = spike_from + 60;
    let input = ArrayOhlcSource::new(rows.iter().map(|(at, h, l, c, _)| OhlcBarDto {
        open_time_unix: *at, close_time_unix: at + 60,
        high: h.parse().unwrap(), low: l.parse().unwrap(), close: c.parse().unwrap(),
    }).collect());
    let spike = setups_replay::ArrayCandleSource::new(rows.into_iter().map(|(at, _, _, close, quote_turnover)| setups_replay::CandleBarDto {
        open_time_unix: at, close, quote_turnover, volume: String::new(),
    }).collect());
    let mut id = identity();
    id.source.canonical_start = start;
    id.source.venue = "bybit".into();
    id.source.instrument = "BTCUSDT".into();
    let params: ResistanceShortParams = serde_json::from_value(serde_json::json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap();
    let mut short_samples = Vec::new();
    let mut spike_samples = Vec::new();
    let mut short_oracle = None;
    let mut spike_oracle = None;
    for run_short in [true, false, false, true, true, false, false, true] {
        let tick = std::time::Instant::now();
        if run_short {
            let mut processed = 0;
            let mut evaluated = 0;
            let mut unavailable = 0;
            let mut resident = None;
            let mut outputs = Vec::new();
            loop {
                let page = resistance_replay_page_resident(ResistanceReplayOptions {
                    source: &input, identity: &id, params: params.clone(),
                    bootstrap: ResistanceBootstrap::IndependentReplay { emission_floor: short_from },
                    from_unix: short_from, to_unix: cutoff + 1, observation_cutoff: cutoff,
                    detector_limits: ResistanceLimits::default(), checkpoint: None, cancel: None,
                }, ResistanceReplayLimits::default(), resident.take()).await.unwrap();
                assert!(page.gaps.is_empty());
                assert!(page.processed_minutes > 0);
                processed += page.processed_minutes;
                assert!(processed <= 130_000);
                evaluated += page.evaluated_export_minutes;
                unavailable += page.unavailable_export_minutes;
                outputs.extend(page.setups);
                resident = Some(page.checkpoint);
                if page.stop == ResistanceReplayStop::Complete {
                    assert_eq!(page.source_cursor.next_open_unix, cutoff);
                    break;
                }
            }
            short_samples.push(tick.elapsed().as_micros());
            assert_eq!(processed, 130_000);
            assert_eq!(i64::from(evaluated + unavailable), (cutoff - spike_from) / 60);
            if let Some(expected) = &short_oracle {
                assert_eq!(&outputs, expected);
            } else {
                eprintln!("SHORT setups={} evaluated={evaluated} unavailable={unavailable} retained={}", outputs.len(), resident.unwrap().retained_capacity_bytes());
                short_oracle = Some(outputs);
            }
        } else {
            let result = setups_replay::replay_run(setups_replay::ReplayRunOptions {
                source: &spike, from_unix: spike_from, to_unix: cutoff,
                params: None, warmup_unix: Some(start), last_setup_unix: None, cancel: None,
            }).await.unwrap();
            spike_samples.push(tick.elapsed().as_micros());
            assert_eq!(result.processed_minutes + result.warmup_minutes, 130_000);
            assert_eq!(result.last_processed_unix, Some(cutoff - 60));
            assert!(!result.cancelled);
            if let Some(expected) = &spike_oracle {
                assert_eq!(&result.setups, expected);
            } else {
                eprintln!("SPIKE setups={} processed={} warmup={}", result.setups.len(), result.processed_minutes, result.warmup_minutes);
                spike_oracle = Some(result.setups);
            }
        }
    }
    short_samples.sort_unstable();
    spike_samples.sort_unstable();
    eprintln!("REPLAY_2938_BTC bars=130000 export={} short_us={short_samples:?} spike_us={spike_samples:?}", (cutoff-spike_from)/60);

    // The old manual worker encoded v1 before it could save each page's progress.
    let limits = ResistanceReplayLimits::default();
    let prefix_options = || ResistanceReplayOptions {
            source: &input, identity: &id, params: params.clone(),
            bootstrap: ResistanceBootstrap::IndependentReplay { emission_floor: short_from },
            from_unix: short_from, to_unix: cutoff + 1, observation_cutoff: cutoff,
            detector_limits: ResistanceLimits::default(), checkpoint: None, cancel: None,
    };
    let mut pairs_us = Vec::new();
    for (trial, durable_first) in [true, false, false, true].into_iter().enumerate() {
        let mut saved = None;
        let mut resident = None;
        let mut durable_time = Duration::ZERO;
        let mut resident_time = Duration::ZERO;
        for processed in (0..10_000).step_by(1_000) {
            let mut opts = prefix_options();
            opts.checkpoint = saved.as_ref();
            let resident_opts = prefix_options();
            let resident_state = resident.take();
            let durable_page = async {
                let tick = std::time::Instant::now();
                let result = resistance_replay_page(opts, limits).await;
                (result, tick.elapsed())
            };
            let resident_page = async {
                let tick = std::time::Instant::now();
                let result = resistance_replay_page_resident(resident_opts, limits, resident_state).await;
                (result, tick.elapsed())
            };
            let ((old, old_time), (new, new_time)) = if durable_first {
                (durable_page.await, resident_page.await)
            } else {
                let new = resident_page.await;
                (durable_page.await, new)
            };
            durable_time += old_time;
            resident_time += new_time;
            let old = old.unwrap_or_else(|error| panic!("v1 failed after {processed} minutes: {error}"));
            let new = new.unwrap();
            assert_eq!(old.processed_minutes, 1_000);
            assert_eq!(new.processed_minutes, old.processed_minutes);
            assert_eq!(old.stop, ResistanceReplayStop::PageLimit);
            assert_eq!(new.stop, old.stop);
            assert_eq!(new.source_cursor, old.source_cursor);
            assert_eq!(new.readiness, old.readiness);
            assert_eq!(new.gaps, old.gaps);
            assert_eq!(new.setups, old.setups);
            assert_eq!(new.evaluated_export_minutes, old.evaluated_export_minutes);
            assert_eq!(new.unavailable_export_minutes, old.unavailable_export_minutes);
            saved = Some(old.checkpoint);
            resident = Some(new.checkpoint);
        }
        let last = saved.as_ref().unwrap();
        assert_eq!(last.cursor.next_open_unix, start + 10_000 * 60);
        assert!(&resident.unwrap().encode_checkpoint().unwrap() == last, "10k prefix checkpoint mismatch");
        pairs_us.push((durable_time.as_micros(), resident_time.as_micros()));
        if trial == 3 {
            let mut opts = prefix_options();
            opts.checkpoint = Some(last);
            let rejected = resistance_replay_page(opts, limits).await;
            assert!(matches!(rejected, Err(ResistanceReplayError::Detector(setups_detector::ResistanceDetectorError::CheckpointTooLarge))));
            eprintln!("REPLAY_2938_BTC_MANUAL_V1 processed=10000 next_open={} checkpoint_bytes={} rejected_through=11000 error=CheckpointTooLarge resident_processed=130000", last.cursor.next_open_unix, last.detector.len());
        }
    }
    eprintln!("REPLAY_2938_BTC_MANUAL_PREFIX bars=10000 v1_resident_pairs_us={pairs_us:?} checkpoint_equal=true");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "local saved BTC concurrent resident memory profile"]
async fn saved_btc_2938_parallel_resident_memory() {
    use std::sync::Arc;

    let lanes: usize = std::env::var("REPLAY_MEMORY_LANES").unwrap().parse().unwrap();
    assert!([1, 2, 4, 8].contains(&lanes));
    let rows: Vec<(i64, String, String, String, String)> = serde_json::from_slice(
        &std::fs::read(std::env::var_os("RESISTANCE_REAL_BARS").unwrap()).unwrap(),
    ).unwrap();
    assert_eq!(rows.len(), 130_000);
    assert!(rows.windows(2).all(|pair| pair[1].0 - pair[0].0 == 60));
    let start = rows[0].0;
    let cutoff = rows.last().unwrap().0 + 60;
    let from = cutoff - (23_795 - 1) * 60;
    let source = Arc::new(ArrayOhlcSource::new(rows.into_iter().map(|(at, h, l, c, _)| OhlcBarDto {
        open_time_unix: at, close_time_unix: at + 60,
        high: h.parse().unwrap(), low: l.parse().unwrap(), close: c.parse().unwrap(),
    }).collect()));
    let mut id = identity();
    id.source.canonical_start = start;
    id.source.venue = "bybit".into();
    id.source.instrument = "BTCUSDT".into();
    let params: ResistanceShortParams = serde_json::from_value(serde_json::json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap();
    let mut states = (0..lanes).map(|_| None).collect::<Vec<_>>();
    let mut peak_sum = 0;
    let mut peak_lane = 0;
    let (mut evaluated, mut unavailable) = (0, 0);
    let tick = std::time::Instant::now();
    for step in 1..=130 {
        // Join at each page boundary with every independent detector still alive.
        let mut pending = tokio::task::JoinSet::new();
        for state in states.drain(..) {
            let source = Arc::clone(&source);
            let id = id.clone();
            let params = params.clone();
            pending.spawn(async move {
                resistance_replay_page_resident(ResistanceReplayOptions {
                    source: &*source, identity: &id, params,
                    bootstrap: ResistanceBootstrap::IndependentReplay { emission_floor: from },
                    from_unix: from, to_unix: cutoff + 1, observation_cutoff: cutoff,
                    detector_limits: ResistanceLimits::default(), checkpoint: None, cancel: None,
                }, ResistanceReplayLimits::default(), state).await.unwrap()
            });
        }
        let mut first = None;
        let mut page_sum = 0;
        while let Some(result) = pending.join_next().await {
            let page = result.unwrap();
            assert_eq!(page.processed_minutes, 1_000);
            assert_eq!(page.source_cursor.next_open_unix, start + step * 60_000);
            assert_eq!(page.stop, if step == 130 { ResistanceReplayStop::Complete } else { ResistanceReplayStop::PageLimit });
            assert!(page.gaps.is_empty());
            assert!(page.setups.is_empty());
            let retained = page.checkpoint.retained_capacity_bytes();
            assert!(retained <= ResistanceLimits::default().max_retained_bytes);
            page_sum += retained;
            peak_lane = peak_lane.max(retained);
            let signature = (page.readiness, page.evaluated_export_minutes, page.unavailable_export_minutes);
            if let Some(expected) = &first {
                assert_eq!(&signature, expected);
            } else {
                evaluated += signature.1;
                unavailable += signature.2;
                first = Some(signature);
            }
            states.push(Some(page.checkpoint));
        }
        assert_eq!(states.len(), lanes);
        peak_sum = peak_sum.max(page_sum);
    }
    assert_eq!((evaluated, unavailable), (23_795, 0));
    let final_sum: usize = states.iter().map(|s| s.as_ref().unwrap().retained_capacity_bytes()).sum();
    drop(states);
    eprintln!("REPLAY_2938_RESIDENT_MEMORY lanes={lanes} minutes_per_lane=130000 evaluated_per_lane={evaluated} peak_lane_bytes={peak_lane} peak_sum_bytes={peak_sum} final_sum_bytes={final_sum} elapsed_us={}", tick.elapsed().as_micros());
}

#[tokio::test]
async fn resident_pages_match_durable_outputs_gaps_readiness_and_checkpoint_bytes() {
    let source = ArrayOhlcSource::new(bars(60).into_iter().filter(|b| b.open_time_unix != 300).collect());
    let id = identity();
    let mut saved = None;
    let mut resident = None;
    loop {
        let limits = ResistanceReplayLimits { max_minutes: 7, source_page_bars: 3, ..Default::default() };
        let durable = resistance_replay_page(options(&source, &id, saved.as_ref()), limits).await.unwrap();
        let current = setups_replay::resistance_replay_page_admitted(options(&source, &id, None), limits, resident.take(),
            Some(|minutes| {
                assert!((1..=7).contains(&minutes));
                Box::pin(async { Box::new(()) as Box<dyn Send> })
            })).await
            .unwrap_or_else(|e| panic!("resident: {e}"));
        assert_eq!(current.stop, durable.stop);
        assert_eq!(current.setups, durable.setups);
        assert_eq!(current.readiness, durable.readiness);
        assert_eq!(current.gaps, durable.gaps);
        assert_eq!(current.source_cursor, durable.source_cursor);
        assert_eq!(current.setup_bytes, durable.setup_bytes);
        assert_eq!(current.processed_minutes, durable.processed_minutes);
        assert_eq!(current.evaluated_export_minutes, durable.evaluated_export_minutes);
        assert_eq!(current.unavailable_export_minutes, durable.unavailable_export_minutes);
        assert_eq!(current.checkpoint.encode_checkpoint().unwrap(), durable.checkpoint);
        let done = current.stop == ResistanceReplayStop::Complete;
        saved = Some(durable.checkpoint);
        resident = Some(current.checkpoint);
        if done { break; }
    }
}

#[tokio::test]
async fn cancelled_admission_does_not_consume_missing_minutes() {
    let source = ArrayOhlcSource::new(vec![]);
    let id = identity();
    let cancel = CancelToken::default();
    let mut request = options(&source, &id, None);
    request.cancel = Some(&cancel);
    let limits = ResistanceReplayLimits { max_minutes: 7, ..Default::default() };
    let page = setups_replay::resistance_replay_page_admitted(request, limits, None, Some(|minutes| {
        assert_eq!(minutes, 7);
        Box::pin(std::future::pending())
    }));
    tokio::pin!(page);
    tokio::select! {
        biased;
        _ = &mut page => panic!("page advanced without admission"),
        _ = std::future::ready(()) => cancel.cancel(),
    }
    let result = tokio::time::timeout(std::time::Duration::from_secs(1), page).await.unwrap()
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(result.stop, ResistanceReplayStop::Cancelled);
    assert_eq!(result.processed_minutes, 0);
    assert!(result.gaps.is_empty() && result.setups.is_empty());
}

#[tokio::test]
async fn resident_guards_cancel_limits_and_changed_run_identity() {
    let source = ArrayOhlcSource::new(bars(60));
    let id = identity();
    let limits = ResistanceReplayLimits { max_minutes: 7, source_page_bars: 3, ..Default::default() };
    let page = resistance_replay_page_resident(options(&source, &id, None), limits, None).await.unwrap_or_else(|e| panic!("{e}"));
    let mut changed = options(&source, &id, None);
    changed.to_unix += 60;
    changed.observation_cutoff += 60;
    assert!(matches!(resistance_replay_page_resident(changed, limits, Some(page.checkpoint)).await, Err(ResistanceReplayError::IncompatibleCheckpoint)));
    let mut tiny = options(&source, &id, None);
    tiny.detector_limits.max_retained_bytes = 1;
    assert!(matches!(resistance_replay_page_resident(tiny, limits, None).await, Err(ResistanceReplayError::Detector(_))));
    let cancel = CancelToken::default();
    cancel.cancel();
    let mut cancelled = options(&source, &id, None);
    cancelled.cancel = Some(&cancel);
    let page = resistance_replay_page_resident(cancelled, limits, None).await.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(page.stop, ResistanceReplayStop::Cancelled);
    assert_eq!(page.processed_minutes, 0);
    drop(page); // Same ownership release as the manual worker's cancelled return.
    let mut no_output = options(&source, &id, None);
    no_output.from_unix = 60;
    no_output.bootstrap = ResistanceBootstrap::IndependentReplay { emission_floor: 60 };
    let page = resistance_replay_page_resident(no_output, ResistanceReplayLimits { max_setups: 0, ..limits }, None).await.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(page.stop, ResistanceReplayStop::OutputLimit);
    assert_eq!(page.processed_minutes, 0);
}
fn options<'a, S>(
    source: &'a S,
    identity: &'a ResistanceDetectorIdentity,
    checkpoint: Option<&'a ResistanceReplayCheckpoint>,
) -> ResistanceReplayOptions<'a, S> {
    ResistanceReplayOptions {
        source,
        identity,
        params: params(),
        bootstrap: bootstrap(),
        from_unix: 2700,
        to_unix: 3660,
        observation_cutoff: 3600,
        detector_limits: ResistanceLimits::default(),
        checkpoint,
        cancel: None,
    }
}

#[tokio::test]
async fn standalone_paged_and_checkpointed_runs_match_exact_setups_state_and_readiness() {
    let data = bars(60);
    let source = ArrayOhlcSource::new(data.clone());
    let id = identity();
    let mut reference = ResistanceShortDetector::new(
        id.clone(),
        params(),
        bootstrap(),
        ResistanceLimits::default(),
    )
    .unwrap();
    let expected: Vec<_> = data
        .iter()
        .map(|b| {
            reference
                .push(
                    b.open_time_unix,
                    Some(setups_indicators::ResistanceHlc {
                        high: b.high,
                        low: b.low,
                        close: b.close,
                    }),
                    3600,
                )
                .unwrap()
        })
        .collect();
    let expected_setups: Vec<_> = expected
        .iter()
        .filter_map(|out| out.setup.clone())
        .collect();
    let mut checkpoint = None;
    let mut actual = Vec::new();
    let mut consumed = 0;
    loop {
        let page = resistance_replay_page(
            options(&source, &id, checkpoint.as_ref()),
            ResistanceReplayLimits {
                max_minutes: 7,
                source_page_bars: 3,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(page.processed_minutes <= 7);
        assert!(page.gaps.is_empty());
        assert_eq!(
            page.setup_bytes,
            page.setups
                .iter()
                .map(|s| serde_json::to_vec(s).unwrap().len())
                .sum::<usize>()
        );
        for interval in &page.readiness {
            for at in (interval.from_open_unix..interval.to_open_unix).step_by(60) {
                assert_eq!(
                    interval.score,
                    expected[at as usize / 60].features.readiness
                );
                assert_eq!(
                    interval.divergence_gate,
                    expected[at as usize / 60].features.divergence_gate
                );
            }
        }
        consumed += page.processed_minutes;
        actual.extend(page.setups);
        let done = page.stop == ResistanceReplayStop::Complete;
        checkpoint = Some(page.checkpoint);
        if done {
            break;
        }
    }
    assert_eq!(consumed, 60);
    assert_eq!(actual, expected_setups);
    assert_eq!(
        checkpoint.unwrap().detector,
        reference.encode_checkpoint().unwrap()
    );
}

#[tokio::test]
async fn arbitrary_splits_around_emission_and_floor_preserve_cooldown() {
    let source = ArrayOhlcSource::new(bars(60));
    let id = identity();
    let whole = resistance_replay_page(options(&source, &id, None), Default::default())
        .await
        .unwrap();
    for split in [44, 45, 46, 49, 50] {
        let first = resistance_replay_page(
            options(&source, &id, None),
            ResistanceReplayLimits {
                max_minutes: split,
                source_page_bars: 5000,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(first.source_cursor.next_open_unix, i64::from(split) * 60);
        let second = resistance_replay_page(
            options(&source, &id, Some(&first.checkpoint)),
            Default::default(),
        )
        .await
        .unwrap();
        let mut setups = first.setups;
        setups.extend(second.setups);
        assert_eq!(setups, whole.setups);
        assert_eq!(second.checkpoint, whole.checkpoint);
    }
}

#[tokio::test]
async fn close_floor_is_inclusive_export_end_exclusive_and_future_request_is_rejected() {
    let source = ArrayOhlcSource::new(bars(60));
    let id = identity();
    let mut request = options(&source, &id, None);
    request.to_unix = 3000;
    let page = resistance_replay_page(request, Default::default())
        .await
        .unwrap();
    assert_eq!(page.source_cursor.next_open_unix, 2940);
    assert_eq!(
        page.setups
            .iter()
            .map(|s| s.close_time_unix)
            .collect::<Vec<_>>(),
        [2700]
    );
    let mut request = options(&source, &id, None);
    request.observation_cutoff = 3599;
    assert!(matches!(
        resistance_replay_page(request, Default::default()).await,
        Err(ResistanceReplayError::InvalidOptions(_))
    ));
}

#[tokio::test]
async fn internal_and_authoritative_trailing_gaps_are_exact_and_sticky_across_resume() {
    let mut data = bars(10);
    data.retain(|b| ![180, 240, 480, 540].contains(&b.open_time_unix));
    let source = ArrayOhlcSource::new(data);
    let id = identity();
    let mut request = options(&source, &id, None);
    request.from_unix = 0;
    request.to_unix = 660;
    let page = resistance_replay_page(request, Default::default())
        .await
        .unwrap();
    assert_eq!(page.stop, ResistanceReplayStop::Complete);
    assert_eq!(page.processed_minutes, 10);
    assert_eq!(
        page.gaps
            .iter()
            .map(|g| (g.from_open_unix, g.to_open_unix))
            .collect::<Vec<_>>(),
        [(180, 300), (480, 600)]
    );
    assert_eq!(
        page.readiness.last().unwrap().score,
        ResistanceReadiness::HistoricalGap { from_at: 180 }
    );
    assert_eq!(page.evaluated_export_minutes, 0);
    assert_eq!(page.unavailable_export_minutes, 10);
    let mut restored = ResistanceShortDetector::from_checkpoint(
        &page.checkpoint.detector,
        &id,
        params(),
        bootstrap(),
        ResistanceLimits::default(),
    )
    .unwrap();
    let last = bars(11).pop().unwrap();
    assert_eq!(
        restored
            .push(
                600,
                Some(setups_indicators::ResistanceHlc {
                    high: last.high,
                    low: last.low,
                    close: last.close
                }),
                660
            )
            .unwrap()
            .features
            .readiness,
        ResistanceReadiness::HistoricalGap { from_at: 180 }
    );
}

#[tokio::test]
async fn nonterminal_source_page_never_proves_the_unread_trailing_range_missing() {
    let mut data = bars(10);
    data.retain(|b| b.open_time_unix == 0 || b.open_time_unix >= 300);
    let source = ArrayOhlcSource::new(data);
    let id = identity();
    let page = resistance_replay_page(
        options(&source, &id, None),
        ResistanceReplayLimits {
            source_page_bars: 2,
            max_minutes: 10,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(page.stop, ResistanceReplayStop::PageLimit);
    assert_eq!(page.source_cursor.next_open_unix, 360);
    assert_eq!(
        page.gaps
            .iter()
            .map(|g| (g.from_open_unix, g.to_open_unix))
            .collect::<Vec<_>>(),
        [(60, 300)]
    );
}

#[tokio::test]
async fn count_and_byte_limits_stop_before_unreturned_emission_and_resume_without_loss() {
    let source = ArrayOhlcSource::new(bars(60));
    let id = identity();
    let first = resistance_replay_page(
        options(&source, &id, None),
        ResistanceReplayLimits {
            max_setups: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(first.stop, ResistanceReplayStop::OutputLimit);
    assert_eq!(first.source_cursor.next_open_unix, 2640);
    let tiny = resistance_replay_page(
        options(&source, &id, Some(&first.checkpoint)),
        ResistanceReplayLimits {
            max_output_bytes: first.setup_size_bound - 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(tiny.stop, ResistanceReplayStop::OutputLimit);
    assert_eq!(tiny.processed_minutes, 0);
    assert_eq!(tiny.checkpoint, first.checkpoint);
    for byte_limited in [false, true] {
        let mut checkpoint = first.checkpoint.clone();
        let mut timestamps = Vec::new();
        loop {
            let page = resistance_replay_page(
                options(&source, &id, Some(&checkpoint)),
                ResistanceReplayLimits {
                    max_setups: if byte_limited { 1000 } else { 1 },
                    max_output_bytes: if byte_limited {
                        first.setup_size_bound
                    } else {
                        1024 * 1024
                    },
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            assert!(page.setups.len() <= 1);
            if byte_limited {
                assert!(page.setup_bytes <= first.setup_size_bound);
            }
            timestamps.extend(page.setups.iter().map(|s| s.close_time_unix));
            let done = page.stop == ResistanceReplayStop::Complete;
            assert!(page.processed_minutes > 0);
            checkpoint = page.checkpoint;
            if done {
                break;
            }
        }
        assert_eq!(timestamps, [2700, 3000, 3300, 3600]);
    }
}

struct CancelSource<'a> {
    token: &'a CancelToken,
    pending: bool,
}
impl OhlcSource for CancelSource<'_> {
    async fn read(&self, _: &OhlcSourceQuery) -> OhlcSourceResult {
        self.token.cancel();
        if self.pending {
            std::future::pending().await
        } else {
            Ok(OhlcPage {
                bars: Vec::new(),
                next_cursor_unix: None,
            })
        }
    }
}
#[tokio::test]
async fn cancellation_before_during_io_or_after_empty_response_never_creates_gap() {
    let id = identity();
    for (pre_cancel, pending) in [(true, false), (false, false), (false, true)] {
        let token = CancelToken::new();
        if pre_cancel {
            token.cancel();
        }
        let source = CancelSource {
            token: &token,
            pending,
        };
        let mut request = options(&source, &id, None);
        request.cancel = Some(&token);
        let page = resistance_replay_page(request, Default::default())
            .await
            .unwrap();
        assert_eq!(page.stop, ResistanceReplayStop::Cancelled);
        assert_eq!(page.processed_minutes, 0);
        assert!(page.gaps.is_empty());
        assert!(page.readiness.is_empty());
        assert_eq!(page.source_cursor.next_open_unix, 0);
        let resumed = resistance_replay_page(
            options(&ArrayOhlcSource::new(bars(60)), &id, Some(&page.checkpoint)),
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(resumed.setups.len(), 4);
        assert!(resumed.gaps.is_empty());
    }
}

struct BrokenSource {
    pending: bool,
}
impl OhlcSource for BrokenSource {
    async fn read(&self, _: &OhlcSourceQuery) -> OhlcSourceResult {
        if self.pending {
            std::future::pending().await
        } else {
            Err("unavailable".into())
        }
    }
}
#[tokio::test]
async fn io_error_and_timeout_return_no_advanced_checkpoint_and_old_checkpoint_retries() {
    let id = identity();
    let source = ArrayOhlcSource::new(bars(60));
    let first = resistance_replay_page(
        options(&source, &id, None),
        ResistanceReplayLimits {
            max_minutes: 44,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for pending in [false, true] {
        let broken = BrokenSource { pending };
        let outcome = resistance_replay_page(
            options(&broken, &id, Some(&first.checkpoint)),
            ResistanceReplayLimits {
                source_timeout: Duration::from_millis(5),
                ..Default::default()
            },
        )
        .await;
        assert!(matches!(
            outcome,
            Err(ResistanceReplayError::Source(_) | ResistanceReplayError::SourceTimeout)
        ));
    }
    let retry = resistance_replay_page(
        options(&source, &id, Some(&first.checkpoint)),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        retry
            .setups
            .iter()
            .map(|s| s.close_time_unix)
            .collect::<Vec<_>>(),
        [2700, 3000, 3300, 3600]
    );
}

struct TrackingSource {
    inner: ArrayOhlcSource,
    queries: Mutex<Vec<OhlcSourceQuery>>,
}
impl OhlcSource for TrackingSource {
    async fn read(&self, q: &OhlcSourceQuery) -> OhlcSourceResult {
        self.queries.lock().unwrap().push(*q);
        self.inner.read(q).await
    }
}
#[tokio::test]
async fn resume_is_bound_to_export_context_identity_bootstrap_and_actual_detector_cursor() {
    let id = identity();
    let source = TrackingSource {
        inner: ArrayOhlcSource::new(bars(60)),
        queries: Mutex::new(Vec::new()),
    };
    let first = resistance_replay_page(
        options(&source, &id, None),
        ResistanceReplayLimits {
            max_minutes: 44,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut changed = first.checkpoint.clone();
    changed.cursor.next_open_unix += 60;
    assert!(matches!(
        resistance_replay_page(options(&source, &id, Some(&changed)), Default::default()).await,
        Err(ResistanceReplayError::IncompatibleCheckpoint)
    ));
    let mut request = options(&source, &id, Some(&first.checkpoint));
    request.to_unix += 60;
    request.observation_cutoff += 60;
    assert!(matches!(
        resistance_replay_page(request, Default::default()).await,
        Err(ResistanceReplayError::IncompatibleCheckpoint)
    ));
    let mut other_id = id.clone();
    other_id.source.snapshot.push('2');
    assert!(matches!(
        resistance_replay_page(
            options(&source, &other_id, Some(&first.checkpoint)),
            Default::default()
        )
        .await,
        Err(ResistanceReplayError::Detector(_))
    ));
    let mut request = options(&source, &id, Some(&first.checkpoint));
    request.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2700,
    };
    assert!(
        resistance_replay_page(request, Default::default())
            .await
            .is_err()
    );
    assert_eq!(
        source.queries.lock().unwrap().len(),
        1,
        "incompatible state never reads a new source page"
    );
    resistance_replay_page(
        options(&source, &id, Some(&first.checkpoint)),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(source.queries.lock().unwrap()[1].from_unix, 2640);
}

struct BadSource(OhlcPage);
impl OhlcSource for BadSource {
    async fn read(&self, _: &OhlcSourceQuery) -> OhlcSourceResult {
        Ok(self.0.clone())
    }
}
#[tokio::test]
async fn malformed_closed_hlc_order_range_and_cursor_fail_without_success_checkpoint() {
    let id = identity();
    let mut bad_close = bars(1);
    bad_close[0].close_time_unix += 1;
    let mut bad_hlc = bars(1);
    bad_hlc[0].low = f(1000);
    let mut reversed = bars(2);
    reversed.reverse();
    for source in [
        BadSource(OhlcPage {
            bars: bad_close,
            next_cursor_unix: None,
        }),
        BadSource(OhlcPage {
            bars: bad_hlc,
            next_cursor_unix: None,
        }),
        BadSource(OhlcPage {
            bars: reversed,
            next_cursor_unix: None,
        }),
        BadSource(OhlcPage {
            bars: Vec::new(),
            next_cursor_unix: Some(0),
        }),
        BadSource(OhlcPage {
            bars: bars(1),
            next_cursor_unix: Some(60),
        }),
    ] {
        assert!(matches!(
            resistance_replay_page(options(&source, &id, None), Default::default()).await,
            Err(ResistanceReplayError::InvalidSource(_))
        ));
    }
}

#[tokio::test]
async fn cancellation_during_cpu_page_returns_only_a_resumable_admitted_prefix() {
    let id = identity();
    let source = ArrayOhlcSource::new(bars(5000));
    let token = std::sync::Arc::new(CancelToken::new());
    let trigger = token.clone();
    let task = tokio::spawn(async move {
        trigger.cancel();
    });
    let mut request = options(&source, &id, None);
    request.to_unix = 300060;
    request.observation_cutoff = 300000;
    request.cancel = Some(&token);
    let limits = ResistanceReplayLimits {
        source_page_bars: 5000,
        max_setups: 5000,
        max_output_bytes: 16 * 1024 * 1024,
        ..Default::default()
    };
    let partial = resistance_replay_page(request, limits).await.unwrap();
    task.await.unwrap();
    assert_eq!(partial.stop, ResistanceReplayStop::Cancelled);
    assert!(partial.processed_minutes > 0 && partial.processed_minutes < 5000);
    assert_eq!(
        partial.source_cursor.next_open_unix,
        i64::from(partial.processed_minutes) * 60
    );
    assert!(partial.gaps.is_empty());
    assert_eq!(
        partial.readiness.last().unwrap().to_open_unix,
        partial.source_cursor.next_open_unix
    );
    let mut request = options(&source, &id, Some(&partial.checkpoint));
    request.to_unix = 300060;
    request.observation_cutoff = 300000;
    let resumed = resistance_replay_page(request, limits).await.unwrap();
    assert_eq!(resumed.stop, ResistanceReplayStop::Complete);
    let mut request = options(&source, &id, None);
    request.to_unix = 300060;
    request.observation_cutoff = 300000;
    let whole = resistance_replay_page(request, limits).await.unwrap();
    assert_eq!(whole.stop, ResistanceReplayStop::Complete);
    let mut emitted = partial.setups;
    emitted.extend(resumed.setups);
    assert_eq!(emitted, whole.setups);
    assert_eq!(resumed.checkpoint, whole.checkpoint);
}

#[tokio::test]
async fn causal_bootstrap_events_before_floor_survive_every_page_boundary() {
    let id = identity();
    let source = ArrayOhlcSource::new(bars(60));
    for causal in [false, true] {
        let mut checkpoint = None;
        let mut timestamps = Vec::new();
        loop {
            let mut request = options(&source, &id, checkpoint.as_ref());
            request.from_unix = 2820;
            request.bootstrap = if causal {
                ResistanceBootstrap::CausalWarmup {
                    emission_floor: 2820,
                }
            } else {
                ResistanceBootstrap::IndependentReplay {
                    emission_floor: 2820,
                }
            };
            let page = resistance_replay_page(
                request,
                ResistanceReplayLimits {
                    max_minutes: 5,
                    source_page_bars: 3,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            timestamps.extend(page.setups.iter().map(|s| s.close_time_unix));
            let done = page.stop == ResistanceReplayStop::Complete;
            checkpoint = Some(page.checkpoint);
            if done {
                break;
            }
        }
        assert_eq!(
            timestamps,
            if causal {
                vec![3000, 3300, 3600]
            } else {
                vec![2820, 3120, 3420]
            }
        );
    }
}

#[tokio::test]
async fn invalid_resource_limits_are_rejected_before_source_io() {
    let id = identity();
    let source = TrackingSource {
        inner: ArrayOhlcSource::new(bars(60)),
        queries: Mutex::new(Vec::new()),
    };
    for limits in [
        ResistanceReplayLimits {
            max_minutes: 0,
            ..Default::default()
        },
        ResistanceReplayLimits {
            max_minutes: 5001,
            ..Default::default()
        },
        ResistanceReplayLimits {
            source_page_bars: 0,
            ..Default::default()
        },
        ResistanceReplayLimits {
            source_page_bars: 5001,
            ..Default::default()
        },
        ResistanceReplayLimits {
            max_setups: 5001,
            ..Default::default()
        },
        ResistanceReplayLimits {
            max_output_bytes: 16 * 1024 * 1024 + 1,
            ..Default::default()
        },
        ResistanceReplayLimits {
            source_timeout: Duration::ZERO,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            resistance_replay_page(options(&source, &id, None), limits).await,
            Err(ResistanceReplayError::InvalidOptions(_))
        ));
    }
    assert!(source.queries.lock().unwrap().is_empty());
}
