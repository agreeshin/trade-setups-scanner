use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortDetector};
use setups_domain::ResistanceShortParams;
use setups_indicators::{Fixed, Identity, ResistanceLimits, ResistanceReadiness, Timeframe};
use setups_replay::{
    ArrayOhlcSource, CancelToken, OhlcBarDto, OhlcPage, OhlcSource, OhlcSourceQuery,
    OhlcSourceResult, ResistanceReplayCheckpoint, ResistanceReplayError, ResistanceReplayLimits,
    ResistanceReplayOptions, ResistanceReplayStop, resistance_replay_page,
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
