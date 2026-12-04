use serde::Serialize;
use serde_json::json;
use setups_detector::{
    ResistanceBootstrap, ResistanceDecision, ResistanceDetectorIdentity, ResistanceShortConsumer,
    ResistanceShortDetector,
};
use setups_domain::ResistanceShortParams;
use setups_indicators::{
    Fixed, Identity, ResistanceCore, ResistanceFeatureQuery, ResistanceHlc, ResistanceLimits,
    ResistanceReadiness, Timeframe,
};
use sha2::{Digest, Sha256};

fn id() -> ResistanceDetectorIdentity {
    ResistanceDetectorIdentity {
        source: Identity {
            venue: "venue".into(),
            instrument: "TEST".into(),
            source: "canonical-1m".into(),
            snapshot: "frozen-1".into(),
            timeframe: Timeframe::MINUTE,
            canonical_start: 0,
        },
        consumer: "candidate".into(),
    }
}
fn params() -> ResistanceShortParams {
    serde_json::from_value(json!({"approachDistancePct":100,"minScore":2,"cooldownMinutes":5,
        "requireDivergence":true,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000},"divergenceTimeframes":["1m","1h"],
        "divergence":{"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1}})).unwrap()
}
fn hlc(h: i64, l: i64, c: i64) -> ResistanceHlc {
    let f = |v: i64| Fixed::from_units(i128::from(v) * Fixed::SCALE).unwrap();
    ResistanceHlc {
        high: f(h),
        low: f(l),
        close: f(c),
    }
}
fn data() -> Vec<ResistanceHlc> {
    (0..45)
        .map(|i| {
            if i == 1 {
                hlc(200, 1, 100)
            } else {
                hlc(100, 100, 100)
            }
        })
        .chain(
            [
                (99, 99),
                (101, 101),
                (103, 103),
                (106, 106),
                (108, 108),
                (107, 107),
                (107, 109),
            ]
            .into_iter()
            .map(|(c, h)| hlc(h, c, c)),
        )
        .collect()
}
fn query(p: &ResistanceShortParams) -> ResistanceFeatureQuery {
    ResistanceFeatureQuery {
        approach_distance_pct: p.core_params().unwrap().approach_distance_pct,
        require_divergence: p.require_divergence,
    }
}

#[test]
fn grouped_consumers_match_all_standalone_features_decisions_setups_ids_and_bootstrap_modes() {
    for bootstrap in [
        ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        },
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        },
    ] {
        let prep = params();
        let mut core = ResistanceCore::new(
            id().source,
            prep.core_params().unwrap(),
            ResistanceLimits::default(),
        )
        .unwrap();
        let mut consumers = Vec::new();
        let mut standalone = Vec::new();
        for gate in [false, true] {
            for distance in ["1", "3", "100"] {
                for threshold in [1, 2, 3] {
                    for cooldown in [0, 5] {
                        let mut p = prep.clone();
                        p.require_divergence = gate;
                        p.approach_distance_pct = distance.parse().unwrap();
                        p.min_score = threshold;
                        p.cooldown_minutes = cooldown;
                        if !gate {
                            p.divergence.length = 7;
                        }
                        let mut identity = id();
                        identity.consumer = format!("{gate}/{distance}/{threshold}/{cooldown}");
                        consumers.push(
                            ResistanceShortConsumer::new(identity.clone(), p.clone(), bootstrap)
                                .unwrap(),
                        );
                        standalone.push(
                            ResistanceShortDetector::new(
                                identity,
                                p,
                                bootstrap,
                                ResistanceLimits::default(),
                            )
                            .unwrap(),
                        );
                    }
                }
            }
        }
        let retained: Vec<_> = consumers
            .iter()
            .map(ResistanceShortConsumer::retained_capacity_bytes)
            .collect();
        let mut true_emitted = false;
        let mut false_emitted = false;
        for (i, bar) in data().into_iter().enumerate() {
            let at = i as i64 * 60;
            let prepared = core.step_shared(at, Some(bar)).unwrap();
            for (n, (consumer, single)) in consumers.iter_mut().zip(&mut standalone).enumerate() {
                let assessment = prepared.assess(query(consumer.params())).unwrap();
                let expected = single.push(at, Some(bar), at + 60).unwrap();
                assert_eq!(
                    assessment
                        .materialize(&consumer.params().core_params().unwrap())
                        .unwrap(),
                    expected.features
                );
                let actual = consumer.push_features(&assessment, at + 60).unwrap();
                assert_eq!(actual.decision, expected.decision);
                assert_eq!(actual.setup, expected.setup);
                assert_eq!(consumer.last_signal_at(), single.last_signal_at());
                assert_eq!(consumer.next_open_at(), single.next_open_at());
                assert_eq!(consumer.retained_capacity_bytes(), retained[n]);
                if actual.setup.is_some() {
                    if consumer.params().require_divergence {
                        true_emitted = true;
                    } else {
                        false_emitted = true;
                    }
                }
                if [43, 44, 45, 46, 49].contains(&i) {
                    let bytes = consumer.encode_checkpoint().unwrap();
                    assert!(bytes.len() < 16 * 1024);
                    *consumer = ResistanceShortConsumer::from_checkpoint(
                        &bytes,
                        consumer.identity(),
                        consumer.params().clone(),
                        bootstrap,
                    )
                    .unwrap();
                    assert_eq!(consumer.encode_checkpoint().unwrap(), bytes);
                }
            }
        }
        assert!(true_emitted && false_emitted);
    }
}

#[test]
fn mismatched_query_source_config_future_or_sequence_never_mutates_consumer() {
    let p = params();
    let mut core = ResistanceCore::new(
        id().source,
        p.core_params().unwrap(),
        ResistanceLimits::default(),
    )
    .unwrap();
    let prepared = core.step_shared(0, Some(hlc(100, 90, 95))).unwrap();
    let assessment = prepared.assess(query(&p)).unwrap();
    let bootstrap = ResistanceBootstrap::IndependentReplay { emission_floor: 0 };
    let mut consumer = ResistanceShortConsumer::new(id(), p.clone(), bootstrap).unwrap();
    let unchanged = consumer.encode_checkpoint().unwrap();
    assert!(consumer.push_features(&assessment, 59).is_err());
    assert_eq!(consumer.encode_checkpoint().unwrap(), unchanged);
    let mut wrong_query = query(&p);
    wrong_query.approach_distance_pct = "3".parse().unwrap();
    assert!(
        consumer
            .push_features(&prepared.assess(wrong_query).unwrap(), 60)
            .is_err()
    );
    assert_eq!(consumer.encode_checkpoint().unwrap(), unchanged);
    let mut wrong_source = id();
    wrong_source.source.snapshot.push('2');
    let mut other = ResistanceShortConsumer::new(wrong_source, p.clone(), bootstrap).unwrap();
    let old = other.encode_checkpoint().unwrap();
    assert!(other.push_features(&assessment, 60).is_err());
    assert_eq!(other.encode_checkpoint().unwrap(), old);
    for field in ["pivot", "width", "divergence", "timeframes"] {
        let mut wrong = p.clone();
        match field {
            "pivot" => wrong.pivot.confirmation_minutes += 1,
            "width" => wrong.imbalance.min_width_percent = "9999".parse().unwrap(),
            "divergence" => wrong.divergence.length += 1,
            _ => wrong.divergence_timeframes = serde_json::from_value(json!(["1m"])).unwrap(),
        }
        let mut other = ResistanceShortConsumer::new(id(), wrong, bootstrap).unwrap();
        let old = other.encode_checkpoint().unwrap();
        assert!(other.push_features(&assessment, 60).is_err());
        assert_eq!(other.encode_checkpoint().unwrap(), old);
    }
    consumer.push_features(&assessment, 60).unwrap();
    let after = consumer.encode_checkpoint().unwrap();
    assert!(consumer.push_features(&assessment, 60).is_err());
    assert_eq!(consumer.encode_checkpoint().unwrap(), after);
    let next = core.step_shared(60, Some(hlc(100, 90, 95))).unwrap();
    let mut skipped = ResistanceShortConsumer::new(id(), p.clone(), bootstrap).unwrap();
    let old = skipped.encode_checkpoint().unwrap();
    assert!(
        skipped
            .push_features(&next.assess(query(&p)).unwrap(), 120)
            .is_err()
    );
    assert_eq!(skipped.encode_checkpoint().unwrap(), old);
}

#[test]
fn proven_forward_gap_and_missing_minutes_remain_unavailable_without_resetting_cooldown() {
    let p = params();
    let bootstrap = ResistanceBootstrap::CausalWarmup { emission_floor: 0 };
    let mut core = ResistanceCore::new(
        id().source,
        p.core_params().unwrap(),
        ResistanceLimits::default(),
    )
    .unwrap();
    let mut consumer = ResistanceShortConsumer::new(id(), p.clone(), bootstrap).unwrap();
    let prepared = core.step_shared(120, Some(hlc(100, 90, 95))).unwrap();
    assert_eq!(
        prepared.frame().readiness,
        ResistanceReadiness::HistoricalGap { from_at: 0 }
    );
    assert_eq!(
        consumer
            .push_features(&prepared.assess(query(&p)).unwrap(), 180)
            .unwrap()
            .decision,
        ResistanceDecision::Unavailable
    );
    let bytes = consumer.encode_checkpoint().unwrap();
    consumer =
        ResistanceShortConsumer::from_checkpoint(&bytes, &id(), p.clone(), bootstrap).unwrap();
    let next = core.step_shared(180, None).unwrap();
    assert_eq!(
        consumer
            .push_features(&next.assess(query(&p)).unwrap(), 240)
            .unwrap()
            .decision,
        ResistanceDecision::Unavailable
    );
    assert_eq!(consumer.next_open_at(), 240);
    assert_eq!(consumer.last_signal_at(), None);
}

#[test]
fn published_format1_full_checkpoint_bytes_and_restore_are_unchanged() {
    // Reproduce the published serializer layout, independently of the new
    // internal core+consumer composition. Core bytes use the unchanged format.
    #[derive(Serialize)]
    struct LegacyStored<'a> {
        algorithm_id: &'a str,
        algorithm_version: &'a str,
        identity: &'a ResistanceDetectorIdentity,
        params: &'a ResistanceShortParams,
        bootstrap: ResistanceBootstrap,
        limits: ResistanceLimits,
        last_signal_at: Option<i64>,
        core: Vec<u8>,
    }
    #[derive(Serialize)]
    struct LegacyEnvelope {
        format_version: u16,
        checksum: [u8; 32],
        payload: String,
    }
    let mut p = params();
    p.require_divergence = false;
    p.approach_distance_pct = "2".parse().unwrap();
    let bootstrap = ResistanceBootstrap::IndependentReplay { emission_floor: 0 };
    let limits = ResistanceLimits::default();
    let identity = id();
    let mut core =
        ResistanceCore::new(identity.source.clone(), p.core_params().unwrap(), limits).unwrap();
    let mut single =
        ResistanceShortDetector::new(identity.clone(), p.clone(), bootstrap, limits).unwrap();
    for i in 0..45 {
        let b = match i {
            0 => hlc(80, 70, 75),
            1 => hlc(102, 1, 80),
            _ => hlc(101, 50, 100),
        };
        core.step(i * 60, Some(b)).unwrap();
        single.push(i * 60, Some(b), (i + 1) * 60).unwrap();
    }
    assert_eq!(single.last_signal_at(), Some(2700));
    let payload = serde_json::to_string(&LegacyStored {
        algorithm_id: "resistance_short",
        algorithm_version: "1.0.0",
        identity: &identity,
        params: &p,
        bootstrap,
        limits,
        last_signal_at: Some(2700),
        core: core.encode_checkpoint().unwrap(),
    })
    .unwrap();
    let old_bytes = serde_json::to_vec(&LegacyEnvelope {
        format_version: 1,
        checksum: Sha256::digest(payload.as_bytes()).into(),
        payload,
    })
    .unwrap();
    assert_eq!(single.encode_checkpoint().unwrap(), old_bytes);
    let mut resumed = ResistanceShortDetector::from_checkpoint(
        &old_bytes,
        &identity,
        p.clone(),
        bootstrap,
        limits,
    )
    .unwrap();
    assert_eq!(resumed.encode_checkpoint().unwrap(), old_bytes);
    assert_eq!(
        single.push(2700, Some(hlc(101, 50, 100)), 2760).unwrap(),
        resumed.push(2700, Some(hlc(101, 50, 100)), 2760).unwrap()
    );
    let consumer = ResistanceShortConsumer::new(identity.clone(), p.clone(), bootstrap).unwrap();
    let separate = consumer.encode_checkpoint().unwrap();
    assert!(
        ResistanceShortDetector::from_checkpoint(
            &separate,
            &identity,
            p.clone(),
            bootstrap,
            limits
        )
        .is_err()
    );
    assert!(
        ResistanceShortConsumer::from_checkpoint(&old_bytes, &identity, p.clone(), bootstrap)
            .is_err()
    );
    let mut changed = identity;
    changed.consumer.push('2');
    assert!(ResistanceShortConsumer::from_checkpoint(&separate, &changed, p, bootstrap).is_err());
}
