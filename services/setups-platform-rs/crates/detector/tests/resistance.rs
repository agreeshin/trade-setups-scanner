use serde_json::{Value, json};
use setups_detector::{
    ResistanceBootstrap, ResistanceDecision, ResistanceDetectorError, ResistanceDetectorIdentity,
    ResistanceShortDetector, ResistanceShortDirection,
};
use setups_domain::ResistanceShortParams;
use setups_indicators::{
    Error, Fixed, Identity, ResistanceError, ResistanceGate, ResistanceHlc, ResistanceLimits,
    ResistanceReadiness, Timeframe,
};
use sha2::{Digest, Sha256};

fn identity() -> ResistanceDetectorIdentity {
    ResistanceDetectorIdentity {
        source: Identity {
            venue: "venue".into(),
            instrument: "TEST".into(),
            source: "canonical-1m".into(),
            snapshot: "frozen-1".into(),
            timeframe: Timeframe::MINUTE,
            canonical_start: 0,
        },
        consumer: "replay-1".into(),
    }
}
fn params() -> ResistanceShortParams {
    serde_json::from_value(json!({"approachDistancePct":3,"minScore":2,"cooldownMinutes":5,
        "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap()
}
fn detector(p: ResistanceShortParams, b: ResistanceBootstrap) -> ResistanceShortDetector {
    ResistanceShortDetector::new(identity(), p, b, ResistanceLimits::default()).unwrap()
}
fn independent() -> ResistanceBootstrap {
    ResistanceBootstrap::IndependentReplay { emission_floor: 0 }
}
fn fixed(value: i64) -> Fixed {
    Fixed::from_units(i128::from(value) * Fixed::SCALE).unwrap()
}
fn hlc(h: i64, l: i64, c: i64) -> ResistanceHlc {
    ResistanceHlc {
        high: fixed(h),
        low: fixed(l),
        close: fixed(c),
    }
}
fn bar(i: i64) -> ResistanceHlc {
    match i {
        0 => hlc(80, 70, 75),
        1 => hlc(100, 1, 80),
        _ => hlc(99, 50, if i % 2 == 0 { 99 } else { 98 }),
    }
}
fn warm(run: &mut ResistanceShortDetector) {
    for i in 0..44 {
        assert!(
            run.push(i * 60, Some(bar(i)), (i + 1) * 60)
                .unwrap()
                .setup
                .is_none()
        );
    }
}
fn edited(bytes: &[u8], change: impl FnOnce(&mut Value), rehash: bool) -> Vec<u8> {
    let mut envelope: Value = serde_json::from_slice(bytes).unwrap();
    let mut payload: Value = serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
    change(&mut payload);
    let text = serde_json::to_string(&payload).unwrap();
    if rehash {
        envelope["checksum"] = json!(<[u8; 32]>::from(Sha256::digest(text.as_bytes())));
    }
    envelope["payload"] = json!(text);
    serde_json::to_vec(&envelope).unwrap()
}

#[test]
fn compact_v2_restores_emission_cooldown_and_identical_legacy_state() {
    let b = ResistanceBootstrap::CausalWarmup { emission_floor: 2700 };
    let mut original = detector(params(), b);
    warm(&mut original);
    let v1 = original.encode_checkpoint().unwrap();
    let v2 = original.encode_compact_checkpoint().unwrap();
    assert_eq!(v2, original.encode_compact_checkpoint().unwrap());
    assert_eq!(v1, original.encode_checkpoint().unwrap());
    let mut restored = ResistanceShortDetector::from_checkpoint(&v2, &identity(), params(), b, ResistanceLimits::default()).unwrap();
    assert_eq!(restored.encode_checkpoint().unwrap(), v1);
    let mut emitted = Vec::new();
    for i in 44..60 {
        let expected = original.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap();
        let actual = restored.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap();
        assert_eq!(actual, expected);
        if actual.setup.is_some() { emitted.push((i + 1) * 60); }
        assert_eq!(original.next_open_at(), restored.next_open_at());
        assert_eq!(original.last_signal_at(), restored.last_signal_at());
        assert_eq!(original.encode_checkpoint().unwrap(), restored.encode_checkpoint().unwrap());
        let bytes = restored.encode_compact_checkpoint().unwrap();
        restored = ResistanceShortDetector::from_checkpoint(&bytes, &identity(), params(), b, ResistanceLimits::default()).unwrap();
    }
    assert!(emitted.len() >= 2);
    assert!(emitted.windows(2).all(|pair| pair[1] - pair[0] == 300));
}

#[test]
fn compact_v2_rejects_malformed_corrupt_unknown_and_mixed_state() {
    compact_rejects_malformed_corrupt_unknown_and_mixed_state(ResistanceShortDetector::encode_compact_checkpoint);
}

#[test]
fn compact_v3_rejects_malformed_corrupt_unknown_and_mixed_state() {
    compact_rejects_malformed_corrupt_unknown_and_mixed_state(ResistanceShortDetector::encode_compact_checkpoint_v3);
}

fn compact_rejects_malformed_corrupt_unknown_and_mixed_state(
    encode: fn(&ResistanceShortDetector) -> Result<Vec<u8>, ResistanceDetectorError>,
) {
    let b = independent();
    let mut run = detector(params(), b);
    warm(&mut run);
    let bytes = encode(&run).unwrap();
    let read = |data: &[u8]| ResistanceShortDetector::from_checkpoint(data, &identity(), params(), b, ResistanceLimits::default());
    for end in [0, 7, 8, 10, 25, 57, bytes.len() - 1] {
        assert!(read(&bytes[..end]).is_err());
    }
    let mut corrupt = bytes.clone(); corrupt[30] ^= 1;
    assert!(matches!(read(&corrupt), Err(ResistanceDetectorError::ChecksumMismatch)));
    let mut version = bytes.clone();version[8..10].copy_from_slice(&4u16.to_le_bytes());
    assert!(matches!(read(&version), Err(ResistanceDetectorError::IncompatibleCheckpoint)));
    let mut mixed_version = bytes.clone();
    let other_version = if bytes[8] == 2 { 3u16 } else { 2u16 };
    mixed_version[8..10].copy_from_slice(&other_version.to_le_bytes());
    let digest_at = mixed_version.len() - 32;
    let digest = Sha256::digest(&mixed_version[..digest_at]);
    mixed_version[digest_at..].copy_from_slice(&digest);
    assert!(read(&mixed_version).is_err());
    for range in [10..18, 18..26] {
        let mut lengths = bytes.clone();lengths[range].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(matches!(read(&lengths), Err(ResistanceDetectorError::InvalidCheckpoint)));
    }
    let oversized = vec![0; setups_indicators::MAX_CHECKPOINT_BYTES + 1];
    assert!(matches!(read(&oversized), Err(ResistanceDetectorError::CheckpointTooLarge)));
    let mut trailing = bytes.clone();trailing.push(0);assert!(read(&trailing).is_err());
    let mut wrong_id = identity();wrong_id.consumer.push_str("-other");
    assert!(ResistanceShortDetector::from_checkpoint(&bytes, &wrong_id, params(), b, ResistanceLimits::default()).is_err());
    let mut limits=ResistanceLimits::default();limits.max_retained_bytes-=1;
    assert!(ResistanceShortDetector::from_checkpoint(&bytes, &identity(), params(), b, limits).is_err());
    assert!(ResistanceShortDetector::from_checkpoint(&bytes, &identity(), params(), ResistanceBootstrap::CausalWarmup {emission_floor:0}, ResistanceLimits::default()).is_err());
    let mut changed=params();changed.cooldown_minutes+=1;
    assert!(ResistanceShortDetector::from_checkpoint(&bytes, &identity(), changed, b, ResistanceLimits::default()).is_err());
    run.push(44*60,Some(bar(44)),45*60).unwrap();
    let newer=encode(&run).unwrap();
    let end=26+u64::from_le_bytes(bytes[10..18].try_into().unwrap()) as usize;
    let newer_end=26+u64::from_le_bytes(newer[10..18].try_into().unwrap()) as usize;
    let consumer=&newer[newer_end..newer.len()-32];
    let mut mixed=bytes[..end].to_vec();mixed[18..26].copy_from_slice(&(consumer.len() as u64).to_le_bytes());mixed.extend_from_slice(consumer);
    // Even a newly authenticated envelope cannot combine distinct progress cursors.
    let digest=Sha256::digest(&mixed);mixed.extend_from_slice(&digest);
    assert!(matches!(read(&mixed), Err(ResistanceDetectorError::IncompatibleCheckpoint)));
}

#[test]
fn compact_v3_restores_legacy_and_preserves_signal_cooldown_and_gap() {
    let b = ResistanceBootstrap::CausalWarmup { emission_floor: 2700 };
    let mut original = detector(params(), b);
    warm(&mut original);
    for legacy in [original.encode_checkpoint().unwrap(), original.encode_compact_checkpoint().unwrap()] {
        let restored = ResistanceShortDetector::from_checkpoint(&legacy, &identity(), params(), b, ResistanceLimits::default()).unwrap();
        assert_eq!(restored.encode_checkpoint().unwrap(), original.encode_checkpoint().unwrap());
        assert_eq!(restored.encode_compact_checkpoint_v3().unwrap(), original.encode_compact_checkpoint_v3().unwrap());
    }
    let mut restored = ResistanceShortDetector::from_checkpoint(&original.encode_compact_checkpoint().unwrap(), &identity(), params(), b, ResistanceLimits::default()).unwrap();
    let mut signals = Vec::new();
    for i in 44..65 {
        let input = (i != 60).then(|| bar(i));
        let expected = original.push(i*60,input,(i+1)*60).unwrap();
        assert_eq!(restored.push(i*60,input,(i+1)*60).unwrap(), expected);
        if expected.setup.is_some() { signals.push((i+1)*60); }
        let snapshot = restored.encode_compact_checkpoint_v3().unwrap();
        assert_eq!(&snapshot[8..10], &3u16.to_le_bytes());
        restored = ResistanceShortDetector::from_checkpoint(&snapshot, &identity(), params(), b, ResistanceLimits::default()).unwrap();
        assert_eq!(restored.encode_compact_checkpoint_v3().unwrap(), snapshot);
        assert_eq!(restored.encode_checkpoint().unwrap(), original.encode_checkpoint().unwrap());
        assert_eq!(restored.last_signal_at(),original.last_signal_at());
        assert_eq!(restored.readiness_summary().unwrap(), original.readiness_summary().unwrap());
    }
    assert_eq!(signals, [2700,3000,3300,3600]);
}

#[test]
fn compressed_checkpoint_preserves_v3_and_rejects_invalid_envelopes() {
    let b = independent();
    let mut original = detector(params(), b);
    warm(&mut original);
    let read = |bytes: &[u8]| ResistanceShortDetector::from_checkpoint(bytes, &identity(), params(), b, ResistanceLimits::default());
    let raw = original.encode_compact_checkpoint_v3().unwrap();
    let compressed = original.encode_compressed_checkpoint().unwrap();
    assert!(compressed.starts_with(b"RSDETZ03"));
    assert!(compressed.len() < raw.len());
    let mut restored = read(&compressed).unwrap();
    assert_eq!(restored.encode_compact_checkpoint_v3().unwrap(), raw);
    for i in 44..65 {
        let input = (i != 60).then(|| bar(i));
        assert_eq!(restored.push(i*60,input,(i+1)*60).unwrap(), original.push(i*60,input,(i+1)*60).unwrap());
        restored = read(&restored.encode_compressed_checkpoint().unwrap()).unwrap();
        assert_eq!(restored.encode_compact_checkpoint_v3().unwrap(),original.encode_compact_checkpoint_v3().unwrap());
    }
    for end in [0,7,16,48,compressed.len()-1] { assert!(read(&compressed[..end]).is_err()); }
    let mut bad = compressed.clone(); bad[17] ^= 1;
    assert!(matches!(read(&bad), Err(ResistanceDetectorError::ChecksumMismatch)));
    for size in [0, u64::MAX, raw.len() as u64 + 1] {
        let mut bad = compressed.clone(); bad[8..16].copy_from_slice(&size.to_le_bytes());
        let end = bad.len()-32; let digest=Sha256::digest(&bad[..end]); bad[end..].copy_from_slice(&digest);
        assert!(read(&bad).is_err());
    }
    let mut trailing=compressed[..compressed.len()-32].to_vec();trailing.push(0);
    let digest=Sha256::digest(&trailing);trailing.extend_from_slice(&digest);
    assert!(read(&trailing).is_err());
}

#[test]
fn compact_v3_dense_pivot_window_crosses_v2_limit() {
    let mut p = params();
    p.pivot.left_minutes = 10080;
    p.pivot.right_minutes = 10080;
    let mut original = detector(p.clone(), independent());
    let input = hlc(10000,9999,9999);
    for i in 0..24000 { original.push(i*60,Some(input),(i+1)*60).unwrap(); }
    assert!(matches!(original.encode_compact_checkpoint(), Err(ResistanceDetectorError::Core(ResistanceError::Indicator(Error::CheckpointTooLarge))) | Err(ResistanceDetectorError::CheckpointTooLarge)));
    let bytes = original.encode_compact_checkpoint_v3().unwrap();
    assert!(bytes.len() < 10 * 1024 * 1024);
    let compressed = original.encode_compressed_checkpoint().unwrap();
    let restored = ResistanceShortDetector::from_checkpoint(&compressed,&identity(),p.clone(),independent(),ResistanceLimits::default()).unwrap();
    assert_eq!(restored.encode_compact_checkpoint_v3().unwrap(),bytes);
    let mut resumed = ResistanceShortDetector::from_checkpoint(&bytes,&identity(),p,independent(),ResistanceLimits::default()).unwrap();
    assert_eq!(resumed.encode_compact_checkpoint_v3().unwrap(),bytes);
    assert_eq!(resumed.push(24000*60,Some(input),24001*60).unwrap(),original.push(24000*60,Some(input),24001*60).unwrap());
    assert_eq!(resumed.encode_compact_checkpoint_v3().unwrap(),original.encode_compact_checkpoint_v3().unwrap());
}

#[test]
#[ignore = "requires explicit saved BTC fixture via RESISTANCE_REAL_BARS"]
fn compact_v2_saved_2938_full_history_roundtrip() {
    let path = std::env::var("RESISTANCE_REAL_BARS").expect("explicit saved fixture path");
    let input = std::fs::read(path).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&input)), "64b5ebf8b341007eac0b60a51c3b31371a983ca50871e80dab789e1291aa6761");
    let rows: Vec<(i64, String, String, String, String)> = serde_json::from_slice(&input).unwrap();
    assert_eq!(rows.len(), 130_000);
    let p:ResistanceShortParams=serde_json::from_value(json!({"pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},"minScore":3,"imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},"divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1},"cooldownMinutes":60,"requireDivergence":true,"approachDistancePct":5,"divergenceTimeframes":["15m","1h"]})).unwrap();
    let mut id=identity();id.source.canonical_start=rows[0].0;id.source.instrument="BTCUSDT".into();
    let b=ResistanceBootstrap::CausalWarmup{emission_floor:rows[20000].0+60};let limits=ResistanceLimits::default();
    let mut original=ResistanceShortDetector::new(id.clone(),p.clone(),b,limits).unwrap();
    let hlc=|row:&(i64,String,String,String,String)| ResistanceHlc{high:row.1.parse().unwrap(),low:row.2.parse().unwrap(),close:row.3.parse().unwrap()};
    assert!(rows.windows(2).all(|pair| pair[1].0 - pair[0].0 == 60));
    let mut restored: Option<ResistanceShortDetector> = None;
    let mut samples = 0;
    let mut largest = (0, 0);
    let mut final_bytes = 0;
    let mut setups = 0;
    for (index, row) in rows.iter().enumerate() {
        let closed = row.0 + 60;
        let input = Some(hlc(row));
        let expected = original.push(row.0, input, closed).unwrap();
        setups += usize::from(expected.setup.is_some());
        if let Some(detector) = &mut restored {
            assert_eq!(detector.push(row.0, input, closed).unwrap(), expected);
        }
        let count = index + 1;
        if count % 1000 != 0 && count != 20_100 {
            continue;
        }
        let bytes = original.encode_compact_checkpoint()
            .unwrap_or_else(|error| panic!("compact snapshot after {count} bars: {error}"));
        assert!(bytes.len() <= setups_indicators::MAX_CHECKPOINT_BYTES);
        if let Some(detector) = restored.take() {
            assert!(bytes == detector.encode_compact_checkpoint().unwrap(), "snapshot at {count}");
        }
        if count == 20_000 {
            assert!(matches!(original.encode_checkpoint(), Err(ResistanceDetectorError::CheckpointTooLarge)));
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), "7d3dea7a85fb2984735edd9939b483b81efdc9416e3925b67ff90390ef68db9f");
        } else if count == 20_100 {
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), "b3d454989d9ae31784ff1ff84b7b715f02950c7504701a38cc468a96ecb40715");
        }
        let detector = ResistanceShortDetector::from_checkpoint(&bytes, &id, p.clone(), b, limits).unwrap();
        assert_eq!(detector.next_open_at(), closed);
        assert_eq!(detector.readiness_summary().unwrap(), original.readiness_summary().unwrap());
        if [20_000, 20_100, rows.len()].contains(&count) {
            let v3 = detector.encode_compact_checkpoint_v3().unwrap();
            assert!(v3.len() < bytes.len());
            let upgraded = ResistanceShortDetector::from_checkpoint(&v3, &id, p.clone(), b, limits).unwrap();
            assert_eq!(upgraded.encode_compact_checkpoint_v3().unwrap(), v3);
            assert_eq!(upgraded.encode_compact_checkpoint().unwrap(), bytes);
            restored = Some(upgraded);
            eprintln!("COMPACT_V3_REAL_2938 bars={count} bytes={}", v3.len());
        } else {
            restored = Some(detector);
        }
        if count == rows.len() {
            assert!(bytes == restored.as_ref().unwrap().encode_compact_checkpoint().unwrap());
        }
        samples += 1;
        final_bytes = bytes.len();
        if final_bytes > largest.1 {
            largest = (count, final_bytes);
        }
    }
    assert_eq!(samples, 131);
    eprintln!("COMPACT_V2_REAL_2938 bars={} samples={samples} peak_at={} peak_bytes={} final_bytes={final_bytes} setups={setups}", rows.len(), largest.0, largest.1);
}

#[test]
fn emits_short_at_exact_score_then_repeats_on_signal_time_without_rearm_or_rising_close() {
    let mut run = detector(params(), independent());
    let mut times = Vec::new();
    for i in 0..60 {
        // All deliveries/observations are late; cooldown still uses bar close.
        let out = run
            .push(i * 60, Some(bar(i)), (i + 1) * 60 + 86400)
            .unwrap();
        if let Some(setup) = out.setup {
            assert_eq!(out.decision, ResistanceDecision::Emitted);
            assert_eq!(setup.algorithm_id, "resistance_short");
            assert_eq!(setup.algorithm_version, "1.0.0");
            assert_eq!(setup.direction, ResistanceShortDirection::Short);
            assert_eq!(setup.score, 2);
            assert_eq!(setup.close_price, bar(i).close);
            assert_eq!(setup.identity, identity());
            assert_eq!(setup.id.len(), 64);
            times.push(setup.close_time_unix);
        }
    }
    assert_eq!(times, [2700, 3000, 3300, 3600]);
    let mut p = params();
    p.min_score = 3;
    let mut below = detector(p, independent());
    warm(&mut below);
    let out = below.push(2640, Some(bar(44)), 2700).unwrap();
    assert_eq!(out.features.score, Some(2));
    assert_eq!(out.decision, ResistanceDecision::BelowMinScore);
    assert_eq!(below.last_signal_at(), None);
}

#[test]
fn zero_cooldown_still_emits_once_per_minute_and_ids_bind_consumer_and_frozen_source() {
    let mut p = params();
    p.cooldown_minutes = 0;
    let mut first = detector(p.clone(), independent());
    warm(&mut first);
    let before = first.encode_checkpoint().unwrap();
    let mut same = ResistanceShortDetector::from_checkpoint(
        &before,
        &identity(),
        p.clone(),
        independent(),
        ResistanceLimits::default(),
    )
    .unwrap();
    let first_setup = first
        .push(2640, Some(bar(44)), 2700)
        .unwrap()
        .setup
        .unwrap();
    assert_eq!(
        same.push(2640, Some(bar(44)), 2700).unwrap().setup.unwrap(),
        first_setup
    );
    assert!(matches!(
        first.push(2640, Some(bar(44)), 2700),
        Err(ResistanceDetectorError::Core(ResistanceError::Indicator(
            Error::NonContiguous { .. }
        )))
    ));
    assert_eq!(first.last_signal_at(), Some(2700));
    assert!(
        first
            .push(2700, Some(bar(45)), 2760)
            .unwrap()
            .setup
            .is_some()
    );
    for change_source in [false, true] {
        let mut other_id = identity();
        if change_source {
            other_id.source.snapshot.push('2');
        } else {
            other_id.consumer.push('2');
        }
        let mut other = ResistanceShortDetector::new(
            other_id,
            p.clone(),
            independent(),
            ResistanceLimits::default(),
        )
        .unwrap();
        warm(&mut other);
        assert_ne!(
            other
                .push(2640, Some(bar(44)), 2700)
                .unwrap()
                .setup
                .unwrap()
                .id,
            first_setup.id
        );
    }
}

#[test]
fn not_closed_or_invalid_hlc_does_not_consume_the_minute_or_cooldown() {
    let mut run = detector(params(), independent());
    warm(&mut run);
    let before = run.encode_checkpoint().unwrap();
    assert_eq!(
        run.push(2640, Some(bar(44)), 2699),
        Err(ResistanceDetectorError::BarNotClosed {
            close_at: 2700,
            observation_cutoff: 2699
        })
    );
    assert!(run.push(2640, Some(hlc(99, 100, 99)), 2700).is_err());
    assert_eq!(run.encode_checkpoint().unwrap(), before);
    assert_eq!(run.next_open_at(), 2640);
    assert!(run.push(2640, Some(bar(44)), 2700).unwrap().setup.is_some());
}

#[test]
fn unknown_score_or_gate_stays_unavailable_and_known_absent_divergence_is_distinct() {
    let mut p = params();
    p.require_divergence = true;
    let mut run = detector(p.clone(), independent());
    warm(&mut run);
    let out = run.push(2640, Some(bar(44)), 2700).unwrap();
    assert_eq!(out.features.score, Some(2));
    assert_eq!(out.features.divergence_gate, ResistanceGate::Unavailable);
    assert_eq!(out.decision, ResistanceDecision::Unavailable);
    assert_eq!(run.last_signal_at(), None);
    p = serde_json::from_value({
        let mut value = serde_json::to_value(p).unwrap();
        value["divergenceTimeframes"] = json!(["1m"]);
        value["divergence"] = json!({"length":3,"leftBars":1,"rightBars":1,"maxLag":0});
        value
    })
    .unwrap();
    let mut absent = detector(p, independent());
    warm(&mut absent);
    let out = absent.push(2640, Some(bar(44)), 2700).unwrap();
    assert_eq!(out.features.divergence_gate, ResistanceGate::NotMatched);
    assert_eq!(out.decision, ResistanceDecision::DivergenceNotMatched);
    assert!(out.setup.is_none());
}

#[test]
fn any_live_bearish_divergence_can_emit_while_another_period_is_unready() {
    let mut value = serde_json::to_value(params()).unwrap();
    value["approachDistancePct"] = json!(100);
    value["requireDivergence"] = json!(true);
    value["divergenceTimeframes"] = json!(["1m", "1h"]);
    value["divergence"] =
        json!({"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1});
    let mut run = detector(serde_json::from_value(value).unwrap(), independent());
    for i in 0..45 {
        assert!(
            run.push(
                i * 60,
                Some(hlc(
                    if i == 1 { 200 } else { 100 },
                    if i == 1 { 1 } else { 100 },
                    100
                )),
                (i + 1) * 60
            )
            .unwrap()
            .setup
            .is_none()
        );
    }
    let mut last = None;
    for (j, (c, h)) in [
        (99, 99),
        (101, 101),
        (103, 103),
        (106, 106),
        (108, 108),
        (107, 107),
        (107, 109),
    ]
    .into_iter()
    .enumerate()
    {
        let i = j as i64 + 45;
        last = Some(run.push(i * 60, Some(hlc(h, c, c)), (i + 1) * 60).unwrap());
    }
    let out = last.unwrap();
    assert_eq!(out.features.divergence_gate, ResistanceGate::Passed);
    assert_eq!(out.decision, ResistanceDecision::Emitted);
    assert_eq!(
        out.setup.unwrap().direction,
        ResistanceShortDirection::Short
    );
}

#[test]
fn independent_floor_has_empty_cooldown_but_continuous_bootstrap_advances_without_publication() {
    let floor = 2820;
    let independent = ResistanceBootstrap::IndependentReplay {
        emission_floor: floor,
    };
    let causal = ResistanceBootstrap::CausalWarmup {
        emission_floor: floor,
    };
    let mut replay = detector(params(), independent);
    let mut continuous = detector(params(), causal);
    for i in 0..44 {
        replay.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap();
        continuous.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap();
    }
    let warm_replay = replay.push(2640, Some(bar(44)), 2700).unwrap();
    let warm_continuous = continuous.push(2640, Some(bar(44)), 2700).unwrap();
    assert_eq!(warm_replay.decision, ResistanceDecision::BootstrapOnly);
    assert_eq!(
        warm_continuous.decision,
        ResistanceDecision::BootstrapSignal
    );
    assert!(warm_continuous.setup.is_none());
    assert_eq!(replay.last_signal_at(), None);
    assert_eq!(continuous.last_signal_at(), Some(2700));
    for (run, policy) in [(&mut replay, independent), (&mut continuous, causal)] {
        run.push(2700, Some(bar(45)), 2760).unwrap();
        *run = ResistanceShortDetector::from_checkpoint(
            &run.encode_checkpoint().unwrap(),
            &identity(),
            params(),
            policy,
            ResistanceLimits::default(),
        )
        .unwrap();
    }
    assert_eq!(
        replay.push(2760, Some(bar(46)), floor).unwrap().decision,
        ResistanceDecision::Emitted
    );
    assert_eq!(
        continuous
            .push(2760, Some(bar(46)), floor)
            .unwrap()
            .decision,
        ResistanceDecision::Cooldown
    );
    for i in 47..=49 {
        let out = continuous.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap();
        assert_eq!(
            out.decision,
            if i == 49 {
                ResistanceDecision::Emitted
            } else {
                ResistanceDecision::Cooldown
            }
        );
    }
}

#[test]
fn every_page_restart_preserves_features_setup_ids_and_own_cooldown() {
    let p = params();
    let policy = independent();
    let limits = ResistanceLimits::default();
    let mut whole = detector(p.clone(), policy);
    let mut pages = ResistanceShortDetector::from_checkpoint(
        &whole.encode_checkpoint().unwrap(),
        &identity(),
        p.clone(),
        policy,
        limits,
    )
    .unwrap();
    let initial_bytes = whole.retained_capacity_bytes();
    for i in 0..70 {
        assert_eq!(
            whole.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap(),
            pages
                .push(i * 60, Some(bar(i)), (i + 1) * 60 + 86400)
                .unwrap()
        );
        assert_eq!(whole.last_signal_at(), pages.last_signal_at());
        assert_eq!(whole.retained_capacity_bytes(), initial_bytes);
        if i % 7 == 0 || [2, 44, 45, 49].contains(&i) {
            let bytes = pages.encode_checkpoint().unwrap();
            pages = ResistanceShortDetector::from_checkpoint(
                &bytes,
                &identity(),
                p.clone(),
                policy,
                limits,
            )
            .unwrap();
            assert_eq!(pages.encode_checkpoint().unwrap(), bytes);
        }
    }
    assert_eq!(
        whole.encode_checkpoint().unwrap(),
        pages.encode_checkpoint().unwrap()
    );
}

#[test]
fn checkpoints_reject_changed_identity_params_bootstrap_format_and_inconsistent_cooldown() {
    let mut run = detector(params(), independent());
    warm(&mut run);
    run.push(2640, Some(bar(44)), 2700).unwrap();
    let bytes = run.encode_checkpoint().unwrap();
    let restore = |data: &[u8]| {
        ResistanceShortDetector::from_checkpoint(
            data,
            &identity(),
            params(),
            independent(),
            ResistanceLimits::default(),
        )
    };
    assert!(matches!(
        restore(&edited(
            &bytes,
            |p| p["last_signal_at"] = json!(2760),
            false
        )),
        Err(ResistanceDetectorError::ChecksumMismatch)
    ));
    for last in [0, 2699, 2760] {
        assert!(matches!(
            restore(&edited(&bytes, |p| p["last_signal_at"] = json!(last), true)),
            Err(ResistanceDetectorError::InvalidCheckpoint)
        ));
    }
    assert!(matches!(
        restore(&edited(
            &bytes,
            |p| p["algorithm_version"] = json!("2.0.0"),
            true
        )),
        Err(ResistanceDetectorError::IncompatibleCheckpoint)
    ));
    let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
    envelope["format_version"] = json!(999);
    assert!(matches!(
        restore(&serde_json::to_vec(&envelope).unwrap()),
        Err(ResistanceDetectorError::IncompatibleCheckpoint)
    ));
    for truncated in [&bytes[..0], &bytes[..bytes.len() - 1]] {
        assert!(restore(truncated).is_err());
    }
    let mut wrong_identity = identity();
    wrong_identity.source.snapshot.push('2');
    assert!(matches!(
        ResistanceShortDetector::from_checkpoint(
            &bytes,
            &wrong_identity,
            params(),
            independent(),
            ResistanceLimits::default()
        ),
        Err(ResistanceDetectorError::IncompatibleCheckpoint)
    ));
    wrong_identity = identity();
    wrong_identity.consumer.push('2');
    assert!(
        ResistanceShortDetector::from_checkpoint(
            &bytes,
            &wrong_identity,
            params(),
            independent(),
            ResistanceLimits::default()
        )
        .is_err()
    );
    let mut wrong_params = params();
    wrong_params.cooldown_minutes = 0;
    assert!(
        ResistanceShortDetector::from_checkpoint(
            &bytes,
            &identity(),
            wrong_params,
            independent(),
            ResistanceLimits::default()
        )
        .is_err()
    );
    assert!(
        ResistanceShortDetector::from_checkpoint(
            &bytes,
            &identity(),
            params(),
            ResistanceBootstrap::CausalWarmup { emission_floor: 0 },
            ResistanceLimits::default()
        )
        .is_err()
    );
    assert_eq!(run.encode_checkpoint().unwrap(), bytes);
}

#[test]
fn historical_gap_remains_unavailable_after_restart_and_does_not_reset_cooldown() {
    let mut run = detector(params(), independent());
    warm(&mut run);
    run.push(2640, Some(bar(44)), 2700).unwrap();
    let before_gap = run.retained_capacity_bytes();
    let gap = run.push(2700, None, 2760).unwrap();
    assert_eq!(
        gap.features.readiness,
        ResistanceReadiness::HistoricalGap { from_at: 2700 }
    );
    assert_eq!(gap.decision, ResistanceDecision::Unavailable);
    assert!(run.retained_capacity_bytes() < before_gap);
    run = ResistanceShortDetector::from_checkpoint(
        &run.encode_checkpoint().unwrap(),
        &identity(),
        params(),
        independent(),
        ResistanceLimits::default(),
    )
    .unwrap();
    for i in 46..100 {
        let out = run.push(i * 60, Some(bar(i)), (i + 1) * 60).unwrap();
        assert_eq!(out.features.score, None);
        assert_eq!(out.decision, ResistanceDecision::Unavailable);
        assert!(out.setup.is_none());
        assert_eq!(run.last_signal_at(), Some(2700));
    }
}
