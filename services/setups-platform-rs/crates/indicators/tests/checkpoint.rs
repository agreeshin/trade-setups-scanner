use serde_json::{Value, json};
use setups_indicators::{
    Bar, CHECKPOINT_VERSION, Error, Identity, PivotHighRay, PivotLimits, PivotParams, RsiInput,
    RsiParams, RsiWilder, Timeframe,
};
use sha2::{Digest, Sha256};

#[test]
fn scheduled_v2_restores_real_pending_and_active_state_and_rejects_relabelled_candidates() {
    use setups_indicators::ScheduledPivotHighRay;
    let limits = PivotLimits::default();
    let mut run = ScheduledPivotHighRay::new(identity(), pivot_params(), limits, 5).unwrap();
    for (i, high) in ["2", "10", "3", "8", "2", "9"].into_iter().enumerate() {
        let bytes = run.encode_checkpoint().unwrap();
        let mut restored = ScheduledPivotHighRay::from_checkpoint(&bytes, &identity(), pivot_params(), limits, 5).unwrap();
        assert_eq!(run, restored);
        let bar = Bar { open_at: i as i64 * 60, close_at: (i as i64 + 1) * 60,
            high: high.parse().unwrap(), close: "1".parse().unwrap() };
        assert_eq!(run.step(bar).unwrap(), restored.step(bar).unwrap());
        assert_eq!(run, restored);
        if i == 2 {
            let pending = run.encode_checkpoint().unwrap();
            let changed = edited(&pending, |p| p["state"]["pending"][0]["available_at"] = json!(999), true);
            assert!(ScheduledPivotHighRay::from_checkpoint(&changed, &identity(), pivot_params(), limits, 5).is_err());
        }
    }
    assert!(matches!(ScheduledPivotHighRay::from_checkpoint(&run.encode_checkpoint().unwrap(), &identity(), pivot_params(), limits, 6),
        Err(Error::IncompatibleCheckpoint)));
}

fn identity() -> Identity {
    Identity {
        venue: "venue".into(),
        instrument: "BTC-USD".into(),
        source: "canonical-v1".into(),
        snapshot: "frozen-1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}

fn pivot_params() -> PivotParams {
    PivotParams {
        left_minutes: 1,
        right_minutes: 1,
    }
}
fn rsi_params() -> RsiParams {
    RsiParams { length: 2 }
}

fn pivot() -> PivotHighRay {
    let mut run = PivotHighRay::new(identity(), pivot_params(), PivotLimits::default()).unwrap();
    for (i, high) in ["2", "10", "3", "8", "2"].into_iter().enumerate() {
        run.step(Bar {
            open_at: i as i64 * 60,
            close_at: (i as i64 + 1) * 60,
            high: high.parse().unwrap(),
            close: "1".parse().unwrap(),
        })
        .unwrap();
    }
    run
}

fn rsi() -> RsiWilder {
    let mut run = RsiWilder::new(identity(), rsi_params()).unwrap();
    for (i, price) in ["2", "10", "3"].into_iter().enumerate() {
        run.step(RsiInput::Close {
            open_at: i as i64 * 60,
            close_at: (i as i64 + 1) * 60,
            close: price.parse().unwrap(),
        })
        .unwrap();
    }
    run
}

fn edited(bytes: &[u8], change: impl FnOnce(&mut Value), rehash: bool) -> Vec<u8> {
    let mut envelope: Value = serde_json::from_slice(bytes).unwrap();
    let mut payload: Value = serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
    change(&mut payload);
    let payload = serde_json::to_string(&payload).unwrap();
    if rehash {
        envelope["checksum"] = json!(<[u8; 32]>::from(Sha256::digest(payload.as_bytes())));
    }
    envelope["payload"] = json!(payload);
    serde_json::to_vec(&envelope).unwrap()
}

#[test]
fn damaged_truncated_trailing_and_wrong_envelope_version_fail() {
    let run = pivot();
    let bytes = run.encode_checkpoint().unwrap();
    let restore = |bytes: &[u8]| {
        PivotHighRay::from_checkpoint(bytes, &identity(), pivot_params(), PivotLimits::default())
    };
    for truncated in [
        &bytes[..0],
        &bytes[..bytes.len() / 2],
        &bytes[..bytes.len() - 1],
    ] {
        assert!(restore(truncated).is_err());
    }
    let damaged = edited(
        &bytes,
        |payload| payload["state"]["cursor"]["inputs"] = json!(77),
        false,
    );
    assert_eq!(restore(&damaged), Err(Error::ChecksumMismatch));
    let mut trailing = bytes.clone();
    trailing.extend(b"garbage");
    assert!(restore(&trailing).is_err());
    let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
    envelope["format_version"] = json!(CHECKPOINT_VERSION + 1);
    assert_eq!(
        restore(&serde_json::to_vec(&envelope).unwrap()),
        Err(Error::IncompatibleCheckpoint)
    );
    // Restore is a constructor: rejected bytes cannot modify the original run.
    assert_eq!(run.encode_checkpoint().unwrap(), bytes);
}

#[test]
fn valid_checksum_does_not_bypass_state_validation() {
    let bytes = pivot().encode_checkpoint().unwrap();
    let changes: Vec<fn(&mut Value)> = vec![
        |p| p["state"]["cursor"]["inputs"] = json!(100),
        |p| p["state"]["bars"][0]["close_at"] = json!(999),
        |p| p["state"]["maxima"] = json!([]),
        |p| p["state"]["bars"] = json!([]),
        |p| p["state"]["active"][0]["ended_at"] = json!(180),
        |p| p["state"]["active"][0]["id"][0] = json!(0),
        |p| p["state"]["active"][0]["price"] = json!("1.00000000"),
        |p| p["state"]["active"][1]["anchor_at"] = json!(60),
        |p| p["state"]["quality"] = json!({"Warmup": {"observed": 0, "required": 3}}),
    ];
    for change in changes {
        let changed = edited(&bytes, change, true);
        assert!(
            PivotHighRay::from_checkpoint(
                &changed,
                &identity(),
                pivot_params(),
                PivotLimits::default()
            )
            .is_err()
        );
    }
    let bytes = rsi().encode_checkpoint().unwrap();
    let changes: Vec<fn(&mut Value)> = vec![
        |p| p["state"]["cursor"]["next_open_at"] = json!(240),
        |p| p["state"]["previous_close"] = Value::Null,
        |p| p["state"]["smoothed"] = Value::Null,
        |p| p["state"]["seed_count"] = json!(0),
        |p| p["state"]["gain_sum"] = json!("1.00000000"),
        |p| p["state"]["quality"] = json!({"Unavailable": "Missing"}),
    ];
    for change in changes {
        let changed = edited(&bytes, change, true);
        assert!(RsiWilder::from_checkpoint(&changed, &identity(), rsi_params()).is_err());
    }
}

#[test]
fn wrong_definition_compute_version_params_source_snapshot_and_start_fail() {
    let pivot_bytes = pivot().encode_checkpoint().unwrap();
    let rsi_bytes = rsi().encode_checkpoint().unwrap();
    for (field, value) in [
        ("definition", json!("other")),
        ("compute_version", json!(2)),
    ] {
        let bytes = edited(&pivot_bytes, |p| p[field] = value.clone(), true);
        assert_eq!(
            PivotHighRay::from_checkpoint(
                &bytes,
                &identity(),
                pivot_params(),
                PivotLimits::default()
            ),
            Err(Error::IncompatibleCheckpoint)
        );
        let bytes = edited(&rsi_bytes, |p| p[field] = value, true);
        assert_eq!(
            RsiWilder::from_checkpoint(&bytes, &identity(), rsi_params()),
            Err(Error::IncompatibleCheckpoint)
        );
    }
    let mut identities = Vec::new();
    let mut other = identity();
    other.source.push('2');
    identities.push(other);
    let mut other = identity();
    other.snapshot.push('2');
    identities.push(other);
    let mut other = identity();
    other.canonical_start = 60;
    identities.push(other);
    let mut other = identity();
    other.timeframe = Timeframe::Fixed {
        seconds: 300,
        alignment_offset_seconds: 0,
    };
    identities.push(other);
    for other in identities {
        assert_eq!(
            PivotHighRay::from_checkpoint(
                &pivot_bytes,
                &other,
                pivot_params(),
                PivotLimits::default()
            ),
            Err(Error::IncompatibleCheckpoint)
        );
        assert_eq!(
            RsiWilder::from_checkpoint(&rsi_bytes, &other, rsi_params()),
            Err(Error::IncompatibleCheckpoint)
        );
    }
    assert_eq!(
        PivotHighRay::from_checkpoint(
            &pivot_bytes,
            &identity(),
            PivotParams::default(),
            PivotLimits::default()
        ),
        Err(Error::IncompatibleCheckpoint)
    );
    assert_eq!(
        RsiWilder::from_checkpoint(&rsi_bytes, &identity(), RsiParams::default()),
        Err(Error::IncompatibleCheckpoint)
    );
    assert!(RsiWilder::from_checkpoint(&pivot_bytes, &identity(), rsi_params()).is_err());
    assert!(
        PivotHighRay::from_checkpoint(
            &rsi_bytes,
            &identity(),
            pivot_params(),
            PivotLimits::default()
        )
        .is_err()
    );
}

#[test]
fn noncanonical_or_unknown_payload_fields_are_rejected_even_when_rehashed() {
    let bytes = pivot().encode_checkpoint().unwrap();
    let changed = edited(&bytes, |p| p["state"]["unexpected"] = json!(1), true);
    assert!(
        PivotHighRay::from_checkpoint(
            &changed,
            &identity(),
            pivot_params(),
            PivotLimits::default()
        )
        .is_err()
    );
    let changed = edited(
        &bytes,
        |p| p["state"]["active"][0]["price"] = json!("10"),
        true,
    );
    assert!(
        PivotHighRay::from_checkpoint(
            &changed,
            &identity(),
            pivot_params(),
            PivotLimits::default()
        )
        .is_err()
    );
}

#[test]
fn checkpoint_input_size_is_bounded_before_parsing() {
    let bytes = vec![b' '; setups_indicators::MAX_CHECKPOINT_BYTES + 1];
    assert_eq!(
        PivotHighRay::from_checkpoint(&bytes, &identity(), pivot_params(), PivotLimits::default()),
        Err(Error::CheckpointTooLarge)
    );
    assert_eq!(
        RsiWilder::from_checkpoint(&bytes, &identity(), rsi_params()),
        Err(Error::CheckpointTooLarge)
    );
}
