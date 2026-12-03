use super::*;
use serde_json::{Value, json};
use setups_domain::DetectorBar;

fn limits() -> FrozenInputCodecLimits {
    FrozenInputCodecLimits {
        max_encoded_bytes: 1_000_000,
        max_decoded_bytes: 1_000_000,
        max_record_bytes: 8192,
        max_records: 1000,
    }
}
fn sample() -> ResistanceStudyInput {
    ResistanceStudyInput {
        snapshot_hash: "exact-hlc-acquisition".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
        instruments: vec![ResistanceInstrumentInput {
            source: ResistanceSourceDescriptor {
                instrument: StudyInstrument {
                    exchange: "bybit".into(),
                    category: "linear".into(),
                    symbol: "BTCUSDT".into(),
                },
                instrument_id: 17,
                source: "canonical-1m".into(),
                canonical_start_unix: 0,
                through_unix: 180,
                observation_cutoff: 240,
                read_epoch: "source-generation-1".into(),
                read_revision: "42".into(),
            },
            bars: vec![
                ResistanceInputBar {
                    open_time_unix: 0,
                    high: "9007199254740993.00000002".into(),
                    low: "9007199254740993.00000000".into(),
                    close: "9007199254740993.00000001".into(),
                },
                ResistanceInputBar {
                    open_time_unix: 120,
                    high: "1.000000000000000003".into(),
                    low: "1.000000000000000000".into(),
                    close: "1.000000000000000002".into(),
                },
            ],
            candles: vec![OhlcCandle {
                open_time_unix: 180,
                open: 0.1,
                high: 0.4,
                low: -0.0,
                close: 0.3,
            }],
        }],
    }
}
fn encoded(input: &ResistanceStudyInput) -> (Vec<u8>, FrozenInputDigest) {
    let mut bytes = Vec::new();
    let digest = write_resistance_frozen_input(input, &mut bytes, &limits()).unwrap();
    (bytes, digest)
}
fn frame(value: &Value) -> Vec<u8> {
    // serde_json arbitrary-precision numbers serialize as private maps to CBOR.
    // Mutations must emit actual CBOR integers/floats, preserving map order.
    fn native(value: &Value) -> ciborium::value::Value {
        use ciborium::value::Value as Cbor;
        match value {
            Value::Null => Cbor::Null,
            Value::Bool(v) => Cbor::Bool(*v),
            Value::String(v) => Cbor::Text(v.clone()),
            Value::Number(v) => {
                if let Some(v) = v.as_i64() {
                    Cbor::Integer(v.into())
                } else if let Some(v) = v.as_u64() {
                    Cbor::Integer(v.into())
                } else {
                    Cbor::Float(v.as_f64().unwrap())
                }
            }
            Value::Array(values) => Cbor::Array(values.iter().map(native).collect()),
            Value::Object(values) => Cbor::Map(
                values
                    .iter()
                    .map(|(key, value)| (Cbor::Text(key.clone()), native(value)))
                    .collect(),
            ),
        }
    }
    let mut body = Vec::new();
    ciborium::ser::into_writer(&native(value), &mut body).unwrap();
    let mut result = (body.len() as u64).to_le_bytes().to_vec();
    result.extend(body);
    result
}
fn rewrite(bytes: &[u8], index: usize, edit: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut offset = 0;
    for _ in 0..index {
        let size = u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
        offset += 8 + size;
    }
    let size = u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
    let mut value: Value =
        ciborium::de::from_reader(&bytes[offset + 8..offset + 8 + size]).unwrap();
    edit(&mut value);
    let mut result = bytes[..offset].to_vec();
    result.extend(frame(&value));
    result.extend(&bytes[offset + 8 + size..]);
    result
}
fn rejects(mut bytes: &[u8]) {
    assert!(read_resistance_frozen_input(&mut bytes, &limits()).is_err());
}

#[test]
fn resistance_fixture_noop_preserves_actual_framed_bytes() {
    let (bytes, _) = encoded(&sample());
    for index in 0..7 {
        assert_eq!(rewrite(&bytes, index, |_| {}), bytes);
    }
}

#[test]
fn resistance_exact_decimal_roundtrip_preserves_origin_gaps_and_float_bits() {
    let input = sample();
    let (bytes, digest) = encoded(&input);
    let header_size = u64::from_le_bytes(bytes[..8].try_into().unwrap()) as usize;
    let header: Value = ciborium::de::from_reader(&bytes[8..8 + header_size]).unwrap();
    assert_eq!(header["Header"]["kind"], "resistance_hlc_1m");
    assert_eq!(header["Header"]["version"], 2);
    let (restored, actual_digest) =
        read_resistance_frozen_input(&mut bytes.as_slice(), &limits()).unwrap();
    assert_eq!(restored, input);
    assert_eq!(actual_digest, digest);
    assert_eq!(digest.encoded_bytes, bytes.len() as u64);
    assert_eq!(
        restored.instruments[0].bars[0].close,
        "9007199254740993.00000001"
    );
    assert_eq!(
        restored.instruments[0].bars[1].close,
        "1.000000000000000002"
    );
    assert_eq!(
        restored.instruments[0]
            .bars
            .iter()
            .map(|b| b.open_time_unix)
            .collect::<Vec<_>>(),
        [0, 120]
    );
    assert_eq!(
        restored.instruments[0].candles[0].low.to_bits(),
        (-0.0_f64).to_bits()
    );
    assert_eq!(
        restored.instruments[0].candles[0].open.to_bits(),
        0.1_f64.to_bits()
    );
    assert_eq!(encoded(&restored).0, bytes);
    assert!(resistance_snapshot_bytes(&restored) <= limits().max_decoded_bytes);
    assert!(read_frozen_input(&mut bytes.as_slice(), &limits()).is_err());
}

#[test]
fn resistance_digest_binds_wick_source_origin_and_guard_identity() {
    let input = sample();
    let (bytes, original) = encoded(&input);
    for (pointer, replacement) in [
        ("/Instrument/source/source", json!("other-canonical-source")),
        (
            "/Instrument/source/readEpoch",
            json!("next-source-generation"),
        ),
        ("/Instrument/source/readRevision", json!("43")),
        ("/Instrument/source/instrumentId", json!(18)),
    ] {
        let changed = rewrite(&bytes, 1, |v| {
            *v.pointer_mut(pointer).unwrap() = replacement
        });
        let (_, digest) = read_resistance_frozen_input(&mut changed.as_slice(), &limits()).unwrap();
        assert_ne!(digest.sha256, original.sha256);
    }
    let mut changed = input.clone();
    changed.instruments[0].bars[0].high = "9007199254740993.00000003".into();
    assert_ne!(encoded(&changed).1.sha256, original.sha256);
    changed = input.clone();
    changed.instruments[0].source.canonical_start_unix = 60;
    assert!(write_resistance_frozen_input(&changed, &mut Vec::new(), &limits()).is_err());
}

#[test]
fn resistance_multi_instrument_scope_rejects_duplicate_ids_and_pairs() {
    let mut input = sample();
    let mut other = input.instruments[0].clone();
    other.source.instrument_id = 18;
    other.source.instrument.symbol = "ALTUSDT".into();
    input.instruments.push(other);
    let (bytes, _) = encoded(&input);
    assert_eq!(
        read_resistance_frozen_input(&mut bytes.as_slice(), &limits())
            .unwrap()
            .0,
        input
    );
    rejects(&rewrite(&bytes, 6, |v| {
        v["Instrument"]["source"]["instrumentId"] = json!(17)
    }));
    rejects(&rewrite(&bytes, 6, |v| {
        v["Instrument"]["source"]["instrument"]["symbol"] = json!("BTCUSDT")
    }));
}

#[test]
fn resistance_malformed_source_origin_price_counts_and_order_are_rejected() {
    let (bytes, _) = encoded(&sample());
    for (pointer, replacement) in [
        ("/Instrument/source/source", json!("")),
        ("/Instrument/source/source", json!("x".repeat(129))),
        (
            "/Instrument/source/instrument/symbol",
            json!("bad\nidentity"),
        ),
        ("/Instrument/source/instrumentId", json!(0)),
        ("/Instrument/source/readEpoch", json!("")),
        ("/Instrument/source/readRevision", json!("-1")),
        (
            "/Instrument/source/readRevision",
            json!("9223372036854775808"),
        ),
        ("/Instrument/source/canonicalStartUnix", Value::Null),
        ("/Instrument/source/canonicalStartUnix", json!(1)),
        ("/Instrument/source/canonicalStartUnix", json!(-60)),
        ("/Instrument/source/canonicalStartUnix", json!(60)),
        ("/Instrument/source/throughUnix", json!(120)),
        ("/Instrument/source/observationCutoff", json!(120)),
        ("/Instrument/bar_count", json!(u64::MAX)),
        ("/Instrument/bar_count", json!(1)),
        ("/Instrument/candle_count", json!(0)),
    ] {
        rejects(&rewrite(&bytes, 1, |v| {
            *v.pointer_mut(pointer).unwrap() = replacement
        }));
    }
    for bad in [
        "NaN",
        "0",
        "-1",
        "+1",
        "1e-8",
        " 1",
        "1.",
        ".1",
        "1.0000000000000000001",
    ] {
        rejects(&rewrite(&bytes, 2, |v| v["Hlc"]["high"] = json!(bad)));
    }
    rejects(&rewrite(&bytes, 2, |v| {
        v["Hlc"]["high"] = json!("9007199254740993.00000000")
    }));
    rejects(&rewrite(&bytes, 2, |v| {
        v["Hlc"]["low"] = json!("9007199254740993.00000002")
    }));
    rejects(&rewrite(&bytes, 2, |v| {
        v["Hlc"]["high"] = json!("1".repeat(65))
    }));
    rejects(&rewrite(&bytes, 2, |v| v["Hlc"]["high"] = json!(1)));
    rejects(&rewrite(&bytes, 3, |v| v["Hlc"]["openTimeUnix"] = json!(0)));
    rejects(&rewrite(&bytes, 3, |v| {
        v["Hlc"]["openTimeUnix"] = json!(180)
    }));
    rejects(&rewrite(&bytes, 4, |v| {
        v["Candle"]["openTimeUnix"] = json!(240)
    }));
    let mut duplicate = sample();
    duplicate.instruments.push(duplicate.instruments[0].clone());
    assert!(write_resistance_frozen_input(&duplicate, &mut Vec::new(), &limits()).is_err());
    let mut tail_only = sample();
    tail_only.instruments[0].bars.remove(0);
    assert!(tail_only.validate().is_err());
}

#[test]
fn resistance_discriminator_and_frame_boundaries_fail_closed() {
    let (bytes, _) = encoded(&sample());
    rejects(&rewrite(&bytes, 0, |v| v["Header"]["version"] = json!(1)));
    rejects(&rewrite(&bytes, 0, |v| {
        v["Header"]["kind"] = json!("legacy_close_turnover")
    }));
    rejects(&rewrite(&bytes, 0, |v| {
        v["Header"].as_object_mut().unwrap().remove("kind");
    }));
    rejects(&rewrite(&bytes, 0, |v| {
        v["Header"]["instruments"] = json!(1001)
    }));
    rejects(&rewrite(&bytes, 0, |v| {
        v["Header"]["instruments"] = json!(2)
    }));
    rejects(&rewrite(&bytes, 0, |v| {
        v["Header"]["unexpected"] = json!(true)
    }));
    for size in [0_u64, 4097, u64::MAX] {
        rejects(&size.to_le_bytes());
    }
    for end in [0, 7, bytes.len() - 1] {
        rejects(&bytes[..end]);
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    rejects(&trailing);
    let mut trailing_record = bytes.clone();
    let size = u64::from_le_bytes(bytes[..8].try_into().unwrap()) as usize;
    trailing_record[..8].copy_from_slice(&((size + 1) as u64).to_le_bytes());
    trailing_record.insert(8 + size, 0);
    rejects(&trailing_record);
    let mut malformed_cbor = 9_u64.to_le_bytes().to_vec();
    malformed_cbor.extend([0x7b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
    rejects(&malformed_cbor);
}

#[test]
fn resistance_codec_limits_bound_stream_rows_and_retained_storage() {
    let input = sample();
    let (bytes, _) = encoded(&input);
    for constrained in [
        FrozenInputCodecLimits {
            max_record_bytes: 1,
            ..limits()
        },
        FrozenInputCodecLimits {
            max_records: 1,
            ..limits()
        },
        FrozenInputCodecLimits {
            max_encoded_bytes: bytes.len() as u64 - 1,
            ..limits()
        },
        FrozenInputCodecLimits {
            max_decoded_bytes: 1,
            ..limits()
        },
        FrozenInputCodecLimits {
            max_records: 0,
            ..limits()
        },
    ] {
        assert!(write_resistance_frozen_input(&input, &mut Vec::new(), &constrained).is_err());
        assert!(read_resistance_frozen_input(&mut bytes.as_slice(), &constrained).is_err());
    }
    let mut instrument_only_budget = limits();
    instrument_only_budget.max_decoded_bytes = std::mem::size_of::<ResistanceStudyInput>()
        + input.snapshot_hash.len()
        + input.captured_at.len()
        + std::mem::size_of::<ResistanceInstrumentInput>();
    assert!(read_resistance_frozen_input(&mut bytes.as_slice(), &instrument_only_budget).is_err());
    for _ in 0..16 {
        let (restored, _) = read_resistance_frozen_input(&mut bytes.as_slice(), &limits()).unwrap();
        assert_eq!(restored.instruments[0].bars.capacity(), 2);
        assert_eq!(
            restored.instruments[0].bars[0].close.capacity(),
            restored.instruments[0].bars[0].close.len()
        );
        drop(restored);
    }
}

#[test]
fn resistance_known_origin_empty_interval_and_empty_scope_roundtrip() {
    let mut input = sample();
    input.instruments[0].bars.clear();
    input.instruments[0].source.through_unix = 0;
    let (bytes, _) = encoded(&input);
    assert_eq!(
        read_resistance_frozen_input(&mut bytes.as_slice(), &limits())
            .unwrap()
            .0,
        input
    );
    // Known first data after the observation boundary is an empty unavailable
    // instrument, not a fabricated zero-origin/zero-price bootstrap.
    input.instruments[0].source.canonical_start_unix = 300;
    input.instruments[0].source.through_unix = 240;
    input.instruments[0].candles.clear();
    let (bytes, _) = encoded(&input);
    assert_eq!(
        read_resistance_frozen_input(&mut bytes.as_slice(), &limits())
            .unwrap()
            .0,
        input
    );
    input.instruments.clear();
    let (bytes, _) = encoded(&input);
    assert_eq!(
        read_resistance_frozen_input(&mut bytes.as_slice(), &limits())
            .unwrap()
            .0,
        input
    );
}

#[test]
fn legacy_v1_golden_remains_byte_identical_and_is_not_resistance_input() {
    let input = StudyInput {
        instruments: vec![InstrumentInput {
            instrument: StudyInstrument {
                exchange: "bybit".into(),
                category: "linear".into(),
                symbol: "BTCUSDT".into(),
            },
            detector_bars: vec![DetectorBar {
                open_time_unix: 0,
                close: "9007199254740993.00000001".into(),
                quote_turnover: "123.4500".into(),
            }],
            candles: vec![OhlcCandle {
                open_time_unix: 0,
                open: 0.1,
                high: 1.0,
                low: -0.0,
                close: 0.3,
            }],
        }],
        snapshot_hash: "legacy-acquisition".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
    };
    let mut bytes = Vec::new();
    let digest = write_frozen_input(&input, &mut bytes, &limits()).unwrap();
    let sha: String = digest.sha256.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(bytes.len(), 412);
    assert_eq!(
        sha,
        "a8c0200ab43beef38115dedeb97e2a315d53cc4956b0675c031dff49c8fe3c7b"
    );
    let (restored, actual) = read_frozen_input(&mut bytes.as_slice(), &limits()).unwrap();
    assert_eq!(actual, digest);
    assert_eq!(
        restored.instruments[0].detector_bars[0].close,
        input.instruments[0].detector_bars[0].close
    );
    assert_eq!(
        restored.instruments[0].candles[0].low.to_bits(),
        (-0.0_f64).to_bits()
    );
    let mut repeated = Vec::new();
    write_frozen_input(&restored, &mut repeated, &limits()).unwrap();
    assert_eq!(repeated, bytes);
    rejects(&bytes);
}
