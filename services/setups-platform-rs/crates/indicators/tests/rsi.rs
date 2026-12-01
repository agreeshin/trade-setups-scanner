use setups_indicators::{
    Error, Fixed, GapReason, Identity, MAX_WINDOW, Quality, RsiInput, RsiParams, RsiWilder,
    Timeframe,
};
use std::str::FromStr;

fn identity(timeframe: u32) -> Identity {
    Identity {
        venue: "venue".into(),
        instrument: "BTC-USD".into(),
        source: "canonical-buckets-v1".into(),
        snapshot: "frozen-1".into(),
        timeframe: Timeframe::Fixed {
            seconds: timeframe,
            alignment_offset_seconds: 0,
        },
        canonical_start: 0,
    }
}

fn close(index: i64, timeframe: u32, price: &str) -> RsiInput {
    let tf = i64::from(timeframe);
    RsiInput::Close {
        open_at: index * tf,
        close_at: (index + 1) * tf,
        close: price.parse().unwrap(),
    }
}

fn gap(index: i64, timeframe: u32, reason: GapReason) -> RsiInput {
    let tf = i64::from(timeframe);
    RsiInput::Gap {
        open_at: index * tf,
        close_at: (index + 1) * tf,
        reason,
    }
}

fn wilder_prices() -> Vec<&'static str> {
    "44.34 44.09 44.15 43.61 44.33 44.83 45.10 45.42 45.84 46.08 45.89 46.03 45.61 46.28 46.28 46.00 46.03 46.41 46.22 45.64 46.21 46.25 45.71 46.45 45.78 45.35 44.03 44.18 44.22 44.57 43.42 42.66 43.13".split_whitespace().collect()
}

#[test]
fn known_wilder_vector_matches_independent_decimal_half_even_oracle() {
    // Oracle: Python Decimal, seed average quantized to 1e-8; each Wilder
    // average ((n-1)*old + delta)/n quantized half-even; 100*g/(g+l)
    // quantized half-even. No f64/rounded chart readings are used.
    let expected = [
        "70.46413515",
        "66.24961889",
        "66.48094103",
        "69.34685190",
        "66.29471170",
        "57.91501925",
        "62.88071686",
        "63.20878713",
        "56.01158400",
        "62.33992917",
        "54.67097183",
        "50.38681481",
        "40.01942387",
        "41.49263552",
        "41.90243015",
        "45.49949655",
        "37.32277819",
        "33.09048265",
        "37.78877117",
    ];
    let mut run = RsiWilder::new(identity(60), RsiParams::default()).unwrap();
    assert_eq!(RsiParams::default().length, 14);
    let mut actual = Vec::new();
    for (i, price) in wilder_prices().into_iter().enumerate() {
        let frame = run.step(close(i as i64, 60, price)).unwrap();
        assert_eq!(
            (frame.anchor_at, frame.available_at),
            (i as i64 * 60, (i as i64 + 1) * 60)
        );
        if i < 14 {
            assert_eq!(frame.value, None);
            assert_eq!(
                frame.quality,
                Quality::Warmup {
                    observed: i as u32 + 1,
                    required: 15
                }
            );
        } else {
            assert_eq!(frame.quality, Quality::Ready);
            actual.push(frame.value.unwrap().to_string());
        }
    }
    assert_eq!(actual, expected);
}

#[test]
fn flat_all_up_all_down_and_length_one_have_exact_values() {
    for (prices, expected) in [
        (vec!["3"; 30], "50.00000000"),
        (vec!["1", "2", "3", "4", "5", "6"], "100.00000000"),
        (vec!["6", "5", "4", "3", "2", "1"], "0.00000000"),
    ] {
        for length in [1, 3] {
            let mut run = RsiWilder::new(identity(300), RsiParams { length }).unwrap();
            for (i, price) in prices.iter().enumerate() {
                let frame = run.step(close(i as i64, 300, price)).unwrap();
                if i >= length as usize {
                    assert_eq!(frame.value.unwrap().to_string(), expected);
                } else {
                    assert_eq!(frame.value, None);
                }
            }
        }
    }
    let mut run = RsiWilder::new(identity(60), RsiParams { length: 1 }).unwrap();
    for (i, (price, expected)) in [
        ("2", None),
        ("3", Some("100.00000000")),
        ("1", Some("0.00000000")),
        ("1", Some("50.00000000")),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            run.step(close(i as i64, 60, price))
                .unwrap()
                .value
                .map(|n| n.to_string())
                .as_deref(),
            expected
        );
    }
}

#[test]
fn seed_smoothing_and_output_divisions_use_round_half_even() {
    // Seed gains 3 atoms / 2 rounds to 2 (tie odd -> even); seed losses
    // 1 atom / 2 rounds to 0 (tie even -> even): the first RSI is 100.
    let mut run = RsiWilder::new(identity(60), RsiParams { length: 2 }).unwrap();
    for (i, price) in ["1.00000000", "1.00000003", "1.00000002"]
        .into_iter()
        .enumerate()
    {
        run.step(close(i as i64, 60, price)).unwrap();
    }
    let encoded: serde_json::Value =
        serde_json::from_slice(&run.encode_checkpoint().unwrap()).unwrap();
    let payload: serde_json::Value =
        serde_json::from_str(encoded["payload"].as_str().unwrap()).unwrap();
    assert_eq!(
        payload["state"]["smoothed"],
        serde_json::json!(["0.00000002", "0.00000000"])
    );
    assert_eq!(
        run.step(close(3, 60, "1.00000001"))
            .unwrap()
            .value
            .unwrap()
            .to_string(),
        "100.00000000"
    );

    // Exact 1:2 gains/losses => 33.33333333 in the public fixed representation.
    let mut run = RsiWilder::new(identity(60), RsiParams { length: 2 }).unwrap();
    for (i, price) in ["4", "6", "2"].into_iter().enumerate() {
        let frame = run.step(close(i as i64, 60, price)).unwrap();
        if i == 2 {
            assert_eq!(frame.value.unwrap().units(), 3_333_333_333);
        }
    }
}

#[test]
fn explicit_missing_or_incomplete_bucket_resets_and_does_not_carry_value() {
    for reason in [
        GapReason::Missing,
        GapReason::Incomplete,
        GapReason::SourceUnavailable,
    ] {
        let mut run = RsiWilder::new(identity(3600), RsiParams { length: 2 }).unwrap();
        for (i, price) in ["1", "2", "3"].into_iter().enumerate() {
            run.step(close(i as i64, 3600, price)).unwrap();
        }
        assert_eq!(run.quality(), Quality::Ready);
        let frame = run.step(gap(3, 3600, reason)).unwrap();
        assert_eq!(frame.value, None);
        assert_eq!(frame.quality, Quality::Unavailable(reason));
        let bytes = run.encode_checkpoint().unwrap();
        run = RsiWilder::from_checkpoint(&bytes, &identity(3600), RsiParams { length: 2 }).unwrap();
        for (i, price) in ["6", "5", "4"].into_iter().enumerate() {
            let frame = run.step(close(i as i64 + 4, 3600, price)).unwrap();
            if i < 2 {
                assert_eq!(frame.value, None);
                assert_eq!(
                    frame.quality,
                    Quality::Warmup {
                        observed: i as u32 + 1,
                        required: 3
                    }
                );
            } else {
                assert_eq!(frame.value.unwrap().to_string(), "0.00000000");
            }
        }
    }
}

#[test]
fn every_split_serialized_restart_including_warmup_ready_and_gap_is_exact() {
    for timeframe in [60, 300, 3600] {
        let mut inputs: Vec<_> = wilder_prices()
            .iter()
            .enumerate()
            .map(|(i, price)| close(i as i64, timeframe, price))
            .collect();
        inputs[17] = gap(17, timeframe, GapReason::Incomplete);
        let params = RsiParams { length: 5 };
        let mut reference = RsiWilder::new(identity(timeframe), params).unwrap();
        let expected: Vec<_> = inputs
            .iter()
            .map(|&input| reference.step(input).unwrap())
            .collect();
        for split in 0..=inputs.len() {
            let mut prefix = RsiWilder::new(identity(timeframe), params).unwrap();
            let mut actual: Vec<_> = inputs[..split]
                .iter()
                .map(|&input| prefix.step(input).unwrap())
                .collect();
            let bytes = prefix.encode_checkpoint().unwrap();
            let mut restored =
                RsiWilder::from_checkpoint(&bytes, &identity(timeframe), params).unwrap();
            assert_eq!(restored.encode_checkpoint().unwrap(), bytes);
            actual.extend(
                inputs[split..]
                    .iter()
                    .map(|&input| restored.step(input).unwrap()),
            );
            assert_eq!(actual, expected, "timeframe={timeframe} split={split}");
            assert_eq!(restored, reference);
            assert_eq!(restored.encode_checkpoint(), reference.encode_checkpoint());
        }
    }
}

#[test]
fn invalid_inputs_and_checked_i128_overflow_leave_state_unchanged() {
    let params = RsiParams { length: 2 };
    let mut run = RsiWilder::new(identity(300), params).unwrap();
    run.step(close(0, 300, "2")).unwrap();
    for input in [
        close(0, 300, "3"),
        close(2, 300, "3"),
        close(-1, 300, "3"),
        close(1, 300, "0"),
        RsiInput::Close {
            open_at: 301,
            close_at: 600,
            close: "3".parse().unwrap(),
        },
        gap(2, 300, GapReason::Missing),
    ] {
        let before = run.encode_checkpoint().unwrap();
        assert!(run.step(input).is_err());
        assert_eq!(run.encode_checkpoint().unwrap(), before);
    }
    let mut fresh = RsiWilder::new(identity(300), params).unwrap();
    assert!(fresh.step(close(1, 300, "3")).is_err());
    let maximum = Fixed::from_units(i128::MAX).unwrap();
    let near_zero = Fixed::from_units(1).unwrap();
    // Second seed change would overflow the retained sum.
    let mut run = RsiWilder::new(identity(60), RsiParams { length: 3 }).unwrap();
    for (i, price) in [near_zero, maximum, near_zero].into_iter().enumerate() {
        run.step(RsiInput::Close {
            open_at: i as i64 * 60,
            close_at: (i as i64 + 1) * 60,
            close: price,
        })
        .unwrap();
    }
    let before = run.encode_checkpoint().unwrap();
    assert_eq!(
        run.step(RsiInput::Close {
            open_at: 180,
            close_at: 240,
            close: maximum
        }),
        Err(Error::ArithmeticOverflow)
    );
    assert_eq!(run.encode_checkpoint().unwrap(), before);
    // The final RSI multiplication is checked too, not wrapping or f64.
    let mut run = RsiWilder::new(identity(60), params).unwrap();
    for (i, price) in [near_zero, maximum].into_iter().enumerate() {
        run.step(RsiInput::Close {
            open_at: i as i64 * 60,
            close_at: (i as i64 + 1) * 60,
            close: price,
        })
        .unwrap();
    }
    let before = run.encode_checkpoint().unwrap();
    assert_eq!(
        run.step(RsiInput::Close {
            open_at: 120,
            close_at: 180,
            close: near_zero
        }),
        Err(Error::ArithmeticOverflow)
    );
    assert_eq!(run.encode_checkpoint().unwrap(), before);
}

#[test]
fn exact_string_serialization_never_passes_through_float() {
    for text in [
        "0",
        "0.00000001",
        "70.12345678",
        "9007199254740993.12345678",
    ] {
        let value = Fixed::from_str(text).unwrap();
        let bytes = serde_json::to_vec(&value).unwrap();
        assert_eq!(serde_json::from_slice::<Fixed>(&bytes).unwrap(), value);
        assert_eq!(
            serde_json::from_value::<Fixed>(serde_json::Value::String(value.to_string())).unwrap(),
            value
        );
        assert_eq!(value.to_string().parse::<Fixed>().unwrap(), value);
        assert_eq!(bytes, format!("\"{value}\"").into_bytes());
    }
    let maximum = Fixed::from_units(i128::MAX).unwrap();
    assert_eq!(maximum.to_string().parse::<Fixed>().unwrap(), maximum);
    for text in [
        "",
        "-1",
        "+1",
        ".1",
        "1.",
        "1e8",
        "NaN",
        "1.000000001",
        " 1",
        "1.2.3",
    ] {
        assert!(text.parse::<Fixed>().is_err(), "{text}");
    }
    assert!(serde_json::from_str::<Fixed>("70.1").is_err());
    assert!(Fixed::from_units(-1).is_err());
}

#[test]
fn params_and_timeframe_are_validated_and_rsi_state_remains_constant_size() {
    for length in [0, MAX_WINDOW + 1, u32::MAX] {
        assert_eq!(
            RsiWilder::new(identity(60), RsiParams { length }),
            Err(Error::InvalidParams)
        );
    }
    for timeframe in [0, 1, 59, 61] {
        assert_eq!(
            RsiWilder::new(identity(timeframe), RsiParams::default()),
            Err(Error::InvalidIdentity)
        );
    }
    let mut run = RsiWilder::new(identity(60), RsiParams::default()).unwrap();
    for index in 0..20_000 {
        run.step(close(index, 60, if index % 2 == 0 { "4" } else { "5" }))
            .unwrap();
    }
    assert!(run.encode_checkpoint().unwrap().len() < 1500);
    let run = RsiWilder::new(identity(60), RsiParams { length: MAX_WINDOW }).unwrap();
    assert!(run.encode_checkpoint().unwrap().len() < 1500);
}
