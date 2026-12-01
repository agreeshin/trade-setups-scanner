use serde_json::{Value, json};
use setups_indicators::{
    CHECKPOINT_VERSION, Error, GapReason, Identity, PivotHighRay, PivotLimits, PivotParams,
    Quality, RsiInput, RsiParams, RsiWilder, Timeframe,
};
use sha2::{Digest, Sha256};

const DAY: i64 = 86_400;
// Independent UTC Unix-second fixtures, not computed by the core's calendar
// arithmetic: Nov 2023 through Jun 2024 (including leap February).
const MONTHS: [i64; 8] = [
    1_698_796_800,
    1_701_388_800,
    1_704_067_200,
    1_706_745_600,
    1_709_251_200,
    1_711_929_600,
    1_714_521_600,
    1_717_200_000,
];

fn identity(timeframe: Timeframe, canonical_start: i64) -> Identity {
    Identity {
        venue: "venue".into(),
        instrument: "BTC-USD".into(),
        source: "canonical-buckets-v1".into(),
        snapshot: "frozen-calendar".into(),
        timeframe,
        canonical_start,
    }
}

fn close(open_at: i64, close_at: i64, price: &str) -> RsiInput {
    RsiInput::Close {
        open_at,
        close_at,
        close: price.parse().unwrap(),
    }
}

fn gap(open_at: i64, close_at: i64) -> RsiInput {
    RsiInput::Gap {
        open_at,
        close_at,
        reason: GapReason::Incomplete,
    }
}

fn params() -> RsiParams {
    RsiParams { length: 2 }
}

fn rehashed(bytes: &[u8], change: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut envelope: Value = serde_json::from_slice(bytes).unwrap();
    let mut payload: Value = serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
    change(&mut payload);
    let payload = serde_json::to_string(&payload).unwrap();
    envelope["checksum"] = json!(<[u8; 32]>::from(Sha256::digest(payload.as_bytes())));
    envelope["payload"] = json!(payload);
    serde_json::to_vec(&envelope).unwrap()
}

#[test]
fn monday_week_crosses_year_and_accepts_pre_epoch_mondays_not_thursdays() {
    // Mon 2023-12-25, Mon 2024-01-01, Mon 2024-01-08, Mon 2024-01-15.
    let boundaries = [1_703_462_400, 1_704_067_200, 1_704_672_000, 1_705_276_800];
    let mut run =
        RsiWilder::new(identity(Timeframe::MONDAY_WEEK, boundaries[0]), params()).unwrap();
    for (index, pair) in boundaries.windows(2).enumerate() {
        assert_eq!(pair[1] - pair[0], 7 * DAY);
        let frame = run
            .step(close(pair[0], pair[1], ["2", "3", "4"][index]))
            .unwrap();
        assert_eq!((frame.anchor_at, frame.available_at), (pair[0], pair[1]));
        if index == 2 {
            assert_eq!(frame.value.unwrap().to_string(), "100.00000000");
        }
    }
    let mut before_epoch =
        RsiWilder::new(identity(Timeframe::MONDAY_WEEK, -3 * DAY), params()).unwrap();
    before_epoch.step(close(-3 * DAY, 4 * DAY, "2")).unwrap(); // Dec 29 -> Jan 5
    before_epoch.step(close(4 * DAY, 11 * DAY, "3")).unwrap();
    let bytes = before_epoch.encode_checkpoint().unwrap();
    assert_eq!(
        RsiWilder::from_checkpoint(&bytes, before_epoch.identity(), params()).unwrap(),
        before_epoch
    );
    // Unix epoch is Thursday, NOT a Monday week boundary.
    assert_eq!(
        RsiWilder::new(identity(Timeframe::MONDAY_WEEK, 0), params()),
        Err(Error::InvalidIdentity)
    );
    let before = run.encode_checkpoint().unwrap();
    assert_eq!(
        run.step(close(
            boundaries[3] + 3 * DAY,
            boundaries[3] + 10 * DAY,
            "2"
        )),
        Err(Error::InvalidTimestamp)
    );
    assert_eq!(run.encode_checkpoint().unwrap(), before);
    for input in [
        close(boundaries[1], boundaries[2], "2"),
        close(boundaries[2], boundaries[3], "2"),
        close(boundaries[3] + 7 * DAY, boundaries[3] + 14 * DAY, "2"),
    ] {
        assert!(matches!(run.step(input), Err(Error::NonContiguous { .. })));
        assert_eq!(run.encode_checkpoint().unwrap(), before);
    }
}

#[test]
fn utc_months_have_exact_28_29_30_31_day_and_year_transitions() {
    let fixtures = [
        // Jan -> Feb -> Mar, ordinary year 2023.
        ([1_672_531_200, 1_675_209_600, 1_677_628_800], [31, 28]),
        // Jan -> Feb -> Mar, leap year 2024.
        ([1_704_067_200, 1_706_745_600, 1_709_251_200], [31, 29]),
        // Mar -> Apr -> May (31 then 30).
        ([1_709_251_200, 1_711_929_600, 1_714_521_600], [31, 30]),
        // Dec 2024 -> Jan 2025 -> Feb 2025.
        ([1_733_011_200, 1_735_689_600, 1_738_368_000], [31, 31]),
        // Gregorian century rules: 1900 was not leap, 2000 was leap.
        ([-2_208_988_800, -2_206_310_400, -2_203_891_200], [31, 28]),
        ([946_684_800, 949_363_200, 951_868_800], [31, 29]),
        // Dec 1969 -> Jan 1970 -> Feb 1970, before/across Unix epoch.
        ([-2_678_400, 0, 2_678_400], [31, 31]),
    ];
    for (boundaries, lengths) in fixtures {
        let id = identity(Timeframe::UtcCalendarMonth, boundaries[0]);
        let mut run = RsiWilder::new(id.clone(), RsiParams { length: 1 }).unwrap();
        for (index, pair) in boundaries.windows(2).enumerate() {
            assert_eq!(pair[1] - pair[0], lengths[index] * DAY);
            let frame = run.step(close(pair[0], pair[1], "5")).unwrap();
            if index == 1 {
                assert_eq!(frame.value.unwrap().to_string(), "50.00000000");
            }
            let bytes = run.encode_checkpoint().unwrap();
            run = RsiWilder::from_checkpoint(&bytes, &id, RsiParams { length: 1 }).unwrap();
        }
        assert_eq!(run.cursor().next_open_at, boundaries[2]);
        assert_eq!(run.cursor().inputs, 2);
    }
}

#[test]
fn every_calendar_and_week_split_restarts_identically_including_gap_reset() {
    let weeks: Vec<_> = (0..8).map(|i| 1_703_462_400 + i * 7 * DAY).collect();
    for (timeframe, boundaries) in [
        (Timeframe::MONDAY_WEEK, weeks.as_slice()),
        (Timeframe::UtcCalendarMonth, MONTHS.as_slice()),
    ] {
        let id = identity(timeframe, boundaries[0]);
        let inputs: Vec<_> = boundaries
            .windows(2)
            .enumerate()
            .map(|(index, pair)| {
                if index == 3 {
                    gap(pair[0], pair[1])
                } else {
                    close(
                        pair[0],
                        pair[1],
                        ["10", "12", "11", "1", "9", "8", "10"][index],
                    )
                }
            })
            .collect();
        let mut reference = RsiWilder::new(id.clone(), params()).unwrap();
        let expected: Vec<_> = inputs
            .iter()
            .map(|&input| reference.step(input).unwrap())
            .collect();
        assert_eq!(expected[2].quality, Quality::Ready);
        assert_eq!(
            expected[3].quality,
            Quality::Unavailable(GapReason::Incomplete)
        );
        assert_eq!(
            expected[4].quality,
            Quality::Warmup {
                observed: 1,
                required: 3
            }
        );
        assert_eq!(expected[6].quality, Quality::Ready);
        for split in 0..=inputs.len() {
            let mut prefix = RsiWilder::new(id.clone(), params()).unwrap();
            let mut actual: Vec<_> = inputs[..split]
                .iter()
                .map(|&input| prefix.step(input).unwrap())
                .collect();
            let bytes = prefix.encode_checkpoint().unwrap();
            let mut resumed = RsiWilder::from_checkpoint(&bytes, &id, params()).unwrap();
            assert_eq!(resumed.encode_checkpoint().unwrap(), bytes);
            actual.extend(
                inputs[split..]
                    .iter()
                    .map(|&input| resumed.step(input).unwrap()),
            );
            assert_eq!(actual, expected, "timeframe={timeframe:?} split={split}");
            assert_eq!(resumed, reference);
            assert_eq!(resumed.encode_checkpoint(), reference.encode_checkpoint());
        }
    }
}

#[test]
fn malformed_month_intervals_missing_reversed_and_duplicate_input_do_not_mutate() {
    let id = identity(Timeframe::UtcCalendarMonth, MONTHS[2]); // Jan 2024
    let mut run = RsiWilder::new(id.clone(), params()).unwrap();
    let before = run.encode_checkpoint().unwrap();
    for input in [
        close(MONTHS[2], MONTHS[2] + 30 * DAY, "2"), // Jan is not 30 days
        close(MONTHS[2], MONTHS[4], "2"),            // cannot skip February
        close(MONTHS[2] + DAY, MONTHS[3] + DAY, "2"), // day 2
        close(MONTHS[2] + 3600, MONTHS[3] + 3600, "2"), // not midnight UTC
        close(MONTHS[2], MONTHS[3] + 1, "2"),        // wrong close second
        gap(MONTHS[2], MONTHS[2] + 30 * DAY),
    ] {
        assert_eq!(run.step(input), Err(Error::InvalidTimestamp));
        assert_eq!(run.encode_checkpoint().unwrap(), before);
    }
    run.step(close(MONTHS[2], MONTHS[3], "2")).unwrap();
    let before = run.encode_checkpoint().unwrap();
    // Leap February must include Feb 29, not stop after the 28th day.
    assert_eq!(
        run.step(close(MONTHS[3], MONTHS[3] + 28 * DAY, "2")),
        Err(Error::InvalidTimestamp)
    );
    for input in [
        close(MONTHS[2], MONTHS[3], "3"),
        close(MONTHS[1], MONTHS[2], "3"),
        close(MONTHS[4], MONTHS[5], "3"),
    ] {
        assert!(matches!(run.step(input), Err(Error::NonContiguous { .. })));
        assert_eq!(run.encode_checkpoint().unwrap(), before);
    }
    run.step(close(MONTHS[3], MONTHS[4], "3")).unwrap(); // retry at same cursor
    for start in [MONTHS[2] + DAY, MONTHS[2] + 1, i64::MAX, i64::MIN] {
        assert_eq!(
            RsiWilder::new(identity(Timeframe::UtcCalendarMonth, start), params()),
            Err(Error::InvalidIdentity)
        );
    }
}

#[test]
fn rehashed_week_and_month_checkpoint_cursor_count_must_still_match_exactly() {
    let weeks: Vec<_> = (0..5).map(|i| 1_703_462_400 + i * 7 * DAY).collect();
    for (timeframe, boundaries) in [
        (Timeframe::MONDAY_WEEK, weeks.as_slice()),
        (Timeframe::UtcCalendarMonth, MONTHS.as_slice()),
    ] {
        let id = identity(timeframe, boundaries[0]);
        let mut run = RsiWilder::new(id.clone(), params()).unwrap();
        for pair in boundaries.windows(2).take(3) {
            run.step(close(pair[0], pair[1], "5")).unwrap();
        }
        let bytes = run.encode_checkpoint().unwrap();
        for count in [0, 2, 4, u64::MAX] {
            let bad = rehashed(&bytes, |payload| {
                payload["state"]["cursor"]["inputs"] = json!(count)
            });
            assert_eq!(
                RsiWilder::from_checkpoint(&bad, &id, params()),
                Err(Error::InvalidCheckpoint)
            );
        }
        for timestamp in [boundaries[2], boundaries[3] + 1, boundaries[4]] {
            let bad = rehashed(&bytes, |payload| {
                payload["state"]["cursor"]["next_open_at"] = json!(timestamp)
            });
            assert_eq!(
                RsiWilder::from_checkpoint(&bad, &id, params()),
                Err(Error::InvalidCheckpoint)
            );
        }
        assert_eq!(run.encode_checkpoint().unwrap(), bytes);
    }
}

#[test]
fn typed_alignment_and_calendar_identity_are_serializable_and_checkpoint_incompatible() {
    assert_eq!(
        serde_json::to_value(Timeframe::MINUTE).unwrap(),
        json!({"kind": "fixed", "seconds": 60, "alignment_offset_seconds": 0})
    );
    assert_eq!(
        serde_json::to_value(Timeframe::MONDAY_WEEK).unwrap(),
        json!({"kind": "fixed", "seconds": 604800, "alignment_offset_seconds": 345600})
    );
    assert_eq!(
        serde_json::to_value(Timeframe::UtcCalendarMonth).unwrap(),
        json!({"kind": "utc_calendar_month"})
    );
    for timeframe in [
        Timeframe::MINUTE,
        Timeframe::MONDAY_WEEK,
        Timeframe::UtcCalendarMonth,
    ] {
        assert_eq!(
            serde_json::from_slice::<Timeframe>(&serde_json::to_vec(&timeframe).unwrap()).unwrap(),
            timeframe
        );
    }
    let id = identity(Timeframe::UtcCalendarMonth, MONTHS[2]);
    let run = RsiWilder::new(id.clone(), params()).unwrap();
    let bytes = run.encode_checkpoint().unwrap();
    let mut other = id.clone();
    other.timeframe = Timeframe::Fixed {
        seconds: 30 * 86_400,
        alignment_offset_seconds: MONTHS[2].rem_euclid(30 * DAY) as u32,
    };
    assert_eq!(
        RsiWilder::from_checkpoint(&bytes, &other, params()),
        Err(Error::IncompatibleCheckpoint)
    );
    let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(envelope["format_version"], json!(CHECKPOINT_VERSION));
    envelope["format_version"] = json!(1);
    assert_eq!(
        RsiWilder::from_checkpoint(&serde_json::to_vec(&envelope).unwrap(), &id, params()),
        Err(Error::IncompatibleCheckpoint)
    );

    // Different alignment is different computation identity even at empty state.
    let id = identity(Timeframe::MONDAY_WEEK, 4 * DAY);
    let run = RsiWilder::new(id.clone(), params()).unwrap();
    let bytes = run.encode_checkpoint().unwrap();
    let mut wrong = id.clone();
    wrong.timeframe = Timeframe::Fixed {
        seconds: 7 * 86_400,
        alignment_offset_seconds: 0,
    };
    assert_eq!(
        RsiWilder::from_checkpoint(&bytes, &wrong, params()),
        Err(Error::IncompatibleCheckpoint)
    );
    assert_eq!(
        RsiWilder::from_checkpoint(
            &rehashed(
                &bytes,
                |p| p["state"]["identity"]["timeframe"]["alignment_offset_seconds"] = json!(0)
            ),
            &id,
            params()
        ),
        Err(Error::IncompatibleCheckpoint)
    );
}

#[test]
fn all_chart_fixed_periods_and_explicit_offsets_validate_without_weakening_pivot_1m() {
    for seconds in [60, 120, 300, 600, 900, 1800, 3600, 7200, 14_400, 86_400] {
        let timeframe = Timeframe::Fixed {
            seconds,
            alignment_offset_seconds: 0,
        };
        let mut run = RsiWilder::new(identity(timeframe, 0), params()).unwrap();
        run.step(close(0, i64::from(seconds), "2")).unwrap();
    }
    let shifted = Timeframe::Fixed {
        seconds: 300,
        alignment_offset_seconds: 60,
    };
    let mut run = RsiWilder::new(identity(shifted, 60), params()).unwrap();
    run.step(close(60, 360, "2")).unwrap();
    let bytes = run.encode_checkpoint().unwrap();
    assert_eq!(run.step(close(360, 600, "3")), Err(Error::InvalidTimestamp));
    assert_eq!(run.encode_checkpoint().unwrap(), bytes);
    for timeframe in [
        Timeframe::Fixed {
            seconds: 0,
            alignment_offset_seconds: 0,
        },
        Timeframe::Fixed {
            seconds: 61,
            alignment_offset_seconds: 0,
        },
        Timeframe::Fixed {
            seconds: 300,
            alignment_offset_seconds: 300,
        },
        Timeframe::Fixed {
            seconds: 300,
            alignment_offset_seconds: 1,
        },
    ] {
        assert_eq!(
            RsiWilder::new(identity(timeframe, 0), params()),
            Err(Error::InvalidIdentity)
        );
    }
    for (timeframe, start) in [
        (Timeframe::MONDAY_WEEK, 4 * DAY),
        (Timeframe::UtcCalendarMonth, 0),
        (shifted, 60),
    ] {
        assert_eq!(
            PivotHighRay::new(
                identity(timeframe, start),
                PivotParams::default(),
                PivotLimits::default()
            ),
            Err(Error::InvalidIdentity)
        );
    }
}
