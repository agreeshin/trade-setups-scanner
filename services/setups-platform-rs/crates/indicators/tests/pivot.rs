use setups_indicators::{Bar, Pivot, Run, SnapshotCache};

type PivotValue = (i64, i64, u64);
type FrameValue = (i64, bool, Option<PivotValue>, Option<PivotValue>);

fn pivot_value(pivot: &Option<Pivot>) -> Option<PivotValue> {
    pivot
        .as_ref()
        .map(|p| (p.anchor_at, p.available_at, p.price))
}

fn bars(highs: &[u64]) -> Vec<Bar> {
    highs
        .iter()
        .enumerate()
        .map(|(i, &high)| Bar {
            at: (i as i64 + 1) * 60,
            high,
            close: 1,
        })
        .collect()
}

fn advance(run: &mut Run, input: &[Bar]) -> Vec<FrameValue> {
    input
        .iter()
        .map(|bar| {
            let frame = run
                .step(Bar {
                    at: bar.at,
                    high: bar.high,
                    close: bar.close,
                })
                .unwrap();
            (
                frame.at,
                frame.ready,
                pivot_value(&frame.confirmed),
                pivot_value(&frame.active),
            )
        })
        .collect()
}

#[test]
fn confirmation_waits_for_the_entire_right_window() {
    let input = bars(&[2, 4, 9, 5, 3, 2]);
    let frames = advance(&mut Run::new(2, 2).unwrap(), &input);
    assert!(
        frames[..4]
            .iter()
            .all(|frame| !frame.1 && frame.2.is_none() && frame.3.is_none())
    );
    assert_eq!(
        frames[4],
        (300, true, Some((180, 300, 9)), Some((180, 300, 9)))
    );
    assert_eq!(frames[5], (360, true, None, Some((180, 300, 9))));
}

#[test]
fn strict_pivots_reject_equal_highs_on_either_side() {
    for highs in [
        vec![2, 9, 9, 4, 3],
        vec![2, 4, 9, 9, 3],
        vec![9, 4, 9, 4, 3],
        vec![2, 4, 9, 4, 9],
        vec![9, 9, 9, 9, 9],
    ] {
        let frames = advance(&mut Run::new(2, 2).unwrap(), &bars(&highs));
        assert!(
            frames
                .iter()
                .all(|frame| frame.2.is_none() && frame.3.is_none()),
            "plateau {highs:?}"
        );
        assert!(frames.last().unwrap().1);
    }
}

#[test]
fn a_wick_or_equal_close_does_not_break_but_a_strictly_higher_close_does() {
    let mut input = bars(&[2, 10, 3, 12, 13, 14, 15]);
    input[3].close = 9;
    input[4].close = 10;
    input[5].close = 11;
    let frames = advance(&mut Run::new(1, 1).unwrap(), &input);
    assert_eq!(frames[2].2, Some((120, 180, 10)));
    assert_eq!(frames[3].3, Some((120, 180, 10)));
    assert_eq!(frames[4].3, Some((120, 180, 10)));
    assert_eq!(frames[5].3, None);
    assert_eq!(frames[6].3, None);
}

#[test]
fn a_new_confirmation_replaces_the_active_pivot() {
    let frames = advance(&mut Run::new(1, 1).unwrap(), &bars(&[2, 10, 3, 8, 2]));
    assert_eq!(frames[2].3, Some((120, 180, 10)));
    assert_eq!(frames[4].2, Some((240, 300, 8)));
    assert_eq!(frames[4].3, Some((240, 300, 8)));
}

#[test]
fn every_split_and_chunk_partition_preserves_frames_and_terminal_state() {
    let mut input = bars(&[2, 8, 3, 8, 8, 2, 10, 11, 3]);
    input[7].close = 11;
    for (left, right) in [(1, 1), (1, 2), (2, 1), (2, 2)] {
        let mut reference = Run::new(left, right).unwrap();
        let expected = advance(&mut reference, &input);
        for split in 0..=input.len() {
            let mut prefix = Run::new(left, right).unwrap();
            let mut actual = advance(&mut prefix, &input[..split]);
            let mut resumed = prefix.clone();
            actual.extend(advance(&mut resumed, &input[split..]));
            assert_eq!(
                actual, expected,
                "split={split}, left={left}, right={right}"
            );
            assert!(resumed == reference);
        }
        for boundaries in 0usize..(1 << (input.len() - 1)) {
            let mut run = Run::new(left, right).unwrap();
            let mut actual = Vec::new();
            let mut start = 0;
            for end in 1..=input.len() {
                if end == input.len() || boundaries & (1 << (end - 1)) != 0 {
                    run = run.clone();
                    actual.extend(advance(&mut run, &input[start..end]));
                    start = end;
                }
            }
            assert_eq!(
                actual, expected,
                "chunks={boundaries}, left={left}, right={right}"
            );
            assert!(run == reference);
        }
    }
}

#[test]
fn overlapping_and_backward_replay_ranges_reuse_only_the_computed_prefix() {
    let input = bars(&[2, 8, 3, 8, 8, 2, 10, 4, 3]);
    let expected = advance(&mut Run::new(2, 2).unwrap(), &input);
    let mut cache = SnapshotCache::new(&input, 2, 2).unwrap();
    assert_eq!(cache.computed(), 0);
    let mut computed = 0;
    for range in [0..0, 2..5, 0..3, 4..7, 2..6, 7..9, 0..9, 1..2, 9..9] {
        let actual: Vec<_> = cache
            .range(range.clone())
            .unwrap()
            .iter()
            .map(|frame| {
                (
                    frame.at,
                    frame.ready,
                    pivot_value(&frame.confirmed),
                    pivot_value(&frame.active),
                )
            })
            .collect();
        assert_eq!(actual, expected[range.clone()]);
        computed = computed.max(range.end);
        assert_eq!(cache.computed(), computed);
    }
    assert!(cache.range(0..input.len() + 1).is_err());
    assert_eq!(cache.computed(), computed);
    let reversed = std::ops::Range { start: 5, end: 4 };
    assert!(cache.range(reversed).is_err());
    assert_eq!(cache.computed(), computed);
}

#[test]
fn rejected_bars_leave_state_and_the_next_valid_result_unchanged() {
    let mut run = Run::new(1, 1).unwrap();
    advance(&mut run, &bars(&[2, 10, 3]));
    for invalid in [
        Bar {
            at: 180,
            high: 4,
            close: 1,
        },
        Bar {
            at: 120,
            high: 4,
            close: 1,
        },
        Bar {
            at: 300,
            high: 4,
            close: 1,
        },
        Bar {
            at: 241,
            high: 4,
            close: 1,
        },
        Bar {
            at: 240,
            high: 0,
            close: 1,
        },
        Bar {
            at: 240,
            high: 4,
            close: 0,
        },
        Bar {
            at: 240,
            high: 4,
            close: 5,
        },
    ] {
        let before = run.clone();
        assert!(run.step(invalid).is_err());
        assert!(run == before, "rejection mutated the run");
        let mut control = before;
        let mut after = run.clone();
        let valid = [Bar {
            at: 240,
            high: 11,
            close: 11,
        }];
        assert_eq!(advance(&mut after, &valid), advance(&mut control, &valid));
        assert!(after == control);
    }
    let mut fresh = Run::new(1, 1).unwrap();
    let before = fresh.clone();
    assert!(
        fresh
            .step(Bar {
                at: 61,
                high: 2,
                close: 1
            })
            .is_err()
    );
    assert!(fresh == before);
}
