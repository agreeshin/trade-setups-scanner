use setups_indicators::{Divergence, DivergenceParams, Fixed, Identity, Timeframe};
use setups_replay::{
    ArrayOhlcSource, DivergenceRunOptions, OhlcBarDto, OhlcSource, ReplayRunError,
    RsiDivergenceEngine,
};

fn identity() -> Identity {
    Identity {
        venue: "x".into(),
        instrument: "spot:test".into(),
        source: "fixture".into(),
        snapshot: "version1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}

#[test]
fn rsi_divergence_engine_recovers_from_compatible_checkpoint_on_every_prefix() {
    let params = DivergenceParams::default();
    let source_bars = bars(80);
    for version in [1, 2] {
        let mut reference = RsiDivergenceEngine::new(version, &identity(), params).unwrap();
        let expected = source_bars
            .iter()
            .map(|bar| reference.step(bar).unwrap())
            .collect::<Vec<_>>();

        for split in 0..=source_bars.len() {
            let mut prefix = RsiDivergenceEngine::new(version, &identity(), params).unwrap();
            for bar in &source_bars[..split] {
                prefix.step(bar).unwrap();
            }
            let checkpoint = prefix.encode_checkpoint().unwrap();
            let mut resumed =
                RsiDivergenceEngine::from_checkpoint(version, &checkpoint, &identity(), params)
                    .unwrap();
            assert!(
                RsiDivergenceEngine::from_checkpoint(3 - version, &checkpoint, &identity(), params)
                    .is_err()
            );
            for (index, bar) in source_bars.iter().enumerate().skip(split) {
                assert_eq!(resumed.step(bar).unwrap(), expected[index]);
            }
        }
    }
}

#[test]
fn rsi_divergence_engine_rejects_missing_or_non_closed_real_ohlc() {
    let params = DivergenceParams::default();
    let mut engine = RsiDivergenceEngine::new(1, &identity(), params).unwrap();
    let mut bad = bars(1);
    bad[0].high = Fixed::ZERO;
    assert!(matches!(
        engine.step(&bad[0]),
        Err(ReplayRunError::Indicator(
            setups_indicators::Error::InvalidPrice
        ))
    ));
    let mut non_closed = bars(1);
    non_closed[0].close_time_unix += 1;
    let mut engine = RsiDivergenceEngine::new(1, &identity(), params).unwrap();
    assert!(matches!(
        engine.step(&non_closed[0]),
        Err(ReplayRunError::Indicator(
            setups_indicators::Error::InvalidTimestamp
        ))
    ));
}

fn fixed(units: i128) -> Fixed {
    Fixed::from_units(units).unwrap()
}

fn bars(count: usize) -> Vec<OhlcBarDto> {
    (0..count)
        .map(|index| {
            let base = 100 + (index % 11) as i128;
            OhlcBarDto {
                open_time_unix: index as i64 * 60,
                close_time_unix: (index as i64 + 1) * 60,
                high: fixed((base + 3) * Fixed::SCALE),
                low: fixed((base - 3) * Fixed::SCALE),
                close: fixed(base * Fixed::SCALE),
            }
        })
        .collect()
}

#[tokio::test]
async fn divergence_replay_matches_core_on_real_closed_ohlc() {
    let params = DivergenceParams::default();
    let source_bars = bars(240);
    let source = ArrayOhlcSource::new(source_bars.clone());
    let result = setups_replay::divergence_replay_run(
        &source,
        DivergenceRunOptions {
            version: 1,
            identity: &identity(),
            params,
            from_unix: 0,
            to_unix: 240 * 60,
            warmup_unix: Some(0),
            cancel: None,
        },
    )
    .await
    .unwrap();

    let mut core = Divergence::new(identity(), params).unwrap();
    let mut shared_engine = RsiDivergenceEngine::new(1, &identity(), params).unwrap();
    let mut expected = Vec::with_capacity(source_bars.len());
    for bar in &source_bars {
        let frame = core
            .step(
                bar.open_time_unix,
                bar.close_time_unix,
                Some((bar.high, bar.low, bar.close)),
            )
            .unwrap();
        let engine_frame = shared_engine.step(bar).unwrap();
        assert_eq!(engine_frame, frame);
        expected.push(frame);
    }

    assert_eq!(result.frames, expected);
    assert_eq!(result.last_processed_unix, Some(239 * 60));
    assert!(!result.cancelled);
}

#[tokio::test]
async fn divergence_replay_reads_paginated_real_ohlc_once() {
    let source_bars = bars(12);
    let source = ArrayOhlcSource::new(source_bars.clone());
    let first = source
        .read(&setups_replay::OhlcSourceQuery {
            from_unix: 0,
            to_unix: 12 * 60,
            after_unix: None,
            limit: Some(10),
        })
        .await;
    first.as_ref().unwrap();
    let first = first.unwrap();
    assert_eq!(first.bars.len(), 10);
    assert_eq!(first.next_cursor_unix, Some(9 * 60));
    let result = setups_replay::divergence_replay_run(
        &source,
        DivergenceRunOptions {
            identity: &identity(),
            params: DivergenceParams::default(),
            version: 2,
            from_unix: 0,
            to_unix: 12 * 60,
            warmup_unix: Some(0),
            cancel: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(result.frames.len(), source_bars.len());
    assert_eq!(result.last_processed_unix, Some(11 * 60));
    assert!(!result.cancelled);
}

#[tokio::test]
async fn divergence_replay_rejects_non_minute_boundary() {
    let source = ArrayOhlcSource::new(bars(1));
    let error = setups_replay::divergence_replay_run(
        &source,
        DivergenceRunOptions {
            identity: &identity(),
            params: DivergenceParams::default(),
            version: 2,
            from_unix: 1,
            to_unix: 60,
            warmup_unix: Some(0),
            cancel: None,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ReplayRunError::InvalidRange));
}

#[tokio::test]
async fn divergence_replay_rejects_backward_warmup() {
    let source = ArrayOhlcSource::new(bars(1));
    let error = setups_replay::divergence_replay_run(
        &source,
        DivergenceRunOptions {
            identity: &identity(),
            params: DivergenceParams::default(),
            version: 2,
            from_unix: 0,
            to_unix: 60,
            warmup_unix: Some(60),
            cancel: None,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ReplayRunError::InvalidRange));
}
