use setups_indicators::{DivergenceParams, DivergenceSweep, Fixed, Identity, Timeframe};
use setups_replay::{OhlcBarDto, RsiDivergenceEngine};
use std::time::Instant;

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

fn fixed(units: i128) -> Fixed {
    Fixed::from_units(units).unwrap()
}

fn bars(count: usize) -> Vec<OhlcBarDto> {
    (0..count)
        .map(|index| {
            let base = 100 + (index % 17) as i128;
            OhlcBarDto {
                open_time_unix: index as i64 * 60,
                close_time_unix: (index as i64 + 1) * 60,
                high: fixed((base + 4) * Fixed::SCALE),
                low: fixed((base - 4) * Fixed::SCALE),
                close: fixed(base * Fixed::SCALE),
            }
        })
        .collect()
}

#[test]
fn rsi_divergence_min_sweep_measures_engine_throughput() {
    let source = bars(100_000);
    let variants = [
        DivergenceParams::default(),
        DivergenceParams {
            min_multiplicity: 1,
            ..DivergenceParams::default()
        },
        DivergenceParams {
            min_multiplicity: 3,
            ..DivergenceParams::default()
        },
    ];
    let started = Instant::now();
    let mut outputs = Vec::with_capacity(variants.len());
    for params in variants {
        let mut engine = RsiDivergenceEngine::new(1, &identity(), params).unwrap();
        let mut frames = Vec::with_capacity(source.len());
        for bar in &source {
            frames.push(engine.step(bar).unwrap());
        }
        outputs.push(frames);
    }
    let elapsed = started.elapsed();
    let total_bars = variants.len() * source.len();
    let throughput_bars_per_second = total_bars as f64 / elapsed.as_secs_f64().max(f64::EPSILON);
    assert_eq!(outputs.len(), 3);
    assert!(outputs.iter().all(|frames| frames.len() == source.len()));
    let mut sweep = DivergenceSweep::new(
        identity(),
        variants[0],
        variants.map(|p| p.min_multiplicity),
    )
    .unwrap();
    let shared_started = Instant::now();
    for (i, b) in source.iter().enumerate() {
        let mut j = 0;
        sweep
            .step(
                b.open_time_unix,
                b.close_time_unix,
                Some((b.high, b.low, b.close)),
                |n, f| {
                    assert_eq!(n, variants[j].min_multiplicity);
                    assert_eq!(f, outputs[j][i]);
                    j += 1;
                },
            )
            .unwrap();
        assert_eq!(j, 3);
    }
    eprintln!(
        "100000 synthetic closed bars, 3 thresholds: independent {:.3}s ({throughput_bars_per_second:.0} frames/s), shared {:.3}s (including parity checks)",
        elapsed.as_secs_f64(),
        shared_started.elapsed().as_secs_f64()
    );
}

#[test]
fn wave_divergence_v2_measures_three_thresholds_without_retaining_frames() {
    let source = bars(100_000);
    let start = Instant::now();
    let mut processed = 0;
    for min_multiplicity in [1, 2, 3] {
        let params = DivergenceParams { min_multiplicity, ..DivergenceParams::default() };
        let mut engine = RsiDivergenceEngine::new(2, &identity(), params).unwrap();
        for bar in &source {
            std::hint::black_box(engine.step(bar).unwrap());
            processed += 1;
        }
    }
    assert_eq!(processed, 300_000);
    eprintln!("v2: 100000 synthetic closed bars x 3 independent thresholds, {:.3}s", start.elapsed().as_secs_f64());
}
