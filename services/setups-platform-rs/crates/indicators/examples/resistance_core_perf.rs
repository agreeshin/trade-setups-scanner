//! Bounded synthetic full-prefix measurement, not a market-data or strategy SLO.
//! Two interleaved cores compare every frame; only the second resumes. Inputs
//! and output frames are streamed, never retained as a historical collection.
use setups_indicators::{
    Fixed, Identity, ResistanceCore, ResistanceHlc, ResistanceLimits, ResistanceParams, Timeframe,
};
use std::{
    error::Error,
    fs,
    time::{Duration, Instant},
};

const DEFAULT_MINUTES: i64 = 262_144;
const ANCHOR: i64 = 720;
const SEED: u64 = 17;

fn price(cents: i64) -> Fixed {
    Fixed::from_units(i128::from(cents) * (Fixed::SCALE / 100)).expect("bounded positive price")
}

// synthetic-regimes-v1: exact integer 12-day regime, daily triangular wave,
// deterministic small jitter/spread, and one isolated old high at minute 720.
fn input(index: i64) -> ResistanceHlc {
    let mix = (index as u64)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(SEED);
    let phase = index % 1440;
    let triangle = if phase < 720 { phase } else { 1440 - phase };
    let base = match (index / (4 * 1440)) % 3 {
        0 => 10_400,
        1 => 10_000,
        _ => 9800,
    };
    let close = base + triangle * 180 / 720 - 90 + ((mix >> 32) % 41) as i64 - 20;
    let spread = 25 + (mix % 51) as i64;
    ResistanceHlc {
        high: price(if index == ANCHOR {
            11_000
        } else {
            close + spread
        }),
        low: price(close - spread),
        close: price(close),
    }
}

fn memory(label: &str) {
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        println!("memory_{label}=unavailable");
        return;
    };
    for (field, key) in [("VmRSS:", "rss"), ("VmHWM:", "high_water")] {
        if let Some(value) = status.lines().find_map(|line| line.strip_prefix(field)) {
            println!("memory_{label}_{key}={}", value.trim());
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let minutes = args
        .next()
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or(DEFAULT_MINUTES);
    if args.next().is_some() || !(196_609..=1_000_000).contains(&minutes) {
        return Err("expected one minute count in 196609..=1000000".into());
    }
    println!("input=synthetic-regimes-v1 seed={SEED} canonical_start=0 minutes={minutes}");
    println!(
        "measurement=interleaved_two_core_all_frame_parity no_history_array no_archive no_io_input"
    );
    let identity = Identity {
        venue: "synthetic".into(),
        instrument: "SYNTHETIC-REGIMES".into(),
        source: "synthetic-regimes-v1".into(),
        snapshot: format!("seed-{SEED}-minutes-{minutes}"),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    };
    let params = ResistanceParams {
        approach_distance_pct: price(2000), // 20%, to keep the old ray observable.
        ..Default::default()
    };
    let limits = ResistanceLimits::default();
    println!("params={params:?}");
    println!("limits={limits:?}");
    memory("before_cores");
    let mut whole = ResistanceCore::new(identity.clone(), params.clone(), limits)?;
    let mut resumed = ResistanceCore::new(identity.clone(), params.clone(), limits)?;
    let reserved = whole.reserved_capacity_bytes();
    println!("reserved_bytes_per_core={reserved}");
    println!(
        "initial_retained_bytes_per_core={}",
        whole.retained_capacity_bytes()
    );
    memory("created");
    let start = Instant::now();
    let mut whole_steps = Duration::ZERO;
    let mut resumed_steps = Duration::ZERO;
    let mut max_retained = 0;
    let mut max_rays = 0;
    let mut max_roots = 0;
    let mut max_parts = 0;
    let mut ready = 0;
    for index in 0..minutes {
        let bar = input(index);
        let at = index * 60;
        let tick = Instant::now();
        let original = whole.step(at, Some(bar))?;
        whole_steps += tick.elapsed();
        let tick = Instant::now();
        let restored = resumed.step(at, Some(bar))?;
        resumed_steps += tick.elapsed();
        assert_eq!(original, restored, "frame parity at minute {index}");
        let retained = whole
            .retained_capacity_bytes()
            .max(resumed.retained_capacity_bytes());
        assert!(
            retained <= reserved,
            "retained state exceeded its reservation"
        );
        max_retained = max_retained.max(retained);
        max_rays = max_rays.max(original.rays.len());
        max_roots = max_roots.max(original.imbalances.len());
        max_parts = max_parts.max(
            original
                .imbalances
                .iter()
                .map(|root| root.parts.len())
                .sum::<usize>(),
        );
        ready += u64::from(original.score.is_some());
        let consumed = index + 1;
        if [65_536, 196_608].contains(&consumed) {
            let tick = Instant::now();
            let bytes = resumed.encode_checkpoint()?;
            let encode = tick.elapsed();
            let tick = Instant::now();
            resumed = ResistanceCore::from_checkpoint(&bytes, &identity, params.clone(), limits)?;
            let decode = tick.elapsed();
            assert_eq!(bytes, whole.encode_checkpoint()?, "checkpoint parity");
            assert_eq!(bytes, resumed.encode_checkpoint()?, "checkpoint round trip");
            assert!(
                original
                    .rays
                    .iter()
                    .any(|ray| ray.ray.anchor_at == ANCHOR * 60)
            );
            println!(
                "resume_after_minutes={consumed} checkpoint_bytes={} encode_seconds={:.6} restore_seconds={:.6} retained_bytes_per_core={retained}",
                bytes.len(),
                encode.as_secs_f64(),
                decode.as_secs_f64()
            );
            println!(
                "prefix_minutes={consumed} whole_core_step_seconds={:.6} resumed_core_step_seconds={:.6} elapsed_seconds={:.6} max_rays={max_rays} max_roots={max_roots} max_parts={max_parts}",
                whole_steps.as_secs_f64(),
                resumed_steps.as_secs_f64(),
                start.elapsed().as_secs_f64()
            );
            memory(&format!("after_{consumed}"));
        }
        if consumed == minutes {
            let ray = original
                .rays
                .iter()
                .find(|ray| ray.ray.anchor_at == ANCHOR * 60)
                .expect("old ray must survive the entire canonical prefix");
            assert_eq!(ray.age_score, 1);
            println!(
                "final_old_ray_anchor={} age_seconds={} minimum_low={} minimum_low_at={} score={:?}",
                ray.ray.anchor_at,
                ray.age_seconds,
                ray.minimum_low,
                ray.minimum_low_at,
                original.score
            );
        }
    }
    let checkpoint = whole.encode_checkpoint()?;
    assert_eq!(checkpoint, resumed.encode_checkpoint()?);
    println!(
        "parity_frames={minutes} parity_final_checkpoint=true final_checkpoint_bytes={}",
        checkpoint.len()
    );
    println!(
        "whole_core_step_seconds={:.6} whole_minutes_per_second={:.3}",
        whole_steps.as_secs_f64(),
        minutes as f64 / whole_steps.as_secs_f64()
    );
    println!(
        "resumed_core_step_seconds={:.6} resumed_minutes_per_second={:.3}",
        resumed_steps.as_secs_f64(),
        minutes as f64 / resumed_steps.as_secs_f64()
    );
    println!(
        "end_to_end_seconds={:.6} ready_frames={ready} max_retained_bytes_per_core={max_retained} max_evidence_rays={max_rays} max_roots={max_roots} max_parts={max_parts}",
        start.elapsed().as_secs_f64()
    );
    memory("before_drop");
    drop(checkpoint);
    drop(whole);
    drop(resumed);
    memory("after_drop");
    Ok(())
}
