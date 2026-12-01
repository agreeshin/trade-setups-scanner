//! Production independent pivot rays (not the historical last-level prototype).
use setups_indicators::{Bar, Identity, PivotHighRay, PivotLimits, PivotParams, Timeframe};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let identity = Identity {
        venue: "example".into(),
        instrument: "DEMO".into(),
        source: "canonical-v1".into(),
        snapshot: "frozen-demo".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    };
    let mut run = PivotHighRay::new(
        identity.clone(),
        PivotParams {
            left_minutes: 1,
            right_minutes: 1,
        },
        PivotLimits::default(),
    )?;
    for (i, high) in ["2", "10", "3", "8", "2", "8"].into_iter().enumerate() {
        let frame = run.step(Bar {
            open_at: i as i64 * 60,
            close_at: (i as i64 + 1) * 60,
            high: high.parse()?,
            close: "1".parse()?,
        })?;
        println!(
            "at={} quality={:?} events={:?}",
            frame.available_at, frame.quality, frame.events
        );
    }
    let resumed = PivotHighRay::from_checkpoint(
        &run.encode_checkpoint()?,
        &identity,
        PivotParams {
            left_minutes: 1,
            right_minutes: 1,
        },
        PivotLimits::default(),
    )?;
    assert_eq!(run, resumed);
    Ok(())
}
