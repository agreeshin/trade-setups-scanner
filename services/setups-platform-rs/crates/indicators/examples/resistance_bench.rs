use setups_indicators::{Fixed, Identity, ResistanceCore, ResistanceHlc, ResistanceLimits, ResistanceParams, Timeframe};
fn main() {
    let identity = Identity {
        venue: "bench".into(),
        instrument: "bench:BTCUSDT".into(),
        source: "bench".into(),
        snapshot: "bench-v1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    };
    let params = ResistanceParams::default();
    let mut core = ResistanceCore::new(identity, params, ResistanceLimits::default()).unwrap();
    let started = std::time::Instant::now();
    let mut frame = None;
    for index in 0..43_200i64 {
        let price = 100.0 + (index as f64 * 0.01).sin();
        let high = Fixed::from_units((price * 1.01 * 1e8) as i128).unwrap();
        let low = Fixed::from_units((price * 0.99 * 1e8) as i128).unwrap();
        let close = Fixed::from_units((price * 1e8) as i128).unwrap();
        frame = Some(core.step(index * 60, Some(ResistanceHlc { high, low, close })).unwrap());
    }
    println!(
        "resistance 43200 minutes: {} ms, rays={} imbalances={} divergences={}",
        started.elapsed().as_millis(),
        frame.as_ref().map(|f| f.rays.len()).unwrap_or(0),
        frame.as_ref().map(|f| f.imbalances.len()).unwrap_or(0),
        frame.as_ref().map(|f| f.divergences.len()).unwrap_or(0),
    );
}
