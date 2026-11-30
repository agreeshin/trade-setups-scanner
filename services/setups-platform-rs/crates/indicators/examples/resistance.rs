use setups_indicators::{Bar, SnapshotCache};

fn main() {
    let bars: Vec<_> = [(10, 9), (12, 11), (18, 16), (15, 13), (14, 12), (20, 19)]
        .into_iter()
        .enumerate()
        .map(|(i, (high, close))| Bar {
            at: (i as i64 + 1) * 60,
            high,
            close,
        })
        .collect();
    let mut cache = SnapshotCache::new(&bars, 2, 2).expect("valid demo snapshot");
    for frame in cache.range(0..5).expect("valid chart range") {
        if let Some(peak) = frame.confirmed {
            println!(
                "chart: peak {} at {}, confirmed at {}",
                peak.price, peak.anchor_at, peak.available_at
            );
        }
    }
    let before = cache.computed();
    for frame in cache.range(3..6).expect("valid strategy range") {
        println!(
            "strategy: close={} ready={} resistance={:?}",
            frame.at,
            frame.ready,
            frame.active.map(|level| level.price)
        );
    }
    println!("overlap: new steps = {}", cache.computed() - before);
}
