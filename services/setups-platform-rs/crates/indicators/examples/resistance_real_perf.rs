//! Offline measurement of a bounded official Bybit public HLC sample.
//! Reads one bounded raw page at a time; missing real minutes remain None.
//! This sample's origin is NOT a claim about all available exchange history.
use serde::Deserialize;
use setups_indicators::{
    Fixed, Identity, ResistanceCore, ResistanceHlc, ResistanceLimits, ResistanceParams, Timeframe,
};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs::{self, File},
    io::Read,
    path::Path,
    time::{Duration, Instant},
};

const START: i64 = 1_754_006_400;
const PAGE_MINUTES: usize = 1000;
const PAGES: usize = 130;
const MINUTES: usize = PAGES * PAGE_MINUTES;
const MAX_PAGE_BYTES: usize = 204_800;
const URL: &str = "https://api.bybit.com/v5/market/kline?category=linear&symbol=BTCUSDT&interval=1&end={inclusive_end_ms}&limit=1000";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    ret_code: u32,
    ret_msg: String,
    result: ResultPage,
}
#[derive(Deserialize)]
struct ResultPage {
    symbol: String,
    category: String,
    list: Vec<[String; 7]>,
}

fn page(
    directory: &Path,
    index: usize,
    hash: &mut Sha256,
) -> Result<([Option<ResistanceHlc>; PAGE_MINUTES], usize, usize), Box<dyn Error>> {
    let from = START + index as i64 * PAGE_MINUTES as i64 * 60;
    let through = from + PAGE_MINUTES as i64 * 60;
    let end_ms = through * 1000 - 1;
    let path = directory.join(format!("page-{end_ms}.json"));
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_PAGE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_PAGE_BYTES {
        return Err("raw response exceeds the page byte budget".into());
    }
    hash.update((index as u64).to_be_bytes());
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(&bytes);
    let response: Response = serde_json::from_slice(&bytes)?;
    if response.ret_code != 0 {
        return Err(format!("Bybit retCode {}: {}", response.ret_code, response.ret_msg).into());
    }
    if response.result.symbol != "BTCUSDT"
        || response.result.category != "linear"
        || response.result.list.len() > PAGE_MINUTES
    {
        return Err("unexpected public source identity or page count".into());
    }
    let mut bars = [None; PAGE_MINUTES];
    let mut previous = None;
    let mut older_context = 0;
    for row in response.result.list {
        let ms: i64 = row[0].parse()?;
        if ms % 60_000 != 0 || previous.is_some_and(|last| ms >= last) || ms > end_ms {
            return Err("invalid, duplicate or out-of-order source timestamp".into());
        }
        previous = Some(ms);
        let at = ms / 1000;
        if at < from {
            older_context += 1;
            continue;
        }
        let open: Fixed = row[1].parse()?;
        let bar = ResistanceHlc {
            high: row[2].parse()?,
            low: row[3].parse()?,
            close: row[4].parse()?,
        };
        if bar.low == Fixed::ZERO
            || bar.low > open
            || open > bar.high
            || bar.low > bar.close
            || bar.close > bar.high
        {
            return Err("invalid exact source OHLC".into());
        }
        let slot = ((at - from) / 60) as usize;
        if bars[slot].replace(bar).is_some() {
            return Err("duplicate canonical minute".into());
        }
    }
    Ok((bars, bytes.len(), older_context))
}

fn memory(label: &str) {
    if let Ok(status) = fs::read_to_string("/proc/self/status") {
        for (field, key) in [("VmRSS:", "rss"), ("VmHWM:", "high_water")] {
            if let Some(value) = status.lines().find_map(|line| line.strip_prefix(field)) {
                println!("memory_{label}_{key}={}", value.trim());
            }
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 1 {
        return Err(
            "expected one directory containing the 130 bounded Bybit response pages".into(),
        );
    }
    let directory = Path::new(&args[0]);
    let mut initial_hash = Sha256::new();
    let mut raw_bytes = 0;
    let mut real = 0;
    let mut gaps = 0;
    let mut consecutive = 0;
    let mut longest = 0;
    let mut older_context = 0;
    let mut gap_runs = 0;
    let mut in_gap = false;
    for index in 0..PAGES {
        let (bars, bytes, older) = page(directory, index, &mut initial_hash)?;
        raw_bytes += bytes;
        older_context += older;
        for (slot, bar) in bars.into_iter().enumerate() {
            if bar.is_some() {
                real += 1;
                consecutive += 1;
                longest = longest.max(consecutive);
                in_gap = false;
            } else {
                gaps += 1;
                consecutive = 0;
                if !in_gap {
                    gap_runs += 1;
                    // Counts are complete; detail output is independently bounded.
                    if gap_runs <= 16 {
                        println!(
                            "gap_run_start={} reason=missing_real_candle",
                            START + (index * PAGE_MINUTES + slot) as i64 * 60
                        );
                    }
                }
                in_gap = true;
            }
        }
    }
    let digest: [u8; 32] = initial_hash.finalize().into();
    let snapshot: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    println!("source_url_template={URL}");
    println!(
        "source=official_public_bybit_linear_BTCUSDT_1m scope=bounded_sample_not_all_exchange_history"
    );
    println!(
        "from_unix={START} through_unix={} expected_minutes={MINUTES} real_minutes={real} missing_minutes={gaps} gap_runs={gap_runs} longest_contiguous_minutes={longest} older_context_rows={older_context} raw_pages={PAGES} raw_bytes={raw_bytes}",
        START + MINUTES as i64 * 60
    );
    println!(
        "source_sha256={snapshot} hash_encoding=ordered_page_index_be64_length_be64_raw_bytes"
    );
    if longest < 65_537 {
        return Err("sample does not meet the minimum contiguous real-minute span".into());
    }
    let identity = Identity {
        venue: "bybit".into(),
        instrument: "linear:BTCUSDT".into(),
        source: "official-public-v5-kline-1m-sample".into(),
        snapshot,
        timeframe: Timeframe::MINUTE,
        canonical_start: START,
    };
    let params = ResistanceParams::default();
    let limits = ResistanceLimits::default();
    println!("params={params:?}");
    println!("limits={limits:?}");
    memory("before_cores");
    let mut whole = ResistanceCore::new(identity.clone(), params.clone(), limits)?;
    let mut resumed = ResistanceCore::new(identity.clone(), params.clone(), limits)?;
    let reserved = whole.reserved_capacity_bytes();
    let mut max_retained = whole.retained_capacity_bytes();
    println!("reserved_bytes_per_core={reserved} initial_retained_bytes_per_core={max_retained}");
    let mut whole_steps = Duration::ZERO;
    let mut resumed_steps = Duration::ZERO;
    let mut max_rays = 0;
    let mut max_roots = 0;
    let mut max_parts = 0;
    let mut max_ray_age = 0;
    let mut ready = 0;
    let mut replay_hash = Sha256::new();
    let start = Instant::now();
    for index in 0..PAGES {
        let (bars, _, _) = page(directory, index, &mut replay_hash)?;
        for (slot, bar) in bars.into_iter().enumerate() {
            let consumed = index * PAGE_MINUTES + slot + 1;
            let at = START + (consumed - 1) as i64 * 60;
            let tick = Instant::now();
            let original = whole.step(at, bar)?;
            whole_steps += tick.elapsed();
            let tick = Instant::now();
            let restored = resumed.step(at, bar)?;
            resumed_steps += tick.elapsed();
            assert_eq!(original, restored, "frame parity at {at}");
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
            max_ray_age = max_ray_age.max(
                original
                    .rays
                    .iter()
                    .map(|ray| ray.age_seconds)
                    .max()
                    .unwrap_or(0),
            );
            ready += u64::from(original.score.is_some());
            if [65_536, 100_000].contains(&consumed) {
                let tick = Instant::now();
                let bytes = resumed.encode_checkpoint()?;
                let encode = tick.elapsed();
                let tick = Instant::now();
                resumed =
                    ResistanceCore::from_checkpoint(&bytes, &identity, params.clone(), limits)?;
                let restore = tick.elapsed();
                assert_eq!(bytes, whole.encode_checkpoint()?, "checkpoint parity");
                assert_eq!(bytes, resumed.encode_checkpoint()?, "checkpoint round trip");
                println!(
                    "resume_after_minutes={consumed} checkpoint_bytes={} encode_seconds={:.6} restore_seconds={:.6} retained_bytes_per_core={retained} whole_core_step_seconds={:.6} resumed_core_step_seconds={:.6}",
                    bytes.len(),
                    encode.as_secs_f64(),
                    restore.as_secs_f64(),
                    whole_steps.as_secs_f64(),
                    resumed_steps.as_secs_f64()
                );
                memory(&format!("after_{consumed}"));
            }
        }
    }
    assert_eq!(
        <[u8; 32]>::from(replay_hash.finalize()),
        digest,
        "raw source changed during replay"
    );
    let checkpoint = whole.encode_checkpoint()?;
    assert_eq!(
        checkpoint,
        resumed.encode_checkpoint()?,
        "final checkpoint parity"
    );
    println!(
        "parity_frames={MINUTES} parity_final_checkpoint=true source_rechecked=true final_checkpoint_bytes={}",
        checkpoint.len()
    );
    println!(
        "whole_core_step_seconds={:.6} whole_minutes_per_second={:.3} resumed_core_step_seconds={:.6} resumed_minutes_per_second={:.3}",
        whole_steps.as_secs_f64(),
        MINUTES as f64 / whole_steps.as_secs_f64(),
        resumed_steps.as_secs_f64(),
        MINUTES as f64 / resumed_steps.as_secs_f64()
    );
    println!(
        "end_to_end_seconds={:.6} ready_frames={ready} max_retained_bytes_per_core={max_retained} max_evidence_rays={max_rays} max_roots={max_roots} max_parts={max_parts} max_evidence_ray_age_seconds={max_ray_age}",
        start.elapsed().as_secs_f64()
    );
    memory("before_drop");
    drop(checkpoint);
    drop(whole);
    drop(resumed);
    memory("after_drop");
    Ok(())
}
