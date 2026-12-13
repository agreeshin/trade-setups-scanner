use serde::{Deserialize, Serialize};
use setups_detector::create_numeric_detector;
use setups_detector::quality::{ReplayQuality, ReplayQualityTracker};
use setups_domain::decimal::DecimalError;
use setups_domain::{AlgorithmParams, DetectorBar, MINUTE_SECONDS, PushStatus, SkipReason, SpikeSetup};
use setups_indicators::{VersionedDivergence, DivergenceFrame, DivergenceParams, Fixed, Identity};

mod resistance;
pub use resistance::{
    ReplayAdmission, resistance_replay_page_admitted,
    ResistanceReplayCheckpoint, ResistanceReplayCursor, ResistanceReplayError, ResistanceReplayGap,
    ResistanceReplayLimits, ResistanceReplayOptions, ResistanceReplayPage, ResistanceReplayReadiness,
    ResistanceReplayStop, ResistanceReplayResident, resistance_replay_page, resistance_replay_page_resident, resistance_replay_page_owned,
};

pub const PAGE_LIMIT: usize = 5000;

const DEFAULT_PAGE_LIMIT: u32 = 1000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandleBarDto {
    pub open_time_unix: i64,
    pub close: String,
    pub volume: String,
    pub quote_turnover: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OhlcBarDto {
    pub open_time_unix: i64,
    pub close_time_unix: i64,
    pub high: Fixed,
    pub low: Fixed,
    pub close: Fixed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OhlcPage {
    pub bars: Vec<OhlcBarDto>,
    pub next_cursor_unix: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OhlcSourceQuery {
    pub from_unix: i64,
    pub to_unix: i64,
    pub after_unix: Option<i64>,
    pub limit: Option<u32>,
}

pub type OhlcSourceResult = Result<OhlcPage, String>;

#[allow(async_fn_in_trait)]
pub trait OhlcSource: Send + Sync {
    async fn read(&self, query: &OhlcSourceQuery) -> OhlcSourceResult;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandlePage {
    pub bars: Vec<CandleBarDto>,
    pub next_cursor_unix: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CandleSourceQuery {
    pub from_unix: i64,
    pub to_unix: i64,
    pub after_unix: Option<i64>,
    pub limit: Option<u32>,
}

pub type SourceResult = Result<CandlePage, String>;

#[allow(async_fn_in_trait)]
pub trait CandleSource: Send + Sync {
    async fn read(&self, query: &CandleSourceQuery) -> SourceResult;
}

pub struct ArrayCandleSource {
    bars: Vec<CandleBarDto>,
}

impl ArrayCandleSource {
    pub fn new(bars: Vec<CandleBarDto>) -> Self {
        ArrayCandleSource { bars }
    }
}

impl CandleSource for ArrayCandleSource {
    async fn read(&self, query: &CandleSourceQuery) -> SourceResult {
        let limit = query
            .limit
            .unwrap_or(DEFAULT_PAGE_LIMIT)
            .min(PAGE_LIMIT as u32) as usize;
        let empty_page = || CandlePage {
            bars: Vec::new(),
            next_cursor_unix: None,
        };
        let from_index = self.bars.iter().position(|bar| {
            bar.open_time_unix >= query.from_unix
                && query
                    .after_unix
                    .is_none_or(|after| bar.open_time_unix > after)
        });
        let Some(from_index) = from_index else {
            return Ok(empty_page());
        };
        let mut page: Vec<CandleBarDto> = Vec::new();
        for bar in &self.bars[from_index..] {
            if bar.open_time_unix >= query.to_unix {
                break;
            }
            if query
                .after_unix
                .is_some_and(|after| bar.open_time_unix <= after)
            {
                continue;
            }
            if page.len() > limit {
                break;
            }
            page.push(bar.clone());
        }
        let has_more = page.len() > limit;
        if has_more {
            page.truncate(limit);
        }
        Ok(CandlePage {
            next_cursor_unix: if has_more {
                page.last().map(|bar| bar.open_time_unix)
            } else {
                None
            },
            bars: page,
        })
    }
}

pub struct ArrayOhlcSource {
    bars: Vec<OhlcBarDto>,
}

impl ArrayOhlcSource {
    pub fn new(bars: Vec<OhlcBarDto>) -> Self {
        ArrayOhlcSource { bars }
    }
}

impl OhlcSource for ArrayOhlcSource {
    async fn read(&self, query: &OhlcSourceQuery) -> OhlcSourceResult {
        let limit = query
            .limit
            .unwrap_or(DEFAULT_PAGE_LIMIT)
            .min(PAGE_LIMIT as u32) as usize;
        let mut bars = Vec::with_capacity(limit.min(self.bars.len()));
        let mut has_more = false;
        for bar in self
            .bars
            .iter()
            .filter(|bar| {
                bar.open_time_unix >= query.from_unix
                    && bar.open_time_unix < query.to_unix
                    && query
                        .after_unix
                        .is_none_or(|after| bar.open_time_unix > after)
            })
        {
            if bars.len() == limit {
                has_more = true;
                break;
            }
            bars.push(bar.clone());
        }
        let next_cursor_unix = bars.last().filter(|_| has_more).map(|bar| bar.open_time_unix);
        Ok(OhlcPage { bars, next_cursor_unix })
    }
}

#[derive(Default)]
pub struct CancelToken {
    cancelled: std::sync::atomic::AtomicBool,
}

impl CancelToken {
    pub fn new() -> Self {
        CancelToken::default()
    }

    pub fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[derive(Debug)]
pub enum ReplayRunError {
    Source(String),
    PageLimitExceeded(usize),
    Detector(DecimalError),
    Indicator(setups_indicators::Error),
    InvalidRange,
    OutputBudgetExceeded,
}

impl std::fmt::Display for ReplayRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReplayRunError::Source(message) => write!(f, "replay source error: {message}"),
            ReplayRunError::PageLimitExceeded(size) => {
                write!(f, "replay source exceeded page limit: {size}")
            }
            ReplayRunError::Detector(error) => write!(f, "detector error: {error}"),
            ReplayRunError::Indicator(error) => write!(f, "indicator error: {error}"),
            ReplayRunError::InvalidRange => write!(f, "replay range is invalid"),
            ReplayRunError::OutputBudgetExceeded => write!(f, "replay output budget exceeded"),
        }
    }
}

impl std::error::Error for ReplayRunError {}

pub struct ReplayPageCheckpoint {
    pub setups: Vec<SpikeSetup>,
    pub warmup_minutes: u64,
    pub processed_minutes: u64,
}

#[derive(Clone, Copy)]
pub struct DivergenceRunOptions<'a> {
    pub version: u16,
    pub identity: &'a Identity,
    pub params: DivergenceParams,
    pub from_unix: i64,
    pub to_unix: i64,
    pub warmup_unix: Option<i64>,
    pub cancel: Option<&'a CancelToken>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DivergenceRunResult {
    pub frames: Vec<DivergenceFrame>,
    pub last_processed_unix: Option<i64>,
    pub cancelled: bool,
}

pub struct RsiDivergenceEngine {
    divergence: VersionedDivergence,
}

impl RsiDivergenceEngine {
    pub fn new(version: u16, identity: &Identity, params: DivergenceParams) -> Result<Self, ReplayRunError> {
        VersionedDivergence::new(version, identity.clone(), params)
            .map(|divergence| Self { divergence })
            .map_err(ReplayRunError::Indicator)
    }

    pub fn step(
        &mut self,
        bar: &OhlcBarDto,
    ) -> Result<DivergenceFrame, ReplayRunError> {
        self.divergence
            .step(
                bar.open_time_unix,
                bar.close_time_unix,
                Some((bar.high, bar.low, bar.close)),
            )
            .map_err(ReplayRunError::Indicator)
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, ReplayRunError> {
        self.divergence
            .encode_checkpoint()
            .map_err(ReplayRunError::Indicator)
    }

    pub fn from_checkpoint(
        version: u16,
        bytes: &[u8],
        identity: &Identity,
        params: DivergenceParams,
    ) -> Result<Self, ReplayRunError> {
        let divergence =
            VersionedDivergence::from_checkpoint(version, bytes, identity, params).map_err(ReplayRunError::Indicator)?;
        Ok(Self { divergence })
    }
}

pub async fn divergence_replay_run<S: OhlcSource>(
    source: &S,
    options: DivergenceRunOptions<'_>,
) -> Result<DivergenceRunResult, ReplayRunError> {
    if options.from_unix >= options.to_unix || options.from_unix % MINUTE_SECONDS != 0 {
        return Err(ReplayRunError::InvalidRange);
    }
    let warmup_unix = options
        .warmup_unix
        .unwrap_or(options.identity.canonical_start);
    if warmup_unix != options.identity.canonical_start || warmup_unix > options.from_unix {
        return Err(ReplayRunError::InvalidRange);
    }
    let mut engine = RsiDivergenceEngine::new(options.version, options.identity, options.params)?;
    let mut frames = Vec::new();
    let mut cursor = None;
    let mut last_processed_unix = None;
    let cancelled = || options.cancel.is_some_and(|token| token.is_cancelled());

    'outer: loop {
        if cancelled() {
            break;
        }
        let page = source
            .read(&OhlcSourceQuery {
                from_unix: warmup_unix,
                to_unix: options.to_unix,
                after_unix: cursor,
                limit: Some(PAGE_LIMIT as u32),
            })
            .await
            .map_err(ReplayRunError::Source)?;
        if page.bars.is_empty() {
            break;
        }
        if page.bars.len() > PAGE_LIMIT {
            return Err(ReplayRunError::PageLimitExceeded(page.bars.len()));
        }
        for bar in &page.bars {
            if cancelled() {
                break 'outer;
            }
            if bar.close_time_unix > options.to_unix {return Err(ReplayRunError::InvalidRange)}
            let frame=engine.step(bar)?;
            if bar.open_time_unix>=options.from_unix {if frames.len()==1_000_000 {return Err(ReplayRunError::OutputBudgetExceeded)} frames.push(frame);}
            last_processed_unix = Some(bar.open_time_unix);
        }
        let Some(next_cursor) = page.next_cursor_unix else {
            break;
        };
        if Some(next_cursor)!=last_processed_unix || cursor.is_some_and(|at|at>=next_cursor){return Err(ReplayRunError::InvalidRange)}
        cursor = Some(next_cursor);
    }

    Ok(DivergenceRunResult {
        frames,
        last_processed_unix,
        cancelled: cancelled(),
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayRunResult<T = SpikeSetup> {
    pub quality: ReplayQuality,
    pub setups: Vec<T>,
    pub processed_minutes: u64,
    pub warmup_minutes: u64,
    pub last_processed_unix: Option<i64>,
    pub cancelled: bool,
    pub last_status: Option<PushStatus>,
}

pub struct ReplayRunOptions<'a, S> {
    pub source: &'a S,
    pub from_unix: i64,
    pub to_unix: i64,
    pub params: Option<AlgorithmParams>,
    pub last_setup_unix: Option<i64>,
    pub warmup_unix: Option<i64>,
    pub cancel: Option<&'a CancelToken>,
}

pub struct ReplayWindow<'a> {
    pub from_unix: i64,
    pub to_unix: i64,
    pub warmup_unix: i64,
    pub required_history_minutes: u64,
    pub cancel: Option<&'a CancelToken>,
}

pub struct ReplayObservation<T> {
    pub status: PushStatus,
    pub setup: Option<T>,
    pub skip_reason: Option<SkipReason>,
    pub missing_minutes: Option<u32>,
}

pub async fn replay_run<S: CandleSource>(
    options: ReplayRunOptions<'_, S>,
) -> Result<ReplayRunResult, ReplayRunError> {
    replay_run_bounded(options,usize::MAX,usize::MAX).await
}

/// Same detector/replay, with operation-owned output budgets before retention.
pub async fn replay_run_bounded<S: CandleSource>(
    options: ReplayRunOptions<'_, S>, max_setups: usize, max_output_bytes: usize,
) -> Result<ReplayRunResult, ReplayRunError> {
    let params = options.params.unwrap_or_default();
    let required_minutes = params.baseline_long_days() as u64 * 1440;
    let mut detector = create_numeric_detector(params, options.last_setup_unix)
        .map_err(ReplayRunError::Detector)?;
    replay_with_detector_bounded(
        options.source,
        ReplayWindow {
            from_unix: options.from_unix,
            to_unix: options.to_unix,
            warmup_unix: options.warmup_unix.unwrap_or(options.from_unix - required_minutes as i64 * MINUTE_SECONDS),
            required_history_minutes: required_minutes,
            cancel: options.cancel,
        },
        max_setups,
        max_output_bytes,
        |bar| {
            let result = detector.push(bar).map_err(ReplayRunError::Detector)?;
            Ok(ReplayObservation {
                status: result.status,
                setup: result.setup,
                skip_reason: result.skip_reason,
                missing_minutes: result.missing_minutes,
            })
        },
    ).await
}

/// Replay a prepared detector; the caller owns its warmup and event representation.
pub async fn replay_with_detector_bounded<S: CandleSource, T: Serialize>(
    source: &S,
    window: ReplayWindow<'_>,
    max_setups: usize,
    max_output_bytes: usize,
    mut detect: impl FnMut(&DetectorBar) -> Result<ReplayObservation<T>, ReplayRunError>,
) -> Result<ReplayRunResult<T>, ReplayRunError> {
    let mut tracker = ReplayQualityTracker::new(window.from_unix, window.to_unix, window.required_history_minutes);
    let mut last_status = None;
    let mut setups = Vec::new();
    let mut output_bytes=0usize;
    let cooperative=max_setups!=usize::MAX || max_output_bytes!=usize::MAX;
    let mut chunk=0u16;
    let mut processed_minutes: u64 = 0;
    let mut warmup_minutes: u64 = 0;
    let mut last_processed_unix: Option<i64> = None;
    let mut cursor: Option<i64> = None;

    let cancelled = || window.cancel.is_some_and(|token| token.is_cancelled());

    macro_rules! flush {
        () => {
            tracker.drain();
        };
    }

    flush!();
    'outer: loop {
        if cancelled() {
            break;
        }
        let page = source
            .read(&CandleSourceQuery {
                from_unix: window.warmup_unix,
                to_unix: window.to_unix,
                after_unix: cursor,
                limit: Some(PAGE_LIMIT as u32),
            })
            .await
            .map_err(ReplayRunError::Source)?;
        if page.bars.is_empty() {
            break;
        }
        if page.bars.len() > PAGE_LIMIT {
            return Err(ReplayRunError::PageLimitExceeded(page.bars.len()));
        }
        for bar in &page.bars {
            // Only the new explicitly bounded path yields. The ordinary replay
            // retains its existing synchronous iteration and cancellation rules.
            if cooperative {
                chunk+=1;
                if chunk==128 {chunk=0;tokio::task::yield_now().await;}
            }
            if cancelled() {
                break 'outer;
            }
            let detector_bar = DetectorBar {
                open_time_unix: bar.open_time_unix,
                close: bar.close.clone(),
                quote_turnover: bar.quote_turnover.clone(),
            };
            let result = detect(&detector_bar)?;
            tracker.observe_status(bar.open_time_unix, result.status, result.skip_reason, result.missing_minutes);
            last_status = Some(result.status);
            match result.status {
                PushStatus::Warmup => warmup_minutes += 1,
                PushStatus::Evaluated => processed_minutes += 1,
            }
            if let Some(setup) = result.setup
                && bar.open_time_unix >= window.from_unix
            {
                if max_output_bytes!=usize::MAX {
                    output_bytes=output_bytes.saturating_add(serde_json::to_vec(&setup).map_err(|_|ReplayRunError::OutputBudgetExceeded)?.len());
                }
                if setups.len()>=max_setups || output_bytes>max_output_bytes {return Err(ReplayRunError::OutputBudgetExceeded);}
                setups.push(setup);
            }
            last_processed_unix = Some(bar.open_time_unix);
        }
        flush!();
        let Some(next_cursor) = page.next_cursor_unix else {
            break;
        };
        cursor = Some(next_cursor);
    }

    if !cancelled() {
        tracker.finish();
    }
    flush!();

    Ok(ReplayRunResult {
        quality: *tracker.quality(),
        setups,
        processed_minutes,
        warmup_minutes,
        last_processed_unix,
        cancelled: cancelled(),
        last_status,
    })
}

#[cfg(test)] mod bounded_tests {
    use super::*;
    #[tokio::test(flavor="current_thread")]
    async fn bounded_replay_yields_to_cancellation_without_changing_unbounded_output() {
        let source=ArrayCandleSource::new((0..10_000).map(|i|CandleBarDto{open_time_unix:i*60,close:"100".into(),volume:"1".into(),quote_turnover:"100".into()}).collect());
        let cancel=std::sync::Arc::new(CancelToken::new());let trigger=cancel.clone();
        let task=tokio::spawn(async move{tokio::task::yield_now().await;trigger.cancel();});let started=std::time::Instant::now();
        let result=replay_run_bounded(ReplayRunOptions{source:&source,from_unix:0,to_unix:600_000,params:None,last_setup_unix:None,warmup_unix:Some(0),cancel:Some(&cancel)},50_000,8*1024*1024).await.unwrap();
        task.await.unwrap();assert!(result.cancelled);assert!(result.warmup_minutes+result.processed_minutes<=512);assert!(started.elapsed()<std::time::Duration::from_secs(2));
        let ordinary=replay_run(ReplayRunOptions{source:&source,from_unix:0,to_unix:600_000,params:None,last_setup_unix:None,warmup_unix:Some(0),cancel:None}).await.unwrap();
        let bounded=replay_run_bounded(ReplayRunOptions{source:&source,from_unix:0,to_unix:600_000,params:None,last_setup_unix:None,warmup_unix:Some(0),cancel:None},50_000,8*1024*1024).await.unwrap();
        assert_eq!(serde_json::to_value(ordinary).unwrap(),serde_json::to_value(bounded).unwrap());
    }
}
