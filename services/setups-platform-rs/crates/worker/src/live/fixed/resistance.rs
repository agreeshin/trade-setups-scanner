//! Native fixed-live page adapter. No legacy params or tail bootstrap. The
//! bounded controller owns admission/transactions. One page owns a serialized
//! checkpoint (<=32 MiB); a preparation owns one bounded replay page and <=32
//! native events. Core/codec scratch is request-local and dropped on all exits.
//! Progress is saved by controller in the same tx as persist_in.
use serde::{Deserialize, Serialize};
use serde_json::json;
use setups_db::{
    continuous::outbox::resistance as carrier,
    resistance_live::{self as state, fixed},
};
use setups_detector::{
    ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortDetector, ResistanceShortSetup,
};
use setups_domain::{ResistanceShortParams, resistance::RESISTANCE_SHORT_ALGORITHM_VERSION};
use setups_mdclient::{
    CandlesQuery, MarketDataClient, TailBatchQuery, TailReadGuard, TailReadGuardQuery,
    TailReadToken,
};
use setups_replay::{
    CancelToken, OhlcBarDto, OhlcPage, OhlcSource, OhlcSourceQuery, ResistanceReplayCheckpoint,
    ResistanceReplayCursor, ResistanceReplayLimits, ResistanceReplayOptions,
    ResistanceReplayReadiness, ResistanceReplayStop,
};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use std::time::Duration;

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Cancelled,
    SourceChanged,
    SourceUnknown,
    SourceTimeout,
    ResourceLimit,
    State(state::Error),
    Replay(setups_replay::ResistanceReplayError),
    Detector(setups_detector::ResistanceDetectorError),
    Market(setups_mdclient::MdClientError),
    Carrier(carrier::Error),
    Database(sqlx::Error),
    Settings(setups_db::DbError),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "native fixed resistance: {self:?}")
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::State(e) => Some(e),
            Self::Replay(e) => Some(e),
            Self::Detector(e) => Some(e),
            Self::Market(e) => Some(e),
            Self::Carrier(e) => Some(e),
            Self::Database(e) => Some(e),
            Self::Settings(e) => Some(e),
            _ => None,
        }
    }
}
impl From<state::Error> for Error {
    fn from(e: state::Error) -> Self {
        Self::State(e)
    }
}
impl From<setups_replay::ResistanceReplayError> for Error {
    fn from(e: setups_replay::ResistanceReplayError) -> Self {
        Self::Replay(e)
    }
}
impl From<setups_detector::ResistanceDetectorError> for Error {
    fn from(e: setups_detector::ResistanceDetectorError) -> Self {
        Self::Detector(e)
    }
}
impl From<setups_mdclient::MdClientError> for Error {
    fn from(e: setups_mdclient::MdClientError) -> Self {
        Self::Market(e)
    }
}
impl From<carrier::Error> for Error {
    fn from(e: carrier::Error) -> Self {
        Self::Carrier(e)
    }
}
impl From<sqlx::Error> for Error {
    fn from(e: sqlx::Error) -> Self {
        Self::Database(e)
    }
}
impl From<setups_db::DbError> for Error {
    fn from(e: setups_db::DbError) -> Self {
        Self::Settings(e)
    }
}

pub(crate) mod controller;

fn cancelled(cancel: Option<&CancelToken>) -> Result<(), Error> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn token(snapshot: &str) -> Result<TailReadToken, Error> {
    let (epoch, revision) = snapshot
        .rsplit_once('/')
        .ok_or(Error::Invalid("source_snapshot_token"))?;
    let token = TailReadToken {
        epoch: epoch.into(),
        revision: revision.into(),
    };
    token.validate()?;
    Ok(token)
}

pub struct Observation {
    pub instrument_id: i64,
    pub earliest_open: Option<i64>,
    pub guard: TailReadGuard,
}
#[allow(async_fn_in_trait)]
pub trait VerifiedSource: OhlcSource {
    /// Same saved source as read(); earliest metadata and guard belong to the
    /// response snapshot. Unknown/missing proof never means unchanged.
    async fn observe(&self, query: &TailReadGuardQuery, cutoff: i64) -> Result<Observation, Error>;
}

pub struct MarketSource<'a> {
    pub client: &'a MarketDataClient,
    pub instrument_id: i64,
}
impl OhlcSource for MarketSource<'_> {
    async fn read(&self, q: &OhlcSourceQuery) -> Result<OhlcPage, String> {
        if q.limit.is_none_or(|limit| limit == 0 || limit > 1000) {
            return Err("native page limit".into());
        }
        // Despite the client method's historical name this is the bounded
        // canonical /v1/candles endpoint, not browser/aggregate chart data.
        let response = self
            .client
            .chart_canonical_page(&CandlesQuery {
                instrument_id: self.instrument_id,
                from_unix: q.from_unix,
                to_unix: q.to_unix,
                after_unix: q.after_unix,
                limit: q.limit,
            })
            .await
            .map_err(|e| e.to_string())?;
        if response.candles.len() > q.limit.unwrap() as usize {
            return Err("native source page exceeds limit".into());
        }
        let bars = response
            .candles
            .into_iter()
            .map(|row| {
                let bar = row.candle;
                if row.instrument_id != self.instrument_id
                    || [&bar.high, &bar.low, &bar.close]
                        .iter()
                        .any(|s| s.len() > 128)
                {
                    return Err("native source instrument/price mismatch".into());
                }
                let close = bar
                    .open_time_unix
                    .checked_add(60)
                    .ok_or("native timestamp overflow")?;
                serde_json::from_value::<OhlcBarDto>(
                    json!({"openTimeUnix":bar.open_time_unix,"closeTimeUnix":close,
                "high":bar.high,"low":bar.low,"close":bar.close}),
                )
                .map_err(|_| "invalid native HLC".into())
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(OhlcPage {
            bars,
            next_cursor_unix: response.next_cursor_unix,
        })
    }
}
impl VerifiedSource for MarketSource<'_> {
    async fn observe(&self, q: &TailReadGuardQuery, cutoff: i64) -> Result<Observation, Error> {
        if q.instrument_id != self.instrument_id || cutoff < 60 || cutoff % 60 != 0 {
            return Err(Error::Invalid("guard_route_or_cutoff"));
        }
        let response = self
            .client
            .tail_batch_guarded(
                &TailBatchQuery {
                    instrument_ids: vec![self.instrument_id],
                    from_unix: cutoff - 60,
                    to_unix: cutoff,
                },
                std::slice::from_ref(q),
            )
            .await?;
        let item = response
            .instruments
            .into_iter()
            .next()
            .ok_or(Error::Invalid("guard_instrument_missing"))?;
        if item.instrument_id != self.instrument_id || item.status != "known" {
            return Err(Error::SourceChanged);
        }
        Ok(Observation {
            instrument_id: item.instrument_id,
            earliest_open: item.earliest_stored_open_time_unix,
            guard: item.read_guard.ok_or(Error::Invalid("guard_missing"))?,
        })
    }
}

async fn observe<S: VerifiedSource>(
    source: &S,
    query: &TailReadGuardQuery,
    cutoff: i64,
    cancel: Option<&CancelToken>,
) -> Result<Observation, Error> {
    cancelled(cancel)?;
    let result = tokio::time::timeout(Duration::from_secs(2), source.observe(query, cutoff))
        .await
        .map_err(|_| Error::SourceTimeout)??;
    cancelled(cancel)?;
    if result.instrument_id != query.instrument_id {
        return Err(Error::SourceChanged);
    }
    Ok(result)
}

/// Capture only, not a validity proof. The actual returned source and exact
/// control token must be admitted by fixed::bind_source_in before Run::new.
pub async fn capture_source<S: VerifiedSource>(
    source: &S,
    instrument_id: i64,
    instrument: &carrier::Instrument,
    cutoff: i64,
    cancel: Option<&CancelToken>,
) -> Result<fixed::Source, Error> {
    let seen = observe(
        source,
        &TailReadGuardQuery {
            instrument_id,
            from_unix: 0,
            to_unix: 0,
            previous: None,
        },
        cutoff,
        cancel,
    )
    .await?;
    let origin = seen
        .earliest_open
        .filter(|at| *at >= 0 && *at % 60 == 0 && *at < cutoff)
        .ok_or(Error::Invalid("canonical_origin_missing"))?;
    let captured = seen
        .guard
        .token
        .ok_or(Error::Invalid("capture_token_missing"))?;
    captured.validate()?;
    let snapshot = format!("{}/{}", captured.epoch, captured.revision);
    if snapshot.len() > 128 {
        return Err(Error::ResourceLimit);
    }
    let identity:ResistanceDetectorIdentity=serde_json::from_value(json!({"consumer":"source-admission","source":{
        "venue":instrument.exchange,"instrument":instrument.symbol,"source":"canonical-1m","snapshot":snapshot,
        "timeframe":{"kind":"fixed","seconds":60,"alignment_offset_seconds":0},"canonical_start":origin}}))
        .map_err(|_|Error::Invalid("native_source_identity"))?;
    Ok(fixed::Source::from_detector(&identity)?)
}

pub struct Admission {
    instrument_id: i64,
    instrument: carrier::Instrument,
    fence: fixed::Fence,
    identity: ResistanceDetectorIdentity,
    params: ResistanceShortParams,
    bootstrap: ResistanceBootstrap,
    reconstruction_cutoff: i64,
}
impl Admission {
    /// floor is frozen once for this generation and must be reloaded, not set
    /// from a new wall clock on restart. Only CausalWarmup is accepted here.
    pub fn from_snapshot(
        snapshot: fixed::Snapshot,
        instrument_id: i64,
        instrument: carrier::Instrument,
        floor: i64,
    ) -> Result<Self, Error> {
        Self::from_snapshot_at(snapshot, instrument_id, instrument, floor, floor)
    }
    pub fn from_snapshot_at(
        snapshot: fixed::Snapshot,
        instrument_id: i64,
        instrument: carrier::Instrument,
        floor: i64,
        reconstruction_cutoff: i64,
    ) -> Result<Self, Error> {
        if !snapshot.control.enabled
            || snapshot.control.generation != snapshot.fence.generation
            || snapshot.fence.version != 1
            || snapshot.fence.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
            || snapshot.source.hash() != snapshot.fence.source.hash
            || floor < 0
            || floor % 60 != 0
            || reconstruction_cutoff < 0
            || reconstruction_cutoff % 60 != 0
            || reconstruction_cutoff > floor
            || !(1..=i64::from(i32::MAX)).contains(&instrument_id)
            || snapshot.fence.instrument_key
                != format!(
                    "{}/{}/{}",
                    instrument.exchange, instrument.category, instrument.symbol
                )
        {
            return Err(Error::Invalid("admission"));
        }
        let identity: ResistanceDetectorIdentity =
            serde_json::from_value(json!({"consumer":snapshot.fence.consumer_id("admin")?,
            "source":snapshot.source.document()}))
            .map_err(|_| Error::Invalid("admitted_identity"))?;
        if identity.source.venue != instrument.exchange
            || identity.source.instrument != instrument.symbol
            || identity.source.source != "canonical-1m"
            || reconstruction_cutoff < identity.source.canonical_start
        {
            return Err(Error::Invalid("admitted_origin"));
        }
        token(&identity.source.snapshot)?;
        let bootstrap = ResistanceBootstrap::CausalWarmup {
            emission_floor: floor,
        };
        Ok(Self {
            instrument_id,
            instrument,
            fence: snapshot.fence,
            identity,
            params: snapshot.control.params,
            bootstrap,
            reconstruction_cutoff,
        })
    }
    async fn verify<S: VerifiedSource>(
        &self,
        source: &S,
        through: i64,
        previous: &TailReadToken,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<TailReadToken, Error> {
        let query = TailReadGuardQuery {
            instrument_id: self.instrument_id,
            from_unix: self.identity.source.canonical_start,
            to_unix: through,
            previous: Some(previous.clone()),
        };
        let seen = observe(source, &query, cutoff, cancel).await?;
        if seen.earliest_open != Some(self.identity.source.canonical_start) {
            return Err(Error::SourceChanged);
        }
        if seen.guard.status == setups_mdclient::TailReadGuardStatus::Unknown {
            return Err(Error::SourceUnknown);
        }
        query
            .validated_token(Some(&seen.guard))
            .ok_or(Error::SourceChanged)
    }
}

/// Small controller-owned durable envelope, separate from unchanged native
/// detector bytes. Save atomically with state/setup/outboxes or do not activate
/// this adapter. Includes growing-prefix guard token so restart needs no guess.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Progress {
    pub version: u16,
    pub fence: fixed::Fence,
    pub bootstrap: ResistanceBootstrap,
    pub head: state::Head,
    pub read_token: TailReadToken,
}

enum RunCheckpoint {
    Encoded(Vec<u8>),
    Restored(ResistanceShortDetector),
}

pub struct Run {
    admission: Admission,
    checkpoint: RunCheckpoint,
    cursor: i64,
    head: Option<state::Head>,
    read_token: TailReadToken,
}
impl Run {
    pub fn new(admission: Admission) -> Result<Self, Error> {
        let detector = ResistanceShortDetector::new(
            admission.identity.clone(),
            admission.params.clone(),
            admission.bootstrap,
            Default::default(),
        )?;
        Ok(Self {
            cursor: detector.next_open_at(),
            checkpoint: RunCheckpoint::Encoded(detector.encode_checkpoint()?),
            head: None,
            read_token: token(&admission.identity.source.snapshot)?,
            admission,
        })
    }
    pub fn restore(
        admission: Admission,
        saved: state::StoredState,
        progress: Progress,
    ) -> Result<Self, Error> {
        if saved.payload.is_empty() || saved.payload.len() > state::MAX_CHECKPOINT_BYTES {
            return Err(Error::ResourceLimit);
        }
        if progress.version != 1
            || progress.fence != admission.fence
            || progress.bootstrap != admission.bootstrap
            || progress.head != saved.head
            || saved.identity.owner_id != "admin"
            || saved.identity.instrument_key != admission.fence.instrument_key
            || saved.identity.scope
                != (state::Scope::Fixed {
                    generation: admission.fence.generation,
                })
            || saved.identity.detector != admission.identity
            || saved.identity.params != admission.params
            || saved.identity.bootstrap != admission.bootstrap
            || digest(&saved.payload) != saved.head.checksum
        {
            return Err(Error::Invalid("restore_binding"));
        }
        progress.read_token.validate()?;
        let pinned = token(&admission.identity.source.snapshot)?;
        if progress.read_token.epoch != pinned.epoch
            || progress.read_token.revision.parse::<i64>().unwrap()
                < pinned.revision.parse::<i64>().unwrap()
        {
            return Err(Error::SourceChanged);
        }
        let detector = ResistanceShortDetector::from_checkpoint(
            &saved.payload,
            &admission.identity,
            admission.params.clone(),
            admission.bootstrap,
            Default::default(),
        )?;
        // All other identity fields are bound above and by the native decoder.
        // Verification must not serialize a valid compact state back into v1.
        if saved.identity.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
            || saved.identity.codec_limits != serde_json::to_value(detector.limits())
                .map_err(|_| Error::Invalid("restore_codec_limits"))?
            || detector.next_open_at() != saved.head.next_open_unix
        {
            return Err(Error::Invalid("restore_cursor_or_codec"));
        }
        Ok(Self {
            admission,
            cursor: detector.next_open_at(),
            checkpoint: RunCheckpoint::Restored(detector),
            head: Some(saved.head),
            read_token: progress.read_token,
        })
    }
    pub fn cursor(&self) -> i64 {
        self.cursor
    }

    /// Consumes the tentative run. On failure/cancel reload committed state;
    /// never keep an advanced in-memory detector after an uncertain transition.
    pub async fn prepare<S: VerifiedSource>(
        self,
        source: &S,
        cutoff: i64,
        external_name: &str,
        cancel: Option<&CancelToken>,
    ) -> Result<Preparation, Error> {
        self.prepare_with_codec(source, cutoff, external_name, cancel, state::PreparedState::capture).await
    }
    /// Explicit opt-in; existing controller calls continue writing format1.
    pub async fn prepare_compact<S: VerifiedSource>(
        self,
        source: &S,
        cutoff: i64,
        external_name: &str,
        cancel: Option<&CancelToken>,
    ) -> Result<Preparation, Error> {
        self.prepare_with_codec(source, cutoff, external_name, cancel, state::PreparedState::capture_compact).await
    }

    /// Explicit opt-in v3; not selected by the default controller.
    pub async fn prepare_compact_v3<S: VerifiedSource>(
        self, source: &S, cutoff: i64, external_name: &str, cancel: Option<&CancelToken>,
    ) -> Result<Preparation, Error> {
        self.prepare_with_codec(source, cutoff, external_name, cancel, state::PreparedState::capture_compact_v3).await
    }
    pub async fn prepare_compressed<S: VerifiedSource>(
        self, source: &S, cutoff: i64, external_name: &str, cancel: Option<&CancelToken>,
    ) -> Result<Preparation, Error> {
        self.prepare_with_codec(source, cutoff, external_name, cancel, state::PreparedState::capture_compressed).await
    }
    async fn prepare_with_codec<S: VerifiedSource>(
        self, source: &S, cutoff: i64, external_name: &str,
        cancel: Option<&CancelToken>,
        capture: fn(String, String, state::Scope, &ResistanceShortDetector) -> Result<state::PreparedState, state::Error>,
    ) -> Result<Preparation, Error> {
        cancelled(cancel)?;
        let floor = self.admission.bootstrap.emission_floor();
        let reconstruction = self.admission.reconstruction_cutoff;
        if cutoff < reconstruction || cutoff < self.cursor || cutoff % 60 != 0 {
            return Err(Error::Invalid("closed_cutoff"));
        }
        let cold = self.cursor < reconstruction;
        let protected = if cold { reconstruction } else { self.cursor };
        let base = if cold {
            token(&self.admission.identity.source.snapshot)?
        } else {
            self.read_token.clone()
        };
        let before = self
            .admission
            .verify(source, protected, &base, cutoff, cancel)
            .await?;
        if cutoff == self.cursor {
            return Ok(Preparation::Idle(Self {
                read_token: before,
                ..self
            }));
        }
        let target = if cold { reconstruction } else { cutoff };
        let export_from = floor.min(target);
        let end = target
            .checked_add(1)
            .ok_or(Error::Invalid("cutoff_overflow"))?;
        let cursor = ResistanceReplayCursor { next_open_unix: self.cursor };
        let options = ResistanceReplayOptions {
            source,
            identity: &self.admission.identity,
            params: self.admission.params.clone(),
            bootstrap: self.admission.bootstrap,
            from_unix: export_from,
            to_unix: end,
            observation_cutoff: target,
            detector_limits: Default::default(),
            checkpoint: None,
            cancel,
        };
        let limits = ResistanceReplayLimits {
            max_minutes: 1000,
            source_page_bars: 1000,
            max_setups: 32,
            max_output_bytes: 128 * 1024,
            source_timeout: Duration::from_secs(2),
        };
        let page = match self.checkpoint {
            RunCheckpoint::Restored(detector) => {
                setups_replay::resistance_replay_page_owned(options, limits, detector, cursor)
                    .await?
            }
            RunCheckpoint::Encoded(detector) => {
                let saved = ResistanceReplayCheckpoint {
                    version: 1,
                    from_unix: export_from,
                    to_unix: end,
                    observation_cutoff: target,
                    cursor,
                    detector,
                };
                setups_replay::resistance_replay_page_resident(
                    ResistanceReplayOptions { checkpoint: Some(&saved), ..options },
                    limits,
                    None,
                )
                .await?
            }
        };
        cancelled(cancel)?;
        if page.stop == ResistanceReplayStop::Cancelled {
            return Err(Error::Cancelled);
        }
        let next = page.source_cursor.next_open_unix;
        let after = self
            .admission
            .verify(
                source,
                if cold { reconstruction } else { next },
                if cold { &base } else { &before },
                cutoff,
                cancel,
            )
            .await?;
        let detector = page.checkpoint.into_detector();
        let state = capture(
            "admin".into(),
            self.admission.fence.instrument_key.clone(),
            state::Scope::Fixed {
                generation: self.admission.fence.generation,
            },
            &detector,
        )?;
        drop(detector);
        let mut events = Vec::with_capacity(page.setups.len());
        for setup in &page.setups {
            events.push(carrier::PreparedEvent::new(
                &carrier::Transition {
                    state: state.identity(),
                    instrument: &self.admission.instrument,
                    from_open_unix: self.cursor,
                    next_open_unix: next,
                    observation_cutoff: target,
                    config_revision: None,
                    fixed_fence: Some(self.admission.fence.clone()),
                    external_name,
                    recommendation: None,
                },
                setup,
            )?);
        }
        Ok(Preparation::Page(Prepared {
            admission: self.admission,
            state,
            previous: self.head,
            from: self.cursor,
            to: next,
            cutoff,
            read_token: after,
            events,
            setups: page.setups,
            readiness: page.readiness,
            stop: page.stop,
        }))
    }
}

pub enum Preparation {
    Idle(Run),
    Page(Prepared),
}
pub struct Prepared {
    admission: Admission,
    state: state::PreparedState,
    previous: Option<state::Head>,
    from: i64,
    to: i64,
    cutoff: i64,
    read_token: TailReadToken,
    events: Vec<carrier::PreparedEvent>,
    setups: Vec<ResistanceShortSetup>,
    pub readiness: Vec<ResistanceReplayReadiness>,
    pub stop: ResistanceReplayStop,
}
pub struct SourceProof {
    fence: fixed::Fence,
    checksum: String,
    read_token: TailReadToken,
}
impl Prepared {
    pub fn setups(&self) -> &[ResistanceShortSetup] {
        &self.setups
    }
    pub fn identity(&self) -> &state::Identity {
        self.state.identity()
    }
    pub fn range(&self) -> (i64, i64) {
        (self.from, self.to)
    }
    /// Journal observations are not distributed locks. Invoke immediately
    /// before the local transaction, not as a reusable authorization ticket.
    pub async fn revalidate<S: VerifiedSource>(
        &self,
        source: &S,
        cancel: Option<&CancelToken>,
    ) -> Result<SourceProof, Error> {
        let reconstruction = self.admission.reconstruction_cutoff;
        let cold = self.to < reconstruction;
        let previous = if cold {
            token(&self.admission.identity.source.snapshot)?
        } else {
            self.read_token.clone()
        };
        let read_token = self
            .admission
            .verify(
                source,
                if cold { reconstruction } else { self.to },
                &previous,
                self.cutoff,
                cancel,
            )
            .await?;
        Ok(SourceProof {
            fence: self.admission.fence.clone(),
            checksum: digest(self.state.bytes()),
            read_token,
        })
    }
    /// Lock order control -> source -> state -> native setup/outboxes. Any
    /// None/error requires caller rollback. Caller MUST store returned Progress
    /// and ownership/reference changes in this same transaction before commit.
    pub async fn persist_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        proof: &SourceProof,
        limits: state::Limits,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Progress>, Error> {
        cancelled(cancel)?;
        if proof.fence != self.admission.fence || proof.checksum != digest(self.state.bytes()) {
            return Err(Error::Invalid("source_proof_binding"));
        }
        if !fixed::state_permitted_in(tx, &self.admission.fence, &self.state).await? {
            return Ok(None);
        }
        let Some(head) =
            state::compare_and_swap_in(tx, &self.state, self.previous.as_ref(), limits).await?
        else {
            return Ok(None);
        };
        for event in &self.events {
            cancelled(cancel)?;
            carrier::persist_in(tx, event).await?;
        }
        cancelled(cancel)?;
        let progress = Progress {
            version: 1,
            fence: self.admission.fence.clone(),
            bootstrap: self.admission.bootstrap,
            head,
            read_token: proof.read_token.clone(),
        };
        if serde_json::to_vec(&progress)
            .map_err(|_| Error::Invalid("progress"))?
            .len()
            > 4096
        {
            return Err(Error::ResourceLimit);
        }
        Ok(Some(progress))
    }
    pub async fn reconcile(&self, pool: &PgPool) -> Result<state::Reconciliation, Error> {
        Ok(state::reconcile(pool, &self.state, self.previous.as_ref()).await?)
    }
    pub fn into_run(self, progress: Progress) -> Result<Run, Error> {
        let sequence = self
            .previous
            .as_ref()
            .map_or(Some(1), |head| head.sequence.checked_add(1));
        if progress.version != 1
            || progress.fence != self.admission.fence
            || progress.bootstrap != self.admission.bootstrap
            || progress.head.next_open_unix != self.to
            || progress.head.checksum != digest(self.state.bytes())
            || Some(progress.head.sequence) != sequence
            || self.previous.as_ref().is_some_and(|head| {
                head.id != progress.head.id || head.identity_hash != progress.head.identity_hash
            })
        {
            return Err(Error::Invalid("commit_progress_binding"));
        }
        progress.read_token.validate()?;
        if progress.read_token.epoch != self.read_token.epoch
            || progress.read_token.revision.parse::<i64>().unwrap()
                < self.read_token.revision.parse::<i64>().unwrap()
        {
            return Err(Error::SourceChanged);
        }
        Ok(Run {
            admission: self.admission,
            checkpoint: RunCheckpoint::Encoded(self.state.bytes().to_vec()),
            cursor: self.to,
            head: Some(progress.head),
            read_token: progress.read_token,
        })
    }
}

#[cfg(test)]
mod tests;
