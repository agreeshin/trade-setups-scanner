//! Inactive native resistance carrier. No legacy writer or worker calls this.
//! The caller locks its authoritative controller, verifies source/permission
//! fences and appends the matching resistance_live checkpoint in the SAME tx.
//! Any error must roll back that entire transition. No pool/begin/commit API.
//! Do not admit live work until native delivery/rendering is implemented.
use crate::{
    DbError,
    resistance_live::{Identity, Scope, fixed},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_detector::{ResistanceShortConsumer, ResistanceShortSetup};
use setups_domain::{
    AdaptiveRecommendationSnapshot, RecommendationDirection,
    resistance::{
        RESISTANCE_SHORT_ALGORITHM_ID as ALGORITHM, RESISTANCE_SHORT_ALGORITHM_VERSION as VERSION,
    },
};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};

pub const RAW_KIND: &str = "resistance_short/v1";
const MAX_DETAILS_BYTES: usize = 16 * 1024;
const MAX_PAYLOAD_BYTES: usize = 32 * 1024;

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    ResourceLimit,
    IdentityConflict,
    PermissionDenied,
    Fixed(crate::resistance_live::Error),
    Database(DbError),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(code) => write!(f, "resistance carrier invalid: {code}"),
            Self::ResourceLimit => f.write_str("resistance carrier resource_limit"),
            Self::IdentityConflict => f.write_str("resistance carrier setup identity conflict"),
            Self::PermissionDenied => {
                f.write_str("resistance carrier fixed fence is stale or disabled")
            }
            Self::Fixed(error) => write!(f, "resistance carrier fixed fence: {error}"),
            Self::Database(error) => write!(f, "resistance carrier: {error}"),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(DbError::Sqlx(error)) => Some(error),
            Self::Database(error) => Some(error),
            Self::Fixed(error) => Some(error),
            _ => None,
        }
    }
}
impl From<DbError> for Error {
    fn from(error: DbError) -> Self {
        Self::Database(error)
    }
}
impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(DbError::Sqlx(error))
    }
}
impl From<crate::resistance_live::Error> for Error {
    fn from(error: crate::resistance_live::Error) -> Self {
        Self::Fixed(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Instrument {
    pub exchange: String,
    pub category: String,
    pub symbol: String,
}

/// Use PreparedState::identity(), the pre/post checkpoint cursors, and the
/// authorized adapter's exact instrument key. This is data binding, NOT a
/// permission token or a proof that a source read guard remains valid.
pub struct Transition<'a> {
    pub state: &'a Identity,
    pub instrument: &'a Instrument,
    pub from_open_unix: i64,
    pub next_open_unix: i64,
    pub observation_cutoff: i64,
    pub config_revision: Option<i64>,
    /// Exact token returned by fixed::bind_source_in/read_fence_in at admission.
    /// Required for fixed, forbidden for adaptive. Never reconstruct at send time.
    pub fixed_fence: Option<fixed::Fence>,
    pub external_name: &'a str,
    /// Full captured native recommendation envelope, not current mutable settings.
    pub recommendation: Option<&'a Value>,
}

/// One operation owns bounded JSON (details <=16 KiB, payload <=32 KiB,
/// fence <=16 KiB), <=4096 nodes/document and depth <=32. No cache/history.
/// Prepare outside the SQL transaction; drop after commit/reconciliation/error.
pub struct PreparedEvent {
    instrument: Instrument,
    owner_id: String,
    slot_id: Option<i64>,
    generation_id: Option<i64>,
    config_revision: Option<i64>,
    open: DateTime<Utc>,
    close: DateTime<Utc>,
    price: String,
    params: Value,
    details: Value,
    payload: Value,
    fixed_config: Option<Value>,
    fixed_fence: Option<fixed::Fence>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Persisted {
    Inserted {
        setup_id: i64,
    },
    /// First admission's presentation is retained. Never re-enqueue on retry.
    Existing {
        setup_id: i64,
    },
}

fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

// Bound depth/nodes before recursive serialization, bytes before cloning, and
// numeric exponent expansion before PostgreSQL jsonb::text materialization.
fn bounded_json(value: &Value, limit: usize) -> Result<(), Error> {
    fn shape(value: &Value, depth: usize, left: &mut usize) -> Result<(), Error> {
        if depth > 32 || *left == 0 {
            return Err(Error::ResourceLimit);
        }
        *left -= 1;
        match value {
            Value::Array(values) => {
                if values.len() > *left {
                    return Err(Error::ResourceLimit);
                }
                for value in values {
                    shape(value, depth + 1, left)?;
                }
            }
            Value::Object(values) => {
                if values.len() > *left {
                    return Err(Error::ResourceLimit);
                }
                for value in values.values() {
                    shape(value, depth + 1, left)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    struct Count {
        bytes: usize,
        max: usize,
    }
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.max.saturating_sub(self.bytes) {
                return Err(std::io::Error::other("resistance carrier resource_limit"));
            }
            self.bytes += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    fn exponents(value: &Value, left: &mut usize) -> Result<(), Error> {
        match value {
            Value::Number(number) => {
                let text = number.to_string();
                if let Some((_, exponent)) = text.split_once(['e', 'E']) {
                    let extra = exponent
                        .parse::<i64>()
                        .ok()
                        .and_then(i64::checked_abs)
                        .and_then(|value| usize::try_from(value).ok())
                        .and_then(|value| value.checked_add(2))
                        .filter(|value| *value <= *left)
                        .ok_or(Error::ResourceLimit)?;
                    *left -= extra;
                }
            }
            Value::Array(values) => {
                for value in values {
                    exponents(value, left)?;
                }
            }
            Value::Object(values) => {
                for value in values.values() {
                    exponents(value, left)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    shape(value, 0, &mut 4096)?;
    let mut count = Count {
        bytes: 0,
        max: limit / 2,
    };
    serde_json::to_writer(&mut count, value).map_err(|_| Error::ResourceLimit)?;
    // Whitespace in jsonb::text is covered by doubling compact JSON bytes.
    exponents(value, &mut (limit - count.bytes * 2))
}

impl PreparedEvent {
    pub fn new(transition: &Transition<'_>, setup: &ResistanceShortSetup) -> Result<Self, Error> {
        let state = transition.state;
        let instrument = transition.instrument;
        let source = &state.detector.source;
        if !valid_text(&state.owner_id, 120)
            || !valid_text(&state.instrument_key, 400)
            || !valid_text(&state.detector.consumer, 128)
            || [
                &source.venue,
                &source.instrument,
                &source.source,
                &source.snapshot,
            ]
            .iter()
            .any(|value| !valid_text(value, 128))
            || [
                &instrument.exchange,
                &instrument.category,
                &instrument.symbol,
            ]
            .iter()
            .any(|value| !valid_text(value, 128) || value.contains('/'))
            || state.instrument_key
                != format!(
                    "{}/{}/{}",
                    instrument.exchange, instrument.category, instrument.symbol
                )
            || source.venue != instrument.exchange
            || !valid_text(transition.external_name, 480)
            || transition.external_name.trim().is_empty()
            || transition.external_name.chars().count() > 120
        {
            return Err(Error::Invalid("identity_or_routing"));
        }
        if setup.algorithm_id != ALGORITHM
            || setup.algorithm_version != VERSION
            || state.algorithm_version != VERSION
            || setup.identity != state.detector
            || setup.params != state.params
        {
            return Err(Error::Invalid("source_or_config_binding"));
        }
        state
            .params
            .validate()
            .map_err(|_| Error::Invalid("params"))?;
        ResistanceShortConsumer::new(
            state.detector.clone(),
            state.params.clone(),
            state.bootstrap,
        )
        .map_err(|_| Error::Invalid("detector_identity_or_params"))?;
        if source.canonical_start < 0
            || transition.from_open_unix < source.canonical_start
            || transition.from_open_unix % 60 != 0
            || transition.next_open_unix % 60 != 0
            || transition.from_open_unix >= transition.next_open_unix
            || transition.next_open_unix > transition.observation_cutoff
            || transition.observation_cutoff > 4_102_444_800
            || setup.open_time_unix < transition.from_open_unix
            || setup.open_time_unix % 60 != 0
            || setup.open_time_unix.checked_add(60) != Some(setup.close_time_unix)
            || setup.close_time_unix > transition.next_open_unix
            || setup.close_time_unix < state.bootstrap.emission_floor()
            || setup.close_price.units() <= 0
            || setup.score < state.params.min_score
        {
            return Err(Error::Invalid("closed_signal_binding"));
        }
        // Native v1 ID contract. This pins the full typed params, never the
        // legacy AlgorithmParams fallback; detector-emitted IDs are tested here.
        let identity_bytes = serde_json::to_vec(&(
            ALGORITHM,
            VERSION,
            &setup.identity,
            &setup.params,
            setup.close_time_unix,
        ))
        .map_err(|_| Error::Invalid("setup_id"))?;
        if setup.id != format!("{:x}", Sha256::digest(identity_bytes)) {
            return Err(Error::Invalid("setup_id"));
        }
        let (slot_id, generation_id) = match state.scope {
            Scope::Fixed { generation }
                if generation > 0
                    && state.owner_id == "admin"
                    && transition.config_revision.is_none()
                    && transition.fixed_fence.is_some()
                    && transition.recommendation.is_none() =>
            {
                (None, None)
            }
            Scope::Adaptive {
                profile_id,
                generation_id,
            } if profile_id > 0
                && generation_id > 0
                && transition.fixed_fence.is_none()
                && transition
                    .config_revision
                    .is_some_and(|revision| revision > 0) =>
            {
                (Some(profile_id), Some(generation_id))
            }
            _ => return Err(Error::Invalid("scope")),
        };
        let params = serde_json::to_value(&setup.params).map_err(|_| Error::Invalid("params"))?;
        if let Some(slot) = slot_id {
            let recommendation = transition
                .recommendation
                .ok_or(Error::Invalid("recommendation_missing"))?;
            bounded_json(recommendation, MAX_DETAILS_BYTES)?;
            let snapshot: AdaptiveRecommendationSnapshot =
                serde_json::from_value(recommendation.clone())
                    .map_err(|_| Error::Invalid("recommendation"))?;
            let entry_time = snapshot
                .time_shift_minutes
                .checked_mul(60)
                .and_then(|shift| setup.close_time_unix.checked_add(shift));
            if snapshot.direction != RecommendationDirection::Short
                || snapshot.provenance.algorithm_id != ALGORITHM
                || snapshot.provenance.algorithm_version != VERSION
                || !snapshot.tp_pct.is_finite()
                || snapshot.tp_pct <= 0.0
                || !snapshot.sl_pct.is_finite()
                || snapshot.sl_pct <= 0.0
                || [snapshot.raw_r, snapshot.mean_r, snapshot.robust_score]
                    .iter()
                    .any(|value| !value.is_finite())
                || snapshot
                    .price_change_pct
                    .is_some_and(|value| !value.is_finite())
                || snapshot.time_shift_minutes < 0
                || entry_time.is_none()
                || snapshot.provenance.observation_cutoff > setup.close_time_unix
                || recommendation["params"] != params
                || recommendation["ownerId"] != state.owner_id
                || recommendation["slotId"] != slot
                || recommendation["generationId"].as_i64() != generation_id
                || recommendation["externalName"] != transition.external_name
                || recommendation["studyId"].as_i64().is_none_or(|id| id <= 0)
            {
                return Err(Error::Invalid("recommendation_binding"));
            }
        }
        let raw = serde_json::to_value(setup).map_err(|_| Error::Invalid("raw"))?;
        let mut binding = json!({"ownerId":state.owner_id,"instrumentKey":state.instrument_key,
            "scope":state.scope,"bootstrap":state.bootstrap,"configRevision":transition.config_revision});
        if let Some(fence) = &transition.fixed_fence {
            binding["resistanceFence"] = json!(fence);
        }
        let details = json!({"resistanceShort":{"version":1,"raw":raw,"binding":binding,
            "observationCutoff":transition.observation_cutoff}});
        let payload = json!({"rawKind":RAW_KIND,"instrument":instrument,"raw":raw,
            "resistanceContext":binding,"observationCutoff":transition.observation_cutoff,
            "recommendation":transition.recommendation,"externalName":transition.external_name});
        let fixed_config = slot_id.is_none().then(|| {
            json!({"algorithmVersion":VERSION,"params":params,
            "detectorIdentity":state.detector,"scope":state.scope,"bootstrap":state.bootstrap,
            "resistanceFence":transition.fixed_fence})
        });
        if let Some(config) = &fixed_config {
            if crate::telegram::resistance_fixed_fence(
                &state.owner_id,
                setup.close_time_unix,
                &payload,
                config,
            )
            .as_ref()
                != transition.fixed_fence.as_ref()
            {
                return Err(Error::Invalid("fixed_fence_binding"));
            }
        }
        bounded_json(&details, MAX_DETAILS_BYTES)?;
        bounded_json(&payload, MAX_PAYLOAD_BYTES)?;
        if let Some(fence) = &fixed_config {
            bounded_json(fence, MAX_DETAILS_BYTES)?;
        }
        Ok(Self {
            instrument: instrument.clone(),
            owner_id: state.owner_id.clone(),
            slot_id,
            generation_id,
            config_revision: transition.config_revision,
            open: DateTime::from_timestamp(setup.open_time_unix, 0)
                .ok_or(Error::Invalid("open_time"))?,
            close: DateTime::from_timestamp(setup.close_time_unix, 0)
                .ok_or(Error::Invalid("close_time"))?,
            price: setup.close_price.to_string(),
            params,
            details,
            payload,
            fixed_config,
            fixed_fence: transition.fixed_fence.clone(),
        })
    }
    pub fn payload(&self) -> &Value {
        &self.payload
    }
    pub fn details(&self) -> &Value {
        &self.details
    }
    pub fn fixed_config(&self) -> Option<&Value> {
        self.fixed_config.as_ref()
    }

    fn matches_existing(&self, saved: &Existing) -> bool {
        saved.algorithm_id == ALGORITHM
            && saved.algorithm_version == VERSION
            && saved.params == self.params
            && saved.close == self.close
            && saved.price == self.price
            && saved.generation_id == self.generation_id
            && saved.details["resistanceShort"]["raw"] == self.details["resistanceShort"]["raw"]
            && saved.details["resistanceShort"]["binding"]
                == self.details["resistanceShort"]["binding"]
    }
}

struct Existing {
    algorithm_id: String,
    algorithm_version: String,
    params: Value,
    close: DateTime<Utc>,
    price: String,
    generation_id: Option<i64>,
    details: Value,
}

/// Writes setup + both durable delivery channels in the caller's transaction.
/// Fences/checkpoint must be part of that transaction; this does not authorize
/// publication. A conflicting legacy/coarser key with another native ID fails
/// closed, rather than silently dropping a distinct consumer/source/config.
/// Fixed callers MUST first call fixed::state_permitted_in before checkpoint
/// CAS, preserving control SHARE -> source SHARE -> state/outbox lock order.
/// This function rechecks the supplied token, never manufactures a current one.
pub async fn persist_in(
    tx: &mut Transaction<'_, Postgres>,
    event: &PreparedEvent,
) -> Result<Persisted, Error> {
    if let Some(fence) = &event.fixed_fence {
        let current = fixed::read_fence_in(tx, &fence.instrument_key).await?;
        if current.is_none_or(|current| {
            current.fence != *fence || json!(current.control.params) != event.params
        }) {
            return Err(Error::PermissionDenied);
        }
    }
    let conflict = if event.slot_id.is_some() {
        "on conflict(adaptive_slot_id,exchange_code,category,symbol,open_time) where adaptive_slot_id is not null and algorithm_id not in ('triangles_bullish','triangles_bearish') do nothing returning id"
    } else {
        "on conflict(exchange_code,category,symbol,algorithm_id,algorithm_version,open_time) where adaptive_slot_id is null and fixed_profile_id is null and algorithm_id not in ('triangles_bullish','triangles_bearish') do nothing returning id"
    };
    let mut payload = std::borrow::Cow::Borrowed(&event.payload);
    if event.slot_id.is_none() {
        payload.to_mut()["fixedRecommendation"] = super::fixed_recommendation_in(tx, ALGORITHM).await?;
        bounded_json(&payload, MAX_PAYLOAD_BYTES)?;
    }
    let insert = format!(
        "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,external_name,adaptive_slot_id,adaptive_generation_id,recommendation,fixed_recommendation) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) {conflict}"
    );
    let recommendation = event
        .payload
        .get("recommendation")
        .filter(|value| !value.is_null());
    let id: Option<i32> = sqlx::query_scalar(&insert)
        .bind(&event.instrument.exchange)
        .bind(&event.instrument.category)
        .bind(&event.instrument.symbol)
        .bind(ALGORITHM)
        .bind(VERSION)
        .bind(&event.params)
        .bind(event.open)
        .bind(event.close)
        .bind(&event.price)
        .bind(&event.details)
        .bind(
            event.payload["externalName"]
                .as_str()
                .expect("prepared external name"),
        )
        .bind(event.slot_id)
        .bind(event.generation_id)
        .bind(recommendation)
        .bind(payload.get("fixedRecommendation"))
        .fetch_optional(&mut **tx)
        .await?;
    let Some(id) = id else {
        let row = sqlx::query("select id,algorithm_id,algorithm_version,params,close_time,close_price,adaptive_generation_id,details from live_setups where exchange_code=$1 and category=$2 and symbol=$3 and open_time=$4 and adaptive_slot_id is not distinct from $5 and ($5::bigint is not null or (algorithm_id=$6 and algorithm_version=$7)) for update")
            .bind(&event.instrument.exchange).bind(&event.instrument.category).bind(&event.instrument.symbol)
            .bind(event.open).bind(event.slot_id).bind(ALGORITHM).bind(VERSION).fetch_optional(&mut **tx).await?
            .ok_or(Error::IdentityConflict)?;
        let saved = Existing {
            algorithm_id: row.try_get("algorithm_id")?,
            algorithm_version: row.try_get("algorithm_version")?,
            params: row.try_get("params")?,
            close: row.try_get("close_time")?,
            price: row.try_get("close_price")?,
            generation_id: row.try_get("adaptive_generation_id")?,
            details: row
                .try_get::<Option<Value>, _>("details")?
                .unwrap_or(Value::Null),
        };
        if !event.matches_existing(&saved) {
            return Err(Error::IdentityConflict);
        }
        // No update/relabel/re-enqueue, including when its old outbox expired.
        return Ok(Persisted::Existing {
            setup_id: i64::from(row.try_get::<i32, _>("id")?),
        });
    };
    let expiry = super::notification_expiry(tx, event.close.timestamp()).await?;
    let expires_at = DateTime::from_timestamp(expiry, 0).ok_or(Error::Invalid("expiry"))?;
    sqlx::query("insert into adaptive_notification_outbox(setup_id,owner_id,algorithm_id,slot_id,generation_id,config_revision,fixed_config,raw_close_unix,expires_at,payload) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)")
        .bind(id).bind(&event.owner_id).bind(ALGORITHM).bind(event.slot_id).bind(event.generation_id)
        .bind(event.config_revision).bind(&event.fixed_config).bind(event.close.timestamp()).bind(expires_at)
        .bind(payload.as_ref()).execute(&mut **tx).await?;
    crate::telegram::enqueue(
        tx,
        crate::telegram::Enqueue {
            setup_id: id,
            owner_id: &event.owner_id,
            algorithm_id: ALGORITHM,
            slot_id: event.slot_id,
            generation_id: event.generation_id,
            config_revision: event.config_revision,
            fixed_config: event.fixed_config.as_ref(),
            raw_close_unix: event.close.timestamp(),
            expires_at_unix: expiry,
            payload: &payload,
        },
    )
    .await?;
    Ok(Persisted::Inserted {
        setup_id: i64::from(id),
    })
}

/// Checks immutable admission data, not current generation/private state.
/// Existing generic profile permission gates still run after this precheck.
fn adaptive_payload_matches(
    owner: &str, slot: Option<i64>, generation: Option<i64>, revision: Option<i64>,
    close: i64, payload: &Value,
) -> bool {
    let (Some(slot), Some(generation), Some(revision)) = (slot, generation, revision) else {
        return false;
    };
    if slot <= 0 || generation <= 0 || revision <= 0 || !valid_text(owner, 120)
        || bounded_json(payload, MAX_PAYLOAD_BYTES).is_err()
        || payload["rawKind"] != RAW_KIND || !payload["raw"].is_object()
        || !payload["instrument"].is_object() || !payload["recommendation"].is_object()
        || bounded_json(&payload["recommendation"], MAX_DETAILS_BYTES).is_err()
    { return false; }
    let Ok(raw) = serde_json::from_value::<ResistanceShortSetup>(payload["raw"].clone()) else {
        return false;
    };
    let Ok(instrument) = serde_json::from_value::<Instrument>(payload["instrument"].clone()) else {
        return false;
    };
    let binding = &payload["resistanceContext"];
    let Ok(scope) = serde_json::from_value::<Scope>(binding["scope"].clone()) else { return false; };
    let recommendation = &payload["recommendation"];
    let Ok(snapshot) = serde_json::from_value::<AdaptiveRecommendationSnapshot>(recommendation.clone()) else {
        return false;
    };
    let Ok(params) = serde_json::to_value(&raw.params) else { return false; };
    let Ok(id_bytes) = serde_json::to_vec(&(ALGORITHM, VERSION, &raw.identity, &raw.params, close)) else {
        return false;
    };
    raw.algorithm_id == ALGORITHM && raw.algorithm_version == VERSION
        && raw.close_time_unix == close && raw.open_time_unix.checked_add(60) == Some(close)
        && raw.id == format!("{:x}", Sha256::digest(id_bytes))
        && scope == (Scope::Adaptive { profile_id: slot, generation_id: generation })
        && binding["ownerId"] == owner && binding["configRevision"].as_i64() == Some(revision)
        && binding.get("resistanceFence").is_none()
        && binding["instrumentKey"] == format!("{}/{}/{}", instrument.exchange, instrument.category, instrument.symbol)
        && raw.identity.source.venue == instrument.exchange
        && recommendation["ownerId"] == owner && recommendation["slotId"].as_i64() == Some(slot)
        && recommendation["generationId"].as_i64() == Some(generation)
        && recommendation["studyId"].as_i64().is_some_and(|id| id > 0)
        && recommendation["externalName"] == payload["externalName"]
        && recommendation["params"] == params && snapshot.direction == RecommendationDirection::Short
        && snapshot.provenance.algorithm_id == ALGORITHM
        && snapshot.provenance.algorithm_version == VERSION
        && snapshot.provenance.observation_cutoff <= close && snapshot.time_shift_minutes >= 0
        && snapshot.time_shift_minutes.checked_mul(60).and_then(|shift| close.checked_add(shift)).is_some()
}

// Match the claimed job to its immutable saved setup, not mutable selection or
// retired private state. Original generation/control revision come from both.
const ADAPTIVE_SAVED_JOIN: &str = "join live_setups l on l.id=o.setup_id \
    join continuous_slots s on s.id=o.slot_id and s.owner_id=o.owner_id and s.algorithm_id=o.algorithm_id \
    join continuous_generations g on g.id=o.generation_id and g.slot_id=o.slot_id \
    and g.owner_id=o.owner_id and g.algorithm_id=o.algorithm_id";
const ADAPTIVE_SAVED_WHERE: &str = "o.id=$1 and o.lease_owner=$2 and o.lease_token=$3 \
    and o.owner_id=$4 and o.algorithm_id=$5 and o.setup_id::bigint=$6 \
    and o.slot_id=$7 and o.generation_id=$8 and o.config_revision=$9 \
    and o.raw_close_unix=$10 and o.payload=$11 and extract(epoch from o.expires_at)::bigint=$12 \
    and o.fixed_config is null and l.adaptive_slot_id=o.slot_id and l.adaptive_generation_id=o.generation_id \
    and l.algorithm_id=o.algorithm_id and l.algorithm_version=o.payload->'raw'->>'algorithmVersion' \
    and l.exchange_code=o.payload->'instrument'->>'exchange' \
    and l.category=o.payload->'instrument'->>'category' and l.symbol=o.payload->'instrument'->>'symbol' \
    and l.params=o.payload->'raw'->'params' and l.close_price=o.payload->'raw'->>'closePrice' \
    and l.open_time=to_timestamp((o.payload->'raw'->>'openTimeUnix')::bigint) \
    and l.close_time=to_timestamp(o.raw_close_unix) \
    and l.details->'resistanceShort'->'version'='1'::jsonb \
    and l.details->'resistanceShort'->'raw'=o.payload->'raw' \
    and l.details->'resistanceShort'->'binding'=o.payload->'resistanceContext' \
    and l.details->'resistanceShort'->'observationCutoff'=o.payload->'observationCutoff' \
    and l.recommendation=o.payload->'recommendation' and l.external_name=o.payload->>'externalName'";

pub(super) async fn adaptive_notification_binding(
    pool: &PgPool, worker: &str, job: &super::NotificationJob,
) -> Result<bool, DbError> {
    if job.algorithm_id != ALGORITHM || job.fixed_config.is_some() || !adaptive_payload_matches(&job.owner_id,
        job.slot_id, job.generation_id, job.config_revision, job.raw_close_unix, &job.payload) {
        return Ok(false);
    }
    let query = format!("select exists(select 1 from adaptive_notification_outbox o {ADAPTIVE_SAVED_JOIN} where {ADAPTIVE_SAVED_WHERE} and o.lease_until>clock_timestamp() and o.expires_at>=clock_timestamp())");
    sqlx::query_scalar(&query).bind(job.id).bind(worker).bind(job.lease_token)
        .bind(&job.owner_id).bind(&job.algorithm_id).bind(job.setup_id).bind(job.slot_id)
        .bind(job.generation_id).bind(job.config_revision).bind(job.raw_close_unix)
        .bind(&job.payload).bind(job.expires_at_unix).fetch_one(pool).await.map_err(Into::into)
}

pub(crate) async fn adaptive_telegram_binding(
    pool: &PgPool, worker: &str, job: &crate::telegram::TelegramJob,
) -> Result<bool, DbError> {
    if job.algorithm_id != ALGORITHM || job.fixed_config.is_some() || !adaptive_payload_matches(&job.owner_id,
        job.slot_id, job.generation_id, job.config_revision, job.raw_close_unix, &job.payload) {
        return Ok(false);
    }
    let query = format!("select exists(select 1 from telegram_delivery_outbox o {ADAPTIVE_SAVED_JOIN} where {ADAPTIVE_SAVED_WHERE} and o.lease_until>clock_timestamp() and o.expires_at>=date_trunc('second',clock_timestamp()) and o.delivery_id=$13 and o.wire_version=$14 and o.settings_revision=$15 and o.endpoint_url=$16)");
    sqlx::query_scalar(&query).bind(job.id).bind(worker).bind(job.lease_token)
        .bind(&job.owner_id).bind(&job.algorithm_id).bind(job.setup_id).bind(job.slot_id)
        .bind(job.generation_id).bind(job.config_revision).bind(job.raw_close_unix)
        .bind(&job.payload).bind(job.expires_at_unix).bind(&job.delivery_id).bind(job.wire_version)
        .bind(job.settings_revision).bind(&job.endpoint_url).fetch_one(pool).await.map_err(Into::into)
}

/// Native fixed Web Push gate. Validate captured raw/config, then hold durable
/// control/source locks through the exact leased-row read. No transport here.
pub(super) async fn notification_permitted(
    pool: &PgPool,
    worker: &str,
    job: &super::NotificationJob,
) -> Result<bool, DbError> {
    super::validate_worker(worker)?;
    if job.slot_id.is_some() || job.generation_id.is_some() || job.config_revision.is_some() {
        return Ok(false);
    }
    let Some(config) = &job.fixed_config else {
        return Ok(false);
    };
    let Some(fence) = crate::telegram::resistance_fixed_fence(
        &job.owner_id,
        job.raw_close_unix,
        &job.payload,
        config,
    ) else {
        return Ok(false);
    };
    let mut tx = pool.begin().await?;
    let allowed = fixed::notification_permitted_in(&mut tx, &fence)
        .await
        .map_err(|error| match error {
            crate::resistance_live::Error::Sqlx(error) => DbError::Sqlx(error),
            error => DbError::Json(error.to_string()),
        })?;
    let leased = if allowed {
        sqlx::query_scalar("select exists(select 1 from adaptive_notification_outbox where id=$1 and lease_owner=$2 and lease_token=$3 and lease_until>clock_timestamp() and expires_at>=clock_timestamp() and fixed_config=$4 and payload=$5 and owner_id=$6 and algorithm_id=$7 and setup_id::bigint=$8 and raw_close_unix=$9 and extract(epoch from expires_at)::bigint=$10 and slot_id is null and generation_id is null and config_revision is null)")
            .bind(job.id).bind(worker).bind(job.lease_token).bind(config).bind(&job.payload).bind(&job.owner_id)
            .bind(&job.algorithm_id).bind(job.setup_id).bind(job.raw_close_unix).bind(job.expires_at_unix).fetch_one(&mut *tx).await?
    } else {
        false
    };
    tx.commit().await?;
    Ok(leased)
}

#[cfg(test)]
mod sql_tests;
#[cfg(test)]
mod tests;
