//! Saved native Continuous original only. No execution Source, current profile,
//! market input, reconstruction, fit or persistent cache is admitted here.
use crate::{
    DbError,
    expectancy::{
        self, ArtifactIdentity,
        resistance::{self, NativeOriginalProof, NativeOriginalReference},
    },
    study_display::DisplayDay,
};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use setups_domain::expectancy::ExpectancyArtifact;
use sqlx::{PgPool, Row};

const MAX_SOURCE: i64 = 8 * 1024 * 1024;
const MAX_DAYS: usize = 7322;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    StudyNotFound,
    SourceNotCompleted,
    LegacyUnavailable,
    InvalidTimeZone,
    SourceMismatch,
    BudgetExceeded,
    ReferenceInvalid,
    ReferenceMissing,
    ArtifactMissingOrForeign,
    ArchiveMissing,
    ProjectionInvalid,
}
impl Reason {
    pub fn code(self) -> &'static str {
        match self {
            Self::StudyNotFound => "study_not_found",
            Self::SourceNotCompleted => "native_original_source_not_completed",
            Self::LegacyUnavailable => "original_outcomes_not_persisted",
            Self::InvalidTimeZone => "invalid_time_zone",
            Self::SourceMismatch => "native_original_source_mismatch",
            Self::BudgetExceeded => "native_original_read_budget_exceeded",
            Self::ReferenceInvalid => "native_original_reference_invalid",
            Self::ReferenceMissing => "native_original_reference_missing",
            Self::ArtifactMissingOrForeign => "native_original_artifact_missing_or_foreign",
            Self::ArchiveMissing => "native_original_archive_missing",
            Self::ProjectionInvalid => "native_original_projection_invalid",
        }
    }
}
#[derive(Debug)]
pub enum Error {
    Invalid(Reason),
    Storage(DbError),
    Proof(DbError),
    Archive(DbError),
}
impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid(reason) => reason.code(),
            Self::Storage(_) => "study_actual_storage_unavailable",
            Self::Proof(_) => "native_original_proof_invalid",
            Self::Archive(_) => "native_original_archive_invalid",
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(e) | Self::Proof(e) | Self::Archive(e) => Some(e),
            Self::Invalid(_) => None,
        }
    }
}
impl From<sqlx::Error> for Error {
    fn from(e: sqlx::Error) -> Self {
        Self::Storage(DbError::Sqlx(e))
    }
}
fn invalid(reason: Reason) -> Error {
    Error::Invalid(reason)
}
fn zone_shape(zone: &str) -> Result<(), Error> {
    if zone.is_empty() || zone.len() > 128 || !zone.is_ascii() {
        return Err(invalid(Reason::InvalidTimeZone));
    }
    Ok(())
}

#[derive(Debug)]
pub enum Read {
    NotContinuous,
    Unavailable {
        reason: Reason,
        actual_row: Option<Value>,
    },
    Available {
        source: SavedOriginal,
        actual_row: Option<Value>,
    },
}

/// Owns <=8 MiB source documents during validation, <=1 MiB numerical data,
/// <=7322 observed day scalars after validation. Raw <=32 MiB/100k minutes are
/// operation-local to the canonical verifier and are not retained in this DTO.
#[derive(Debug)]
pub struct SavedOriginal {
    pub study_id: i64,
    pub generation_id: i64,
    pub artifact_id: i64,
    pub source_identity: String,
    pub archive_identity: String,
    pub execution_started_at: DateTime<Utc>,
    pub research_period_end: i64,
    pub observation_cutoff: i64,
    pub gate_passed: bool,
    pub raw_replay_available: bool,
    pub artifact: ExpectancyArtifact,
    pub proof: NativeOriginalProof,
    pub time_zone: String,
    pub start_day_unix: i64,
    pub daily: Vec<DisplayDay>,
}

struct Documents {
    spec: Value,
    search: Value,
    gate: Value,
    replay: Value,
    identity: ArtifactIdentity,
    numerical: Value,
}

fn availability(
    study: &str,
    generation: &str,
    reference: bool,
    native_asset: bool,
) -> Result<Option<Reason>, Error> {
    if study != "completed" || generation != "completed" {
        return Ok(Some(Reason::SourceNotCompleted));
    }
    if reference {
        return Ok(None);
    }
    if native_asset {
        return Err(invalid(Reason::ReferenceMissing));
    }
    Ok(Some(Reason::LegacyUnavailable))
}

fn validate_documents(
    owner: &str,
    study: i64,
    generation: i64,
    slot: i64,
    cutoff: i64,
    study_md5: &str,
    key: &str,
    accepted: bool,
    docs: &Documents,
) -> Result<NativeOriginalProof, Error> {
    let identity = &docs.identity;
    if identity.owner_id != owner
        || identity.study_id != study
        || identity.generation_id != generation
        || identity.slot_id != slot
        || expectancy::artifact_key(identity).map_err(Error::Proof)? != key
    {
        return Err(invalid(Reason::SourceMismatch));
    }
    let reference: NativeOriginalReference =
        serde_json::from_value(docs.replay["nativeOriginal"].clone())
            .map_err(|_| invalid(Reason::ReferenceInvalid))?;
    let proof = resistance::validate_source(
        identity,
        &docs.numerical,
        &docs.spec,
        &docs.search,
        &docs.replay,
        study_md5,
        cutoff,
    )
    .map_err(Error::Proof)?;
    if reference.version != 1
        || reference.kernel != resistance::KERNEL
        || reference.artifact_key != key
        || reference.minutes_sha256 != proof.minutes_sha256
    {
        return Err(invalid(Reason::ReferenceInvalid));
    }
    let selected = docs.gate["analytics"]["winner"]
        .get("recommendation")
        .filter(|v| !v.is_null())
        .cloned();
    let gate = crate::continuous::recovery::Gate {
        accepted,
        mean: docs.gate["analytics"]["winner"]["mean_score"].as_f64(),
        selected,
        result: docs.gate.clone(),
    };
    if resistance::validate_saved_gate(identity, &docs.numerical, &gate).map_err(Error::Proof)?
        != proof
    {
        return Err(invalid(Reason::SourceMismatch));
    }
    Ok(proof)
}

fn validate_days(days: &[DisplayDay], artifact: &ExpectancyArtifact) -> Result<(), Error> {
    if days.len() > MAX_DAYS {
        return Err(invalid(Reason::BudgetExceeded));
    }
    let cell = artifact
        .selected_cell
        .as_ref()
        .ok_or_else(|| invalid(Reason::ProjectionInvalid))?;
    let payoff = artifact.source.tp_pct / artifact.source.sl_pct;
    let (mut tp, mut sl, mut previous) = (0u64, 0u64, None);
    for day in days {
        let expected = day.tp_count as f64 * payoff - day.sl_count as f64;
        if !day.sum_r.is_finite()
            || day.tp_count.checked_add(day.sl_count) != Some(day.closed_count)
            || previous.is_some_and(|at| at >= day.day_unix)
            || day.mean_r != (day.closed_count > 0).then(|| day.sum_r / day.closed_count as f64)
            || (day.sum_r - expected).abs()
                > 1e-10 * expected.abs().max(day.closed_count as f64).max(1.0)
        {
            return Err(invalid(Reason::ProjectionInvalid));
        }
        tp = tp
            .checked_add(day.tp_count)
            .ok_or_else(|| invalid(Reason::ProjectionInvalid))?;
        sl = sl
            .checked_add(day.sl_count)
            .ok_or_else(|| invalid(Reason::ProjectionInvalid))?;
        previous = Some(day.day_unix);
    }
    if (tp, sl) != (cell.tp_count, cell.sl_count) {
        return Err(invalid(Reason::ProjectionInvalid));
    }
    Ok(())
}

pub async fn load(pool: &PgPool, owner: &str, study: i64, zone: &str) -> Result<Read, Error> {
    zone_shape(zone)?;
    let mut tx = pool.begin().await?;
    sqlx::query("set transaction isolation level repeatable read, read only")
        .execute(&mut *tx)
        .await?;
    sqlx::query("set local statement_timeout='5000'")
        .execute(&mut *tx)
        .await?;
    // This small discriminator never transfers documents for other algorithms
    // or Manual studies. All subsequent facts use this same owned snapshot.
    let header=sqlx::query("select algorithm_id,origin,status,continuous_generation_id,continuous_slot_id from optimization_studies where id=$1 and owner_id=$2")
        .bind(study).bind(owner).fetch_optional(&mut *tx).await?;
    let Some(header) = header else {
        return Ok(Read::Unavailable {
            reason: Reason::StudyNotFound,
            actual_row: None,
        });
    };
    if header.try_get::<String, _>("algorithm_id")? != "resistance_short"
        || header.try_get::<String, _>("origin")? != "continuous"
    {
        return Ok(Read::NotContinuous);
    }
    let zone_valid: bool =
        sqlx::query_scalar("select exists(select 1 from pg_timezone_names where name=$1)")
            .bind(zone)
            .fetch_one(&mut *tx)
            .await?;
    if !zone_valid {
        return Err(invalid(Reason::InvalidTimeZone));
    }
    // Preserve the existing actual envelope, without executing/merging actual
    // diagnostics. An oversized head is not silently treated as absent.
    let head = format!(
        "select case when octet_length(data::text)<={MAX_SOURCE} then data end from ({}) owned(data)",
        crate::study_actual::head_sql()
    );
    let actual_row = match sqlx::query_scalar::<_, Option<Value>>(&head)
        .bind(owner)
        .bind(study)
        .fetch_optional(&mut *tx)
        .await?
    {
        Some(None) => return Err(invalid(Reason::BudgetExceeded)),
        Some(Some(row)) => Some(row),
        None => None,
    };
    let generation = header
        .try_get::<Option<i64>, _>("continuous_generation_id")?
        .ok_or_else(|| invalid(Reason::SourceMismatch))?;
    let slot = header
        .try_get::<Option<i64>, _>("continuous_slot_id")?
        .ok_or_else(|| invalid(Reason::SourceMismatch))?;
    let row=sqlx::query("select g.status,g.algorithm_id,g.accepted,g.observation_cutoff,g.execution_started_at,g.expectancy_artifact_id,g.replay_batch_id,g.spec=s.spec spec_same,md5(s.spec::text||coalesce(s.result::text,'null')) study_identity,coalesce(g.replay_manifest ? 'nativeOriginal',false) reference_present,exists(select 1 from study_expectancy_artifacts x left join study_original_outcomes z on z.artifact_id=x.id where x.owner_id=s.owner_id and x.source_generation_id=g.id and ((x.identity->'provenance') ? 'nativeContinuousOriginal' or z.kernel='original-resistance-continuous-close-1')) native_asset_present,a.id artifact_id,a.artifact_key,a.revision_key,a.source_generation_id,a.source_study_id,a.source_slot_id,b.id batch_id,b.origin batch_origin,b.continuous_generation_id batch_generation,b.expectancy_artifact_id batch_artifact,o.artifact_id ledger_id,array[octet_length(s.spec::text),octet_length(s.result::text),octet_length(g.result::text),octet_length((g.replay_manifest->'origin')::text),octet_length((g.replay_manifest->'nativeOriginal')::text),octet_length(a.identity::text),octet_length(a.numerical_snapshot::text),octet_length(o.utc_daily::text),octet_length(o.minutes::text),o.payload_bytes]::bigint[] sizes,case when jsonb_typeof(o.utc_daily)='array' then jsonb_array_length(o.utc_daily) else -1 end utc_count,case when jsonb_typeof(o.minutes)='array' then jsonb_array_length(o.minutes) else -1 end minute_count from optimization_studies s join continuous_generations g on g.id=s.continuous_generation_id and g.owner_id=s.owner_id and g.study_id=s.id and g.slot_id=s.continuous_slot_id left join study_expectancy_artifacts a on a.id=g.expectancy_artifact_id and a.owner_id=s.owner_id left join replay_batches b on b.id=g.replay_batch_id and b.owner_id=s.owner_id left join study_original_outcomes o on o.artifact_id=a.id where s.id=$1 and s.owner_id=$2 and g.id=$3 and g.slot_id=$4")
        .bind(study).bind(owner).bind(generation).bind(slot).fetch_optional(&mut *tx).await?
        .ok_or_else(||invalid(Reason::SourceMismatch))?;
    if row.try_get::<String, _>("algorithm_id")? != "resistance_short"
        || !row.try_get::<bool, _>("spec_same")?
    {
        return Err(invalid(Reason::SourceMismatch));
    }
    if let Some(reason) = availability(
        &header.try_get::<String, _>("status")?,
        &row.try_get::<String, _>("status")?,
        row.try_get("reference_present")?,
        row.try_get("native_asset_present")?,
    )? {
        return Ok(Read::Unavailable { reason, actual_row });
    }
    let artifact_id = row
        .try_get::<Option<i64>, _>("artifact_id")?
        .ok_or_else(|| invalid(Reason::ArtifactMissingOrForeign))?;
    if row.try_get::<Option<i64>, _>("source_generation_id")? != Some(generation)
        || row.try_get::<Option<i64>, _>("source_study_id")? != Some(study)
        || row.try_get::<Option<i64>, _>("source_slot_id")? != Some(slot)
        || row.try_get::<Option<String>, _>("revision_key")?.as_deref() != Some("original")
        || row.try_get::<Option<i32>, _>("batch_id")?
            != row.try_get::<Option<i32>, _>("replay_batch_id")?
        || row.try_get::<Option<String>, _>("batch_origin")?.as_deref() != Some("continuous")
        || row.try_get::<Option<i64>, _>("batch_generation")? != Some(generation)
        || row.try_get::<Option<i64>, _>("batch_artifact")? != Some(artifact_id)
    {
        return Err(invalid(Reason::SourceMismatch));
    }
    if row.try_get::<Option<i64>, _>("ledger_id")? != Some(artifact_id) {
        return Err(invalid(Reason::ArchiveMissing));
    }
    // Caps precede decoding, including the canonical verifier's UTC field.
    let sizes: Vec<Option<i64>> = row.try_get("sizes")?;
    let limits = [
        MAX_SOURCE,
        MAX_SOURCE,
        MAX_SOURCE,
        32768,
        4096,
        expectancy::MAX_IDENTITY_BYTES as i64,
        expectancy::MAX_NUMERICAL_BYTES as i64,
        4 * 1024 * 1024,
        32 * 1024 * 1024,
        32 * 1024 * 1024,
    ];
    if sizes.len() != limits.len()
        || sizes
            .iter()
            .zip(limits)
            .any(|(size, max)| size.is_none_or(|n| n < 0 || n > max))
        || !(0..=7322).contains(&row.try_get::<i32, _>("utc_count")?)
        || !(0..=100000).contains(&row.try_get::<i32, _>("minute_count")?)
    {
        return Err(invalid(Reason::BudgetExceeded));
    }
    let raw_replay_available:bool=sqlx::query_scalar("select exists(select 1 from replay_runs r where r.owner_id=$1 and r.origin='continuous' and r.batch_id=$2)")
        .bind(owner).bind(row.try_get::<Option<i32>,_>("replay_batch_id")?).fetch_one(&mut *tx).await?;
    let cutoff: i64 = row.try_get("observation_cutoff")?;
    let started: DateTime<Utc> = row
        .try_get::<Option<DateTime<Utc>>, _>("execution_started_at")?
        .ok_or_else(|| invalid(Reason::SourceMismatch))?;
    let accepted: bool = row.try_get("accepted")?;
    let study_md5: String = row.try_get("study_identity")?;
    let key: String = row.try_get("artifact_key")?;
    drop(row);
    drop(header);
    let row=sqlx::query("select s.spec,s.result search_result,g.result gate,jsonb_build_object('format',g.replay_manifest->'format','origin',g.replay_manifest->'origin','nativeOriginal',g.replay_manifest->'nativeOriginal') replay,a.identity,a.numerical_snapshot,o.utc_daily from optimization_studies s join continuous_generations g on g.id=s.continuous_generation_id and g.owner_id=s.owner_id join study_expectancy_artifacts a on a.id=g.expectancy_artifact_id and a.owner_id=s.owner_id join study_original_outcomes o on o.artifact_id=a.id where s.id=$1 and s.owner_id=$2 and g.id=$3 and a.id=$4")
        .bind(study).bind(owner).bind(generation).bind(artifact_id).fetch_one(&mut *tx).await?;
    let docs = Documents {
        spec: row.try_get("spec")?,
        search: row.try_get("search_result")?,
        gate: row.try_get("gate")?,
        replay: row.try_get("replay")?,
        identity: serde_json::from_value(row.try_get("identity")?)
            .map_err(|e| Error::Proof(DbError::Json(e.to_string())))?,
        numerical: row.try_get("numerical_snapshot")?,
    };
    let proof = validate_documents(
        owner, study, generation, slot, cutoff, &study_md5, &key, accepted, &docs,
    )?;
    let artifact: ExpectancyArtifact = serde_json::from_value(docs.numerical.clone())
        .map_err(|e| Error::Proof(DbError::Json(e.to_string())))?;
    let end = docs.identity.to_unix;
    let utc: Vec<DisplayDay> = row
        .try_get::<sqlx::types::Json<Vec<DisplayDay>>, _>("utc_daily")?
        .0;
    drop(row);
    drop(docs);
    // Same transaction, same artifact ID: raw bytes, exact pair/counts, true
    // native kernel and hash-bound UTC projection, not a kernel whitelist.
    crate::study_display::verify_native_continuous_in(&mut tx, artifact_id, &proof.minutes_sha256)
        .await
        .map_err(Error::Archive)?;
    let daily = if zone == "UTC" {
        utc
    } else {
        drop(utc);
        let rows=sqlx::query("with p as (select (x->>'signalCloseUnix')::bigint signal,(x->>'sumR')::float8 sum_r,(x->>'closedCount')::bigint closed,(x->>'tpCount')::bigint tp,(x->>'slCount')::bigint sl from study_original_outcomes o cross join lateral jsonb_array_elements(o.minutes) x where o.artifact_id=$1), d as (select timezone($2,to_timestamp(signal))::date as local_day,sum(sum_r)::float8 sum_r,sum(closed)::bigint closed,sum(tp)::bigint tp,sum(sl)::bigint sl from p group by 1), calendar as (select generate_series(min(local_day)::timestamp,max(local_day)::timestamp,interval '1 day')::date as local_day from d) select calendar.local_day::text as date,study_local_day_start($2,calendar.local_day) day_unix,coalesce(d.sum_r,0)::float8 sum_r,coalesce(d.closed,0)::bigint closed,coalesce(d.tp,0)::bigint tp,coalesce(d.sl,0)::bigint sl from calendar left join d using(local_day) order by calendar.local_day limit 7323")
            .bind(artifact_id).bind(zone).fetch_all(&mut *tx).await?;
        if rows.len() > MAX_DAYS {
            return Err(invalid(Reason::BudgetExceeded));
        }
        rows.into_iter()
            .map(|r| {
                let closed = u64::try_from(r.try_get::<i64, _>("closed")?)
                    .map_err(|_| invalid(Reason::ProjectionInvalid))?;
                let sum: f64 = r.try_get("sum_r")?;
                Ok(DisplayDay {
                    day_unix: r.try_get("day_unix")?,
                    date: r.try_get("date")?,
                    sum_r: sum,
                    mean_r: (closed > 0).then(|| sum / closed as f64),
                    closed_count: closed,
                    tp_count: u64::try_from(r.try_get::<i64, _>("tp")?)
                        .map_err(|_| invalid(Reason::ProjectionInvalid))?,
                    sl_count: u64::try_from(r.try_get::<i64, _>("sl")?)
                        .map_err(|_| invalid(Reason::ProjectionInvalid))?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?
    };
    validate_days(&daily, &artifact)?;
    let start_day_unix: i64 = sqlx::query_scalar(
        "select study_local_day_start($1,timezone($1,to_timestamp($2::bigint))::date)",
    )
    .bind(zone)
    .bind(end)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Read::Available {
        source: SavedOriginal {
            study_id: study,
            generation_id: generation,
            artifact_id,
            source_identity: study_md5,
            archive_identity: format!("{key}:{}", proof.minutes_sha256),
            execution_started_at: started,
            research_period_end: end,
            observation_cutoff: cutoff,
            gate_passed: accepted,
            raw_replay_available,
            artifact,
            proof,
            time_zone: zone.into(),
            start_day_unix,
            daily,
        },
        actual_row,
    })
}

#[cfg(test)]
#[path = "native_original_reader_tests.rs"]
mod tests;
