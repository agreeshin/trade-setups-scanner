//! Fixed-only controller metadata. Every writer follows the existing gate and
//! storage lock. A record owns no checkpoint bytes; active references own those.
use super::{Fence, Snapshot, notification_permitted_in};
use crate::resistance_live::{self as state, Error, Head, Identity, Role, Scope, StoredState};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use setups_detector::ResistanceBootstrap;
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Admission {
    pub version: u16,
    pub fence: Fence,
    pub bootstrap: ResistanceBootstrap,
    pub reconstruction_cutoff: i64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stamp {
    pub revision: i64,
    pub head: Option<Head>,
}
pub struct Record {
    pub stamp: Stamp,
    pub instrument_id: i64,
    pub admission: Admission,
    pub progress: Option<Value>,
    pub identity: Option<Identity>,
}
fn bounded(value: &Value) -> Result<(), Error> {
    if serde_json::to_vec(value)
        .map_err(|_| Error::Invalid("fixed_progress"))?
        .len()
        > 4096
    {
        return Err(Error::ResourceLimit);
    }
    Ok(())
}
fn progress_head(value: &Value) -> Result<Head, Error> {
    serde_json::from_value(value["head"].clone()).map_err(|_| Error::CorruptState)
}
fn validate_admission(value: &Admission, instrument: &str) -> Result<(), Error> {
    if value.version != 1
        || value.fence.version != 1
        || value.fence.generation <= 0
        || value.fence.source.generation <= 0
        || value.fence.instrument_key != instrument
        || value.bootstrap.emission_floor() < 0
        || value.bootstrap.emission_floor() % 60 != 0
        || value.reconstruction_cutoff < 0
        || value.reconstruction_cutoff % 60 != 0
        || value.reconstruction_cutoff > value.bootstrap.emission_floor()
        || !matches!(value.bootstrap, ResistanceBootstrap::CausalWarmup { .. })
    {
        return Err(Error::Invalid("fixed_admission"));
    }
    bounded(&serde_json::to_value(value).map_err(|_| Error::Invalid("fixed_admission"))?)
}
fn validate_progress(
    value: &Value,
    admission: &Admission,
    identity: &Identity,
    next: &Head,
) -> Result<(), Error> {
    bounded(value)?;
    if value["version"] != 1
        || progress_head(value)? != *next
        || value["fence"]
            != serde_json::to_value(&admission.fence).map_err(|_| Error::CorruptState)?
        || value["bootstrap"]
            != serde_json::to_value(admission.bootstrap).map_err(|_| Error::CorruptState)?
        || identity.owner_id != "admin"
        || identity.scope
            != (Scope::Fixed {
                generation: admission.fence.generation,
            })
        || identity.instrument_key != admission.fence.instrument_key
        || identity.bootstrap != admission.bootstrap
        || identity.detector.consumer != admission.fence.consumer_id("admin")?
        || super::Source::from_detector(&identity.detector)?.hash() != admission.fence.source.hash
    {
        return Err(Error::CorruptState);
    }
    Ok(())
}
fn decode(row: PgRow) -> Result<Record, Error> {
    let instrument: String = row.try_get("instrument_key")?;
    let admission: Admission =
        serde_json::from_value(row.try_get("admission")?).map_err(|_| Error::CorruptState)?;
    validate_admission(&admission, &instrument)?;
    let progress: Option<Value> = row.try_get("progress")?;
    let state_id: Option<i64> = row.try_get("state_id")?;
    let active: Option<i64> = row.try_get("active_id")?;
    if state_id != active {
        return Err(Error::CorruptState);
    }
    let (head, identity) = if let Some(value) = &progress {
        let identity: Identity =
            serde_json::from_value(row.try_get("identity")?).map_err(|_| Error::CorruptState)?;
        let head = state::head(&row)?;
        if Some(head.id) != state_id || row.try_get::<bool, _>("retired")? {
            return Err(Error::CorruptState);
        }
        validate_progress(value, &admission, &identity, &head)?;
        (Some(head), Some(identity))
    } else {
        if state_id.is_some() {
            return Err(Error::CorruptState);
        }
        (None, None)
    };
    Ok(Record {
        stamp: Stamp {
            revision: row.try_get("revision")?,
            head,
        },
        instrument_id: row.try_get("instrument_id")?,
        admission,
        progress,
        identity,
    })
}
/// Metadata and head/reference are read in one MVCC snapshot. Payload is loaded
/// only for a matching current admission, avoiding old/new checkpoint copies.
pub async fn load(pool: &PgPool, instrument: &str) -> Result<Option<Record>, Error> {
    sqlx::query("select c.instrument_key,c.instrument_id,c.revision,c.admission,c.progress,c.state_id,r.state_id active_id,s.id,s.identity,s.identity_hash,s.sequence,s.next_open_unix,s.checksum,s.retired from resistance_fixed_progress c left join resistance_live_states s on s.id=c.state_id left join resistance_live_references r on r.owner_id=c.owner_id and r.lane_key=c.lane_key and r.instrument_key=c.instrument_key and r.role='active' where c.instrument_key=$1")
        .bind(instrument).fetch_optional(pool).await?.map(decode).transpose()
}
pub async fn load_state(pool: &PgPool, record: &Record) -> Result<Option<StoredState>, Error> {
    let Some(identity) = &record.identity else {
        return Ok(None);
    };
    let saved = match state::load(pool, identity).await {
        Ok(Some(saved)) => saved,
        Ok(None) | Err(Error::Retired) => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok((Some(&saved.head) == record.stamp.head.as_ref()).then_some(saved))
}

/// Publication watermark only, never a warmup origin. The caller has admitted
/// the current source under its exclusive source-row lock. Existing native
/// writers hold control/source SHARE through commit, so this observes their
/// final fixed signal before the durable new admission can cross the boundary.
pub async fn publication_floor_in(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &Snapshot,
    normal: i64,
) -> Result<i64, Error> {
    use setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID;
    if normal < 0 || normal % 60 != 0 || !notification_permitted_in(tx, &snapshot.fence).await? {
        return Err(Error::Invalid("publication_admission"));
    }
    state::lock(tx).await?;
    let [exchange, category, symbol] = super::instrument_parts(&snapshot.fence.instrument_key)?;
    let row=sqlx::query("select open_time,close_time,details from live_setups where exchange_code=$1 and category=$2 and symbol=$3 and algorithm_id=$4 and algorithm_version=$5 and adaptive_slot_id is null order by open_time desc limit 1")
        .bind(exchange).bind(category).bind(symbol).bind(RESISTANCE_SHORT_ALGORITHM_ID).bind(&snapshot.fence.algorithm_version)
        .fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(normal);
    };
    let open: chrono::DateTime<chrono::Utc> = row.try_get("open_time")?;
    let close: chrono::DateTime<chrono::Utc> = row.try_get("close_time")?;
    let details: Value = row.try_get("details")?;
    let raw: setups_detector::ResistanceShortSetup =
        serde_json::from_value(details["resistanceShort"]["raw"].clone())
            .map_err(|_| Error::CorruptState)?;
    let scope: Scope =
        serde_json::from_value(details["resistanceShort"]["binding"]["scope"].clone())
            .map_err(|_| Error::CorruptState)?;
    if open.timestamp_subsec_nanos() != 0
        || close.timestamp_subsec_nanos() != 0
        || close.timestamp() < 0
        || close.timestamp() % 60 != 0
        || open.timestamp().checked_add(60) != Some(close.timestamp())
        || raw.open_time_unix != open.timestamp()
        || raw.close_time_unix != close.timestamp()
        || raw.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID
        || raw.algorithm_version != snapshot.fence.algorithm_version
        || !matches!(scope, Scope::Fixed { .. })
        || details["resistanceShort"]["binding"]["ownerId"] != "admin"
        || details["resistanceShort"]["binding"]["instrumentKey"] != snapshot.fence.instrument_key
    {
        return Err(Error::CorruptState);
    }
    Ok(normal.max(
        close
            .timestamp()
            .checked_add(60)
            .ok_or(Error::Invalid("publication_floor_overflow"))?,
    ))
}
async fn current_in(
    tx: &mut Transaction<'_, Postgres>,
    instrument: &str,
) -> Result<Option<(Stamp, Admission, i64)>, Error> {
    let row=sqlx::query("select revision,admission,progress,instrument_id from resistance_fixed_progress where instrument_key=$1 for update")
        .bind(instrument).fetch_optional(&mut **tx).await?;
    row.map(|row| {
        let value: Option<Value> = row.try_get("progress")?;
        let head = value.as_ref().map(progress_head).transpose()?;
        let admission =
            serde_json::from_value(row.try_get("admission")?).map_err(|_| Error::CorruptState)?;
        Ok((
            Stamp {
                revision: row.try_get("revision")?,
                head,
            },
            admission,
            row.try_get("instrument_id")?,
        ))
    })
    .transpose()
}
/// Install/roll over the durable floor before any history I/O. Once a strictly
/// newer fixed fence owns the record, unreferenced old private state can be
/// retired/reclaimed; frozen setups, outboxes and research data are untouched.
pub async fn admit_in(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &Snapshot,
    instrument_id: i64,
    expected: Option<&Stamp>,
    admission: &Admission,
) -> Result<bool, Error> {
    validate_admission(admission, &snapshot.fence.instrument_key)?;
    if admission.fence != snapshot.fence
        || !(1..=i64::from(i32::MAX)).contains(&instrument_id)
        || !notification_permitted_in(tx, &snapshot.fence).await?
    {
        return Ok(false);
    }
    state::lock(tx).await?;
    let current = current_in(tx, &snapshot.fence.instrument_key).await?;
    if current.as_ref().map(|(stamp, _, _)| stamp) != expected {
        return Ok(false);
    }
    if let Some((_, saved, id)) = &current {
        if saved.fence == admission.fence {
            return Ok(*id == instrument_id && saved == admission);
        }
        if saved.fence.generation > admission.fence.generation
            || (saved.fence.generation == admission.fence.generation
                && saved.fence.source.generation >= admission.fence.source.generation)
        {
            return Err(Error::Invalid("fixed_fence_regression"));
        }
    } else {
        let count: i64 = sqlx::query_scalar("select count(*) from resistance_fixed_progress")
            .fetch_one(&mut **tx)
            .await?;
        if count >= super::MAX_SOURCES {
            return Err(Error::ResourceLimit);
        }
    }
    let revision = expected
        .map_or(Some(1), |stamp| stamp.revision.checked_add(1))
        .ok_or(Error::Invalid("fixed_revision_overflow"))?;
    let old = if let Some((stamp, _, _)) = &current {
        if let Some(head) = &stamp.head {
            let identity: Value =
                sqlx::query_scalar("select identity from resistance_live_states where id=$1")
                    .bind(head.id)
                    .fetch_one(&mut **tx)
                    .await?;
            Some((
                head.clone(),
                serde_json::from_value::<Identity>(identity).map_err(|_| Error::CorruptState)?,
            ))
        } else {
            None
        }
    } else {
        None
    };
    if let Some((head, identity)) = &old {
        if !state::set_reference_in(tx, identity, Role::Active, Some(head), None).await? {
            return Ok(false);
        }
    }
    sqlx::query("insert into resistance_fixed_progress(instrument_key,instrument_id,revision,admission) values($1,$2,$3,$4) on conflict(instrument_key) do update set instrument_id=excluded.instrument_id,revision=excluded.revision,admission=excluded.admission,progress=null,state_id=null,updated_at=clock_timestamp()")
        .bind(&snapshot.fence.instrument_key).bind(instrument_id).bind(revision).bind(serde_json::to_value(admission).map_err(|_|Error::Invalid("fixed_admission"))?).execute(&mut **tx).await?;
    if let Some((head, identity)) = old {
        if state::retire_in(tx, &identity, &head).await? {
            // Durable monotonic control/source admission rejects the retired
            // consumer even if it later retries an absent predecessor.
            sqlx::query("delete from resistance_live_states where id=$1 and retired and sequence=$2 and checksum=$3 and not exists(select 1 from resistance_live_references where state_id=$1)")
                .bind(head.id).bind(head.sequence).bind(head.checksum).execute(&mut **tx).await?;
        }
    }
    Ok(true)
}
/// Called AFTER native state/setup/outbox writes in the same transaction. The
/// saved JSON head is the predecessor stamp even when its state row advanced.
pub async fn save_in(
    tx: &mut Transaction<'_, Postgres>,
    instrument: &str,
    expected: &Stamp,
    admission: &Admission,
    identity: &Identity,
    value: &Value,
) -> Result<bool, Error> {
    validate_admission(admission, instrument)?;
    if !notification_permitted_in(tx, &admission.fence).await? {
        return Ok(false);
    }
    state::lock(tx).await?;
    let Some((stamp, current, _)) = current_in(tx, instrument).await? else {
        return Ok(false);
    };
    if stamp != *expected || current != *admission {
        return Ok(false);
    }
    let next = progress_head(value)?;
    validate_progress(value, admission, identity, &next)?;
    if next.sequence
        != expected
            .head
            .as_ref()
            .map_or(Some(1), |head| head.sequence.checked_add(1))
            .ok_or(Error::Invalid("fixed_sequence_overflow"))?
        || expected
            .head
            .as_ref()
            .is_some_and(|head| head.id != next.id || head.identity_hash != next.identity_hash)
    {
        return Err(Error::CorruptState);
    }
    let reference = expected.head.as_ref().map(|_| &next);
    if !state::set_reference_in(tx, identity, Role::Active, reference, Some(&next)).await? {
        return Ok(false);
    }
    let revision = expected
        .revision
        .checked_add(1)
        .ok_or(Error::Invalid("fixed_revision_overflow"))?;
    sqlx::query("update resistance_fixed_progress set revision=$2,progress=$3,state_id=$4,updated_at=clock_timestamp() where instrument_key=$1")
        .bind(instrument).bind(revision).bind(value).bind(next.id).execute(&mut **tx).await?;
    Ok(true)
}
