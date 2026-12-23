//! Integral live_setup outcome writes. No cache identity or recommendation matching.
use crate::{DbError, PgPool};
use serde_json::Value;

const MAX_UNIX: i64 = 4_102_444_800;

pub const FIXED_ELIGIBLE: &str = "(l.adaptive_slot_id is null and l.adaptive_generation_id is null
    and l.adaptive_generation_archive is null and l.recommendation is null
    and l.fixed_recommendation->>'direction' in ('long','short')
    and l.fixed_recommendation->'tpPct' > '0'::jsonb and l.fixed_recommendation->'tpPct' <= '100'::jsonb
    and l.fixed_recommendation->'slPct' > '0'::jsonb and l.fixed_recommendation->'slPct' <= '100'::jsonb)";

/// Returns the durable winner, including when a concurrent calculation already won.
/// No transaction or row lock is held while callers read candles or calculate.
pub async fn save(
    pool: &PgPool,
    owner: &str,
    setup_id: i64,
    outcome: &Value,
    refresh: bool,
    previous: Option<&Value>,
) -> Result<(Value, bool), DbError> {
    let observed = outcome["observedThroughUnix"]
        .as_i64()
        .ok_or_else(|| DbError::Json("live_outcome_observation_missing".into()))?;
    let evaluated = outcome["evaluatedAtUnix"]
        .as_i64()
        .ok_or_else(|| DbError::Json("live_outcome_timestamp_missing".into()))?;
    if !(0..=MAX_UNIX).contains(&observed)
        || !(0..=MAX_UNIX).contains(&evaluated)
        || ["entryTimeUnix", "closeTimeUnix"].iter().any(|field| {
            outcome.get(*field).is_some_and(|value| {
                !value.is_null()
                    && !value
                        .as_i64()
                        .is_some_and(|at| (0..=MAX_UNIX).contains(&at))
            })
        })
    {
        return Err(DbError::Json("live_outcome_timestamp_out_of_range".into()));
    }
    let allowed = format!("(exists(select 1 from adaptive_profiles p where p.id=l.adaptive_slot_id and p.owner_id=$2) or ($2='admin' and {FIXED_ELIGIBLE}))");
    let updated: Option<Value> = sqlx::query_scalar(&format!(
        "update live_setups l set trade_outcome=$3 where l.id=$1 \
         and {allowed} \
         and l.trade_outcome is not distinct from $7::jsonb \
         and (l.trade_outcome is null or ($4 and l.trade_outcome->>'status' in ('unclosed','no_data') \
           and (l.trade_outcome->>'observedThroughUnix')::bigint <= $5 \
           and (l.trade_outcome->>'evaluatedAtUnix')::bigint <= $6 \
           and not (l.trade_outcome->>'status'='unclosed' and $3->>'status'='no_data' \
             and (l.trade_outcome->>'observedThroughUnix')::bigint=$5))) returning l.trade_outcome"))
        .bind(setup_id as i32).bind(owner).bind(outcome).bind(refresh).bind(observed).bind(evaluated).bind(previous)
        .fetch_optional(pool).await?;
    if let Some(value) = updated {
        return Ok((value, true));
    }
    let winner: Option<Value> = sqlx::query_scalar(&format!(
        "select trade_outcome from live_setups l where l.id=$1 and trade_outcome is not null \
         and {allowed}"))
        .bind(setup_id as i32).bind(owner).fetch_optional(pool).await?;
    winner
        .map(|value| (value, false))
        .ok_or_else(|| DbError::Json("live_outcome_setup_unavailable".into()))
}
