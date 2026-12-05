//! Dormant DB component. Enabling this requires the entire epoch-aware native
//! command/readmission/writer/promotion/join/delivery cut, never just this file.
use super::*;
#[path = "activation_contract.rs"]
mod contract;
pub use contract::NativeActivationEpoch;
use contract::{CommandEffect, classify_native_command};

/// No environment/API switch: only a separately verified combined-cut change
/// may open this. Stop and original immutable receipt replay stay available.
pub const AUTHORITY_CUT_READY: bool = false;
pub(crate) struct Plan {
    pub before: Option<NativeActivationEpoch>,
    pub after: Option<NativeActivationEpoch>,
    effect: CommandEffect,
}
fn invalid(code: &str) -> DbError {
    DbError::Json(format!("native activation: {code}"))
}
pub(crate) fn decode(
    value: Option<Value>,
    revision: i64,
) -> Result<Option<NativeActivationEpoch>, DbError> {
    value
        .map(|value| {
            if serde_json::to_vec(&value).map_err(crate::json_error)?.len() > 2048 {
                return Err(invalid("record_resource_limit"));
            }
            let epoch: NativeActivationEpoch =
                serde_json::from_value(value).map_err(crate::json_error)?;
            epoch.validate(revision).map_err(invalid)?;
            Ok(epoch)
        })
        .transpose()
}
pub(crate) fn plan_command(
    play: bool,
    was_running: bool,
    exhausted: bool,
    stop_pending: bool,
    revision: i64,
    value: Option<Value>,
    server_closed_minute: i64,
    watermark: Option<i64>,
) -> Result<Plan, DbError> {
    if play && !AUTHORITY_CUT_READY {
        return Err(invalid("authority_cut_closed"));
    }
    let before = decode(value, revision)?;
    // Missing epoch proves no CURRENT authorized native epoch, not historical
    // non-use. Only explicit authenticated Play can create a fresh one; no GET,
    // migration, startup or research handoff may infer/backfill one.
    let effective_running = was_running && before.is_some();
    let effect = classify_native_command(
        play,
        if play { effective_running } else { was_running },
        exhausted,
        stop_pending,
        revision,
        server_closed_minute,
        watermark,
    )
    .map_err(invalid)?;
    let after = match &effect {
        CommandEffect::Admit { epoch, .. } => Some(epoch.clone()),
        _ => before.clone(),
    };
    Ok(Plan {
        before,
        after,
        effect,
    })
}
impl Plan {
    pub fn admission(&self) -> bool {
        matches!(self.effect, CommandEffect::Admit { .. })
    }
    pub fn kind(&self) -> &'static str {
        match self.effect {
            CommandEffect::NoChange => "noop",
            CommandEffect::StopAuthority { .. } => "stop",
            CommandEffect::Admit { .. } => "admit",
            CommandEffect::GrantOnly { .. } => "grant_only",
        }
    }
    pub fn check_revision(&self, current: i64, next: i64) -> Result<(), DbError> {
        let expected = match self.effect {
            CommandEffect::NoChange => current,
            CommandEffect::StopAuthority { next_revision }
            | CommandEffect::Admit { next_revision, .. }
            | CommandEffect::GrantOnly { next_revision, .. } => next_revision,
        };
        if expected != next {
            return Err(invalid("command_revision_invariant"));
        }
        Ok(())
    }
    pub fn receipt(&self) -> Value {
        json!({"version":1,"kind":self.kind(),"epochBefore":self.before,"epochAfter":self.after})
    }
}
pub(crate) async fn apply_play_in(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    generation: i64,
    revision: i64,
    attempt_limit: i32,
    plan: &Plan,
) -> Result<(), DbError> {
    if !AUTHORITY_CUT_READY {
        return Err(invalid("authority_cut_closed"));
    }
    // Retain every native body/reference/checkpoint for the future exact
    // stopped-predecessor bridge. Current epoch-aware writers must be gated
    // until that bridge and actual muted readiness have completed.
    let updated=sqlx::query("update continuous_generations set live_initialization=case when $3 then null else live_initialization end,live_init_status='retry',live_init_attempt_limit=$2,live_init_deadline=null,live_init_next_attempt_at=clock_timestamp() where id=$1 and slot_id=$4 and algorithm_id='resistance_short' and accepted and status='completed' and result->>'format'='resistance-continuous-v1'")
        .bind(generation).bind(attempt_limit).bind(plan.admission()).bind(id).execute(&mut **tx).await?.rows_affected();
    if updated != 1 {
        return Err(invalid("accepted_native_snapshot_changed"));
    }
    sqlx::query("update continuous_slots set pending_generation_id=$2,pending_status='warming',pending_error=null,readiness_frontier=null,status=case when $3 then 'warming' when active_generation_id is not null then 'active' else 'warming' end,updated_at=now() where id=$1")
        .bind(id).bind(generation).bind(plan.admission()).execute(&mut **tx).await?;
    let changed=sqlx::query("update adaptive_profiles set native_activation=$3 where id=$1 and algorithm_id='resistance_short' and control_revision=$2")
        .bind(id).bind(revision).bind(json!(plan.after)).execute(&mut **tx).await?.rows_affected();
    if changed != 1 {
        return Err(invalid("command_epoch_authority_cas"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn closed_component_never_admits_native_play() {
        assert!(plan_command(true, false, false, false, 2, None, 600, None).is_err());
        assert!(plan_command(true, true, true, false, 2, None, 600, None).is_err());
    }
    #[test]
    fn stop_retains_epoch_without_admission_or_backfill() {
        let missing = plan_command(false, true, false, false, 3, None, 0, None).unwrap();
        assert_eq!(missing.kind(), "stop");
        assert!(!missing.admission());
        assert!(missing.after.is_none());
        let epoch = json!({"version":1,"epochRevision":2,"admissionCloseUnix":600,"publicationFloorCloseUnix":660});
        let stop =
            plan_command(false, true, false, false, 3, Some(epoch.clone()), 0, None).unwrap();
        stop.check_revision(3, 4).unwrap();
        assert_eq!(stop.receipt()["epochAfter"], epoch);
        assert_eq!(stop.receipt()["epochBefore"], epoch);
        assert!(!stop.admission());
    }
}
