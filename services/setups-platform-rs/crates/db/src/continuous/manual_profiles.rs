//! Manual profiles are pinned to one completed study. They reuse the adaptive
//! live runtime through a synthetic slot/generation, but never enter the
//! continuous research queue, handoff replacement or history cleanup.
use super::{owner_lock, profiles};
use crate::{DbError, optimization};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use setups_domain::parameter_metadata::{
    AdaptiveLivePath, algorithm_direction, algorithm_registration,
};
use setups_optimizer::{
    AnalyticsParams, ContinuousContext, EffectiveAnalytics, MatrixCell, Provenance, StudyRequest,
    TrendMode, recommendation_snapshot_for_selected, select_robust_cell_for_mode,
};
use sqlx::{PgPool, Row};

pub enum ManualProfileOutcome {
    Created(Value),
    NotFound,
    Invalid(&'static str),
    Conflict(&'static str),
    Limited { resource: &'static str, limit: i32 },
}

// Shared by the compact history projection and creation. Only creation loads the matrix.
pub(crate) fn check_winner(spec: &StudyRequest, best: &Value) -> Result<EffectiveAnalytics, &'static str> {
    let id = &spec.algorithm_id;
    if best["partial"] == true || !best["params"].is_object() || spec.instruments.is_empty() {
        return Err("study_params_invalid");
    }
    if let Some(direction) = algorithm_direction(id) {
        use setups_domain::{RecommendationDirection, triangles::VersionedTrianglesParams};
        let version = &spec.algorithm_version;
        let winner = best["params"].clone();
        let valid = match direction {
            RecommendationDirection::Long => VersionedTrianglesParams::<true>::decode(id, version, winner).is_ok(),
            RecommendationDirection::Short => VersionedTrianglesParams::<false>::decode(id, version, winner).is_ok(),
        };
        if !valid || json!(direction) != json!(spec.direction)
            || setups_domain::parameter_metadata::directional_warmup_registration(id, version).is_none() {
            return Err("study_params_invalid");
        }
        if super::live::triangle_gap(&best["analytics"]).is_err()
            || (best["analytics"]["clusterEnabled"] == true && spec.setup_maturity != 0.0) {
            return Err("study_analytics_invalid");
        }
    } else if let Some(module) = algorithm_registration(id).and_then(|entry| entry.numeric) {
        let params = (module.decode)(best["params"].clone()).map_err(|_| "study_params_invalid")?;
        if module.version != spec.algorithm_version || json!(params) != best["params"]
            || setups_detector::shared::SharedProfile::validate_fixed(&params).is_err() || spec.instruments.len() > 1000 {
            return Err("study_params_invalid");
        }
    } else {
        return Err("algorithm_live_not_supported");
    }
    let analytics: EffectiveAnalytics = serde_json::from_value(best["analytics"].clone())
        .map_err(|_| "study_analytics_invalid")?;
    if analytics.cluster_enabled && analytics.cluster_gap_minutes.is_none() {
        return Err("study_analytics_invalid");
    }
    Ok(analytics)
}

/// Create a live profile pinned to one completed study. The study's saved
/// result is copied into a synthetic completed generation so the adaptive
/// runtime can warm it without re-running research/replay/analytics.
pub async fn create(
    pool: &PgPool,
    owner: &str,
    study_id: i64,
) -> Result<ManualProfileOutcome, DbError> {
    let Some(study) = optimization::get(pool, study_id).await? else {
        return Ok(ManualProfileOutcome::NotFound);
    };
    if study.owner_id != owner || study.status != "completed" {
        return Ok(ManualProfileOutcome::NotFound);
    }
    let manual_pair = if study.origin == "manual" {
        match optimization::manual_archived_pair(pool, &study).await {
            Ok(pair) => pair,
            Err(DbError::Json(_)) => return Ok(ManualProfileOutcome::Invalid("study_archive_mismatch")),
            Err(error) => return Err(error),
        }
    } else {
        None
    };

    let mut tx = pool.begin().await?;
    owner_lock(&mut tx, owner).await?;
    let status: Option<String> =
        sqlx::query_scalar("select status from optimization_studies where id=$1 and owner_id=$2 and algorithm_id=spec->>'algorithmId' for share")
            .bind(study_id)
            .bind(owner)
            .fetch_optional(&mut *tx)
            .await?;
    if status.as_deref() != Some("completed") {
        return Ok(ManualProfileOutcome::NotFound);
    }

    let exists: bool = sqlx::query_scalar(
        r#"select exists(
             select 1 from adaptive_profiles p
             where p.owner_id=$1 and p.deleted_at is null
               and (p.source_study_id=$2
                    or p.accepted_generation_id in (
                        select id from continuous_generations
                        where owner_id=$1 and study_id=$2))
           ) or exists(
             select 1 from adaptive_profile_handoffs h
             join continuous_generations g on g.id=h.generation_id
             where h.owner_id=$1 and h.status='pending' and g.study_id=$2
           ) or exists(
             select 1 from continuous_slots s
             where s.owner_id=$1
               and (s.active_generation_id in (
                        select id from continuous_generations
                        where owner_id=$1 and study_id=$2)
                    or s.pending_generation_id in (
                        select id from continuous_generations
                        where owner_id=$1 and study_id=$2))
           )"#,
    )
    .bind(owner)
    .bind(study_id)
    .fetch_one(&mut *tx)
    .await?;
    if exists {
        return Ok(ManualProfileOutcome::Conflict(
            "profile_already_exists_for_study",
        ));
    }

    let limits = profiles::limits_in(&mut tx, owner).await?;
    let total: i64 =
        sqlx::query_scalar("select count(*) from adaptive_profiles where owner_id=$1 and deleted_at is null")
            .bind(owner)
            .fetch_one(&mut *tx)
            .await?;
    if total >= i64::from(limits.total_profiles) {
        return Ok(ManualProfileOutcome::Limited {
            resource: "profile_total",
            limit: limits.total_profiles,
        });
    }
    let active: i64 = sqlx::query_scalar(
        "select count(*) from adaptive_profiles where owner_id=$1 and desired_running and deleted_at is null",
    )
    .bind(owner)
    .fetch_one(&mut *tx)
    .await?;
    if active >= i64::from(limits.running_profiles) {
        return Ok(ManualProfileOutcome::Limited {
            resource: "profile_running_limit",
            limit: limits.running_profiles,
        });
    }

    let (spec_value, result_value, observation_cutoff) = if study.origin == "continuous" {
        let Some(generation_id) = study.continuous_generation_id else {
            return Ok(ManualProfileOutcome::Invalid("study_generation_missing"));
        };
        let row = sqlx::query(
            "select g.spec,g.result,g.observation_cutoff,g.accepted from continuous_generations g
             join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id and s.owner_id=g.owner_id
             where g.id=$1 and g.owner_id=$2 and g.study_id=$3 and g.kind='research' and g.status='completed'
               and g.algorithm_id=s.algorithm_id and g.spec=s.spec and g.result->'best'=s.result->'best' for share of g",
        )
        .bind(generation_id)
        .bind(owner)
        .bind(study_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(ManualProfileOutcome::Invalid("study_generation_missing"));
        };
        let accepted = row.try_get::<Option<bool>, _>("accepted")?;
        let id = study.spec["algorithmId"].as_str().unwrap_or_default();
        if accepted.is_none() || (accepted == Some(false) && algorithm_direction(id).is_none()
            && !algorithm_registration(id)
                .is_some_and(|entry| entry.numeric.is_some())
        ) {
            return Ok(ManualProfileOutcome::Invalid("study_generation_not_accepted"));
        }
        (
            row.try_get::<Value, _>("spec")?,
            row.try_get::<Value, _>("result")?,
            row.try_get::<i64, _>("observation_cutoff")?,
        )
    } else {
        let Some(result) = study.result.clone() else {
            return Ok(ManualProfileOutcome::Invalid("study_result_missing"));
        };
        let spec = study.spec.clone();
        let cutoff: Option<i64> = sqlx::query_scalar(
            "select (o.source->>'observationCutoff')::bigint from study_manual_original_outcomes o
             join optimization_studies s on s.id=o.study_id and s.owner_id=o.owner_id
             where s.id=$1 and s.owner_id=$2 and s.spec=$3 and s.result=$4
               and o.source->'provenance'=s.result#>'{best,provenance}'
               and o.source->'fromUnix'=s.spec->'fromUnix' and o.source->'toUnix'=s.spec->'toUnix'
               and jsonb_typeof(o.source->'observationCutoff')='number' for share of o")
            .bind(study_id).bind(owner).bind(&spec).bind(&result).fetch_optional(&mut *tx).await?;
        let Some(cutoff) = cutoff else {
            return Ok(ManualProfileOutcome::Invalid("study_archive_mismatch"));
        };
        (spec, result, cutoff)
    };
    let Ok(spec) = serde_json::from_value::<StudyRequest>(spec_value.clone()) else {
        return Ok(ManualProfileOutcome::Invalid("study_spec_invalid"));
    };
    let algorithm_id = spec.algorithm_id.clone();
    let supported = algorithm_registration(&algorithm_id).is_some_and(|entry| {
        matches!(
            entry.adaptive,
            AdaptiveLivePath::Numeric | AdaptiveLivePath::Native
        )
    }) || algorithm_direction(&algorithm_id).is_some();
    if !supported {
        return Ok(ManualProfileOutcome::Invalid("algorithm_live_not_supported"));
    }
    let native = profiles::is_native_adaptive(&algorithm_id);
    let running = !native || profiles::native_activation::AUTHORITY_CUT_READY;

    let numeric = algorithm_registration(&algorithm_id).and_then(|entry| entry.numeric);
    let directional = algorithm_direction(&algorithm_id);
    let (result_json, mean_expectancy, selected_cell) = if study.origin == "continuous" && numeric.is_none() && directional.is_none() {
        let result = result_value;
        let selected = result
            .get("selectedCell")
            .cloned()
            .ok_or_else(|| DbError::Json("study selected cell missing".into()))?;
        let mean = result
            .get("meanExpectancy")
            .and_then(Value::as_f64)
            .ok_or_else(|| DbError::Json("study mean missing".into()))?;
        (result, mean, selected)
    } else {
        let continuous = study.origin == "continuous";
        let pair = if continuous {
            match optimization::saved_recommended_pair(&result_value, &spec_value) {
                Ok(pair) => pair,
                Err(DbError::Json(_)) => return Ok(ManualProfileOutcome::Invalid("study_pair_mismatch")),
                Err(error) => return Err(error),
            }
        } else { manual_pair };
        let Some(pair) = pair else {
            return Ok(ManualProfileOutcome::Invalid("study_pair_missing"));
        };
        let best = &result_value["best"];
        let analytics = match check_winner(&spec, best) {
            Ok(value) => value,
            Err(reason) => return Ok(ManualProfileOutcome::Invalid(reason)),
        };
        let analytics_params = AnalyticsParams {
            cluster_enabled: analytics.cluster_enabled,
            cluster_gap_minutes: analytics.cluster_gap_minutes.unwrap_or(480),
            time_shift_minutes: analytics.time_shift_minutes,
            price_change_pct: analytics.price_change_pct,
        };
        let Ok(matrix) = serde_json::from_value::<Vec<MatrixCell>>(best["matrix"].clone()) else {
            return Ok(ManualProfileOutcome::Invalid("study_matrix_invalid"));
        };
        if matrix.iter().any(|cell| match spec.trend_mode {
            TrendMode::Mean => cell.mean_risk_expectancy.is_some() || cell.forecast_risk_expectancy.is_some(),
            TrendMode::Forecast => cell.mean_risk_expectancy.is_none()
                || (spec.forecast.is_some() && cell.forecast_risk_expectancy.is_none())
                || cell.forecast_risk_expectancy.is_some_and(|f| Some(f) != cell.risk_expectancy),
            TrendMode::Blend => cell.mean_risk_expectancy.zip(cell.forecast_risk_expectancy)
                .is_none_or(|(m,f)| Some(spec.trend_blend_lambda.combine(m,f)) != cell.risk_expectancy),
        }) {
            return Ok(ManualProfileOutcome::Invalid("study_matrix_metric_mismatch"));
        }
        let Ok(Some(robust)) = select_robust_cell_for_mode(&matrix, &spec.tp_levels, &spec.sl_levels,
            spec.min_closed_per_cell, spec.trend_mode) else {
            return Ok(ManualProfileOutcome::Invalid("study_matrix_invalid"));
        };
        // The archive owns the choice. Never silently substitute a different winner.
        if (robust.tp_pct, robust.sl_pct, robust.raw_r, robust.forecast_r) !=
            (pair.tp_pct, pair.sl_pct, pair.mean_r, pair.forecast_r)
            || robust.blend_r.or(robust.forecast_r).or(Some(robust.raw_r)) != pair.decision_r {
            return Ok(ManualProfileOutcome::Invalid("study_pair_mismatch"));
        }
        let Ok(provenance) = serde_json::from_value::<Provenance>(best["provenance"].clone()) else {
            return Ok(ManualProfileOutcome::Invalid("study_provenance_mismatch"));
        };
        if provenance.seed != spec.seed || best["forecast"] != json!(spec.forecast)
            || best.get("trendMode").cloned().unwrap_or(json!("mean")) != json!(spec.trend_mode)
            || (!best["observationCutoff"].is_null() && best["observationCutoff"] != observation_cutoff) {
            return Ok(ManualProfileOutcome::Invalid("study_provenance_mismatch"));
        }
        let context = ContinuousContext {
            observation_cutoff,
        };
        let Ok(snapshot) = recommendation_snapshot_for_selected(
            &spec,
            &analytics_params,
            robust,
            &provenance,
            context,
            continuous,
        ) else {
            return Ok(ManualProfileOutcome::Invalid("study_recommendation_invalid"));
        };
        let selected = json!(robust);
        if directional.is_some() && (provenance.snapshot_hash.is_empty() || provenance.optimizer_version.is_empty()
            || provenance.captured_at.is_empty() || super::live::validate_triangle_objective(
                &spec_value, best, &selected, true, &snapshot).is_err()) {
            return Ok(ManualProfileOutcome::Invalid("study_recommendation_invalid"));
        }
        if continuous && (result_value["selectedCell"] != selected
            || result_value["meanExpectancy"].as_f64() != Some(robust.mean_r)
            || (!result_value["recommendation"].is_null() && result_value["recommendation"] != json!(snapshot))) {
            return Ok(ManualProfileOutcome::Invalid("study_recommendation_mismatch"));
        }
        let mut result = result_value;
        result["selectedCell"] = selected.clone();
        result["meanExpectancy"] = json!(robust.mean_r);
        result["recommendation"] = serde_json::to_value(&snapshot)
            .map_err(|error| DbError::Json(error.to_string()))?;
        (result, robust.mean_r, selected)
    };
    if result_json.get("recommendation").is_none() {
        return Ok(ManualProfileOutcome::Invalid("study_recommendation_missing"));
    }

    let frequency = spec.min_setups_per_day;
    let slot_id: i64 = sqlx::query_scalar(
        r#"insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day,enabled,status,
             active_generation_id,study_id,mean_expectancy,selected_cell,updated_at,
             pending_generation_id,pending_status,pending_error,readiness_frontier,live_watermark,kind)
           values($1,$2,$3::text::numeric,false,'warming',null,null,$4,$5,now(),
                  null,'warming',null,null,null,'manual_profile') returning id"#,
    )
    .bind(owner)
    .bind(&algorithm_id)
    .bind(frequency.to_string())
    .bind(mean_expectancy)
    .bind(&selected_cell)
    .fetch_one(&mut *tx)
    .await?;

    let spec_json = serde_json::to_value(&spec).map_err(|error| DbError::Json(error.to_string()))?;
    let mut started = Utc::now();
    if started.timestamp() < observation_cutoff {
        started = DateTime::<Utc>::from_timestamp(observation_cutoff, 0)
            .unwrap_or(started);
    }
    let generation_id: i64 = sqlx::query_scalar(
        r#"insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,
             status,phase,spec,execution_started_at,observation_cutoff,study_id,resume_version,accepted,kind,
             result,live_readiness,live_init_attempts,live_init_attempt_limit)
           values($1,$2,$3,1,0,'completed','completed',$4,$5,$6,null,null,true,'manual_profile',
                  $7,'[]'::jsonb,0,3) returning id"#,
    )
    .bind(owner)
    .bind(&algorithm_id)
    .bind(slot_id)
    .bind(&spec_json)
    .bind(started)
    .bind(observation_cutoff)
    .bind(&result_json)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query("update continuous_slots set pending_generation_id=$2 where id=$1")
        .bind(slot_id)
        .bind(generation_id)
        .execute(&mut *tx)
        .await?;

    let error = (!running).then(|| json!({"code":"native_activation_authority_cut_closed"}));
    sqlx::query(
        "insert into adaptive_live_permissions(owner_id,algorithm_id,enabled) values($1,$2,false)
         on conflict(owner_id,algorithm_id) do nothing",
    )
    .bind(owner)
    .bind(&algorithm_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        r#"insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,desired_running,
             stop_pending,control_revision,accepted_generation_id,error,updated_at,kind,source_study_id,
             delete_requested,deleted_at)
           values($1,$2,$3,$4::text::numeric,$5,false,1,$6,$7,now(),'manual',$8,false,null)"#,
    )
    .bind(slot_id)
    .bind(owner)
    .bind(&algorithm_id)
    .bind(frequency.to_string())
    .bind(running)
    .bind(generation_id)
    .bind(&error)
    .bind(study_id)
    .execute(&mut *tx)
    .await?;
    if running && native {
        profiles::native_activation::initial_handoff_epoch_in(&mut tx, owner, slot_id, generation_id)
            .await?;
    }
    tx.commit().await?;

    let detail = profiles::detail(pool, owner, slot_id)
        .await?
        .ok_or_else(|| DbError::Json("manual profile detail missing".into()))?;
    Ok(ManualProfileOutcome::Created(detail))
}

/// Request deletion: stop first, drain, then the live owner soft-deletes the
/// profile and its checkpoints. Already stopped profiles are deleted at once.
pub async fn delete(
    pool: &PgPool,
    owner: &str,
    profile_id: i64,
) -> Result<profiles::CommandOutcome, DbError> {
    let mut tx = pool.begin().await?;
    owner_lock(&mut tx, owner).await?;
    let row = sqlx::query(
        "select p.desired_running,p.stop_pending,p.delete_requested,s.status
         from adaptive_profiles p join continuous_slots s on s.id=p.id
         where p.id=$1 and p.owner_id=$2 and p.kind='manual' and p.deleted_at is null for update of p",
    )
    .bind(profile_id)
    .bind(owner)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(profiles::CommandOutcome::NotFound);
    };
    let desired_running: bool = row.try_get("desired_running")?;
    let stop_pending: bool = row.try_get("stop_pending")?;
    let status: String = row.try_get("status")?;
    if desired_running || stop_pending || status != "stopped" {
        sqlx::query(
            "update adaptive_profiles set desired_running=false,stop_pending=true,delete_requested=true,updated_at=now() where id=$1 and owner_id=$2",
        )
        .bind(profile_id)
        .bind(owner)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(profiles::CommandOutcome::Applied(json!({
            "profileId":profile_id,"action":"delete","status":"stopping"
        })));
    }
    sqlx::query(
        "update adaptive_profiles set desired_running=false,stop_pending=false,delete_requested=true,
         archived_source_study_id=source_study_id,source_study_id=null,deleted_at=now(),updated_at=now()
         where id=$1 and owner_id=$2",
    )
    .bind(profile_id)
    .bind(owner)
    .execute(&mut *tx)
    .await?;
    sqlx::query("delete from adaptive_live_checkpoints where slot_id=$1")
        .bind(profile_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("delete from adaptive_profile_stopped_checkpoints where profile_id=$1")
        .bind(profile_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(profiles::CommandOutcome::Applied(json!({
        "profileId":profile_id,"action":"delete","status":"deleted"
    })))
}
