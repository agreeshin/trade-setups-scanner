//! Assembly only from the typed genuine producer output. No legacy best, market
//! read, current profile or alternate selection enters the durable identity.
use super::*;
use setups_domain::{RecommendationProvenance, expectancy::*};
use setups_db::{expectancy as assets, study_display::OriginalMinute};

pub(super) struct Publication {
    pub identity: assets::ArtifactIdentity,
    pub numerical: Value,
    pub minutes: Vec<OriginalMinute>,
}

pub(super) fn prepare(job:&ChainJob, private:&Value, study_identity:String,
    analysis:&core::ResistanceWinnerAnalysis, original:core::ResistanceContinuousOriginal) -> Result<Publication,JobError> {
    if original.version!=1 || original.kernel!=assets::resistance::KERNEL || original.origin!=analysis.origin
        || original.origin.options.run_id!=format!("continuous/{}/{}",job.generation_id,job.study_id)
        || original.origin.profile.profile_id!=job.slot_id.to_string()
        || original.origin.objective.observation_cutoff!=Some(job.observation_cutoff) {
        return Err(invalid("native original producer scope differs"));
    }
    let objective=ExpectancyObjective {version:1,trend_mode:original.origin.objective.trend_mode,
        trend_bend_days:original.origin.objective.trend_bend_days,trend_blend_lambda:original.origin.objective.trend_blend_lambda,
        forecast:original.origin.objective.forecast};
    let provenance=RecommendationProvenance {algorithm_id:original.origin.algorithm_id.clone(),algorithm_version:original.origin.algorithm_version.clone(),
        optimizer_version:format!("resistance-native-study-{}",core::RESISTANCE_STUDY_VERSION),seed:job.spec["seed"].as_u64().ok_or_else(||invalid("original seed missing"))?,
        snapshot_hash:original.snapshot_hash,captured_at:original.captured_at,from_unix:original.origin.options.from_unix,to_unix:original.origin.options.to_unix,
        observation_cutoff:job.observation_cutoff};
    let minutes=original.minutes.into_iter().map(|p|OriginalMinute{signal_close_unix:p.signal_close_unix,sum_r:p.sum_r,
        closed_count:p.closed_count,tp_count:p.tp_count,sl_count:p.sl_count}).collect::<Vec<_>>();
    let daily_hash=assets::captured_outcome_hash(&original.model_daily).map_err(invalid)?;
    let proof=assets::resistance::NativeOriginalProof {version:1,kernel:original.kernel,study_identity,
        native_spec_sha256:private["nativeStudySha256"].as_str().ok_or_else(||invalid("native spec hash missing"))?.into(),
        winner_sha256:assets::resistance::scientific_hash(&json!(analysis.winner)).map_err(invalid)?,origin:json!(original.origin),
        selection:json!(original.selection),selected_cell:json!(original.selected_cell),objective,model_daily_sha256:daily_hash.clone(),
        minutes_sha256:setups_db::study_display::minute_payload_hash(&minutes).map_err(invalid)?};
    let a=&original.origin.research.analytics;
    let analytics=ExpectancyAnalytics{cluster_enabled:a.cluster_enabled,cluster_gap_minutes:Some(a.cluster_gap_minutes),
        time_shift_minutes:a.time_shift_minutes,price_change_pct:a.price_change_pct,horizon_minutes:original.origin.research.horizon_minutes};
    let mut identity=assets::ArtifactIdentity {owner_id:job.lease.owner_id.clone(),generation_id:job.generation_id,study_id:job.study_id,slot_id:job.slot_id,
        calculation_version:if objective.forecast.is_some(){EXPECTANCY_MODEL_CALCULATION_VERSION}else{EXPECTANCY_CALCULATION_VERSION}.to_string(),
        tp_pct:original.selection.tp_pct,sl_pct:original.selection.sl_pct,from_unix:provenance.from_unix,to_unix:provenance.to_unix,observation_cutoff:job.observation_cutoff,
        provenance:json!(provenance),effective_analytics:json!(analytics),historical_input_hash:None,forecast:objective.forecast,
        outcome_hash:objective.forecast.map(|_|daily_hash)};
    identity.provenance[assets::resistance::KEY]=json!(proof);
    let artifact=build_expectancy_artifact(ExpectancyInput {source:ExpectancySource {forecast:objective.forecast,study_id:job.study_id.to_string(),
        derived_snapshot_id:assets::artifact_key(&identity).map_err(invalid)?,generation_id:Some(job.generation_id.to_string()),profile_id:Some(job.slot_id.to_string()),
        provenance,direction:serde_json::from_value(json!("short")).map_err(invalid)?,tp_pct:identity.tp_pct,sl_pct:identity.sl_pct,analytics},
        selected_cell:Some(SelectedCellInput{raw_r:Some(original.selection.raw_r),tp_count:original.selected_cell.tp_count as u64,sl_count:original.selected_cell.sl_count as u64}),
        matrix_mean_r:analysis.winner.mean_score,daily:MetricAvailability::Available{value:original.model_daily}}).map_err(invalid)?;
    setups_db::study_display::validate_minutes(&artifact,&minutes).map_err(invalid)?;
    let series=artifact.objective_series(objective).map_err(invalid)?;
    if series.decision_r.as_ref().copied()!=original.selected_cell.risk_expectancy
        || (!objective.trend_mode.is_mean() && series.forecast_r.as_ref().copied()!=original.selection.forecast_r) {
        return Err(invalid("native original artifact differs from exact original objective"));
    }
    Ok(Publication{identity,numerical:assets::encode_artifact(&artifact).map_err(invalid)?,minutes})
}
