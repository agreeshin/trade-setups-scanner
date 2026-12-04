//! Native manual public projection and original ledger storage. No legacy
//! optimizer request/archive is constructed and no market data are read here.
use super::*;

pub(in crate::optimization) struct Projection {
    pub status: &'static str,
    pub progress: Value,
    pub result: Value,
    pub archive: Option<setups_db::study_display::ManualArchive>,
}
fn invalid(message: &str) -> JobError {
    JobError::new("manual_native_terminal_invalid", message)
}

pub(in crate::optimization) fn project(
    job: &Job,
    mut native: core::ResistanceNativeStudyResultV1,
    limits: &core::ResistanceStudyLimits,
) -> Result<Projection, JobError> {
    native
        .encode(limits)
        .map_err(|e| invalid(&bounded_text(&e.to_string(), 400)))?;
    if job.study.origin != "manual"
        || job.study.spec["algorithmId"] != "resistance_short"
        || native.outcome.failure_policy != core::ResistanceStudyFailurePolicy::FailFast
    {
        return Err(invalid("native manual terminal identity/policy mismatch"));
    }
    let out = &mut native.outcome;
    let progress = json!({"phase":"cleanup","evaluatedCandidates":out.progress.committed_trials,"scorableCandidates":out.progress.scorable_trials,
        "maxTrials":job.study.spec["maxTrials"],"elapsedSeconds":out.progress.elapsed_ms.max(job.elapsed_ms().max(0) as u64) as f64/1000.0,"bestScore":out.progress.best_score});
    let summary = |count: usize, score: Option<f64>| json!({"score":score,"selectedSetupCount":count,"avgSetupsPerDay":count as f64*86400.0/out.profile.duration_seconds as f64,"requiredSetupCount":out.profile.required_setup_count});
    let baseline = out
        .baseline
        .as_ref()
        .map(|b| summary(b.eligible_setup_count, b.objective_score));
    let (mut archive, mut public_best) = (None, None);
    if let Some(mut best) = out.best.take() {
        let original = best
            .original
            .take()
            .ok_or_else(|| invalid("native incumbent has no original outcome ledger"))?;
        let cell = best
            .matrix
            .iter()
            .find(|c| c.tp_pct == original.tp_pct && c.sl_pct == original.sl_pct)
            .ok_or_else(|| invalid("native original pair missing"))?;
        original
            .validate(cell, limits.max_retained_bytes)
            .map_err(|e| invalid(&bounded_text(&e.to_string(), 400)))?;
        if original.from_unix
            != job.study.spec["fromUnix"]
                .as_i64()
                .ok_or_else(|| invalid("native fromUnix missing"))?
            || original.to_unix
                != job.study.spec["toUnix"]
                    .as_i64()
                    .ok_or_else(|| invalid("native toUnix missing"))?
        {
            return Err(invalid(
                "native original period differs from admitted scope",
            ));
        }
        let a = &best.trial.analytics;
        public_best = Some(
            json!({"score":best.objective_score,"meanScore":best.mean_score,"partial":out.reason==TerminationReason::Cancelled,"params":best.trial.params,
            "analytics":{"clusterEnabled":a.cluster_enabled,"clusterGapMinutes":a.cluster_enabled.then_some(a.cluster_gap_minutes),"timeShiftMinutes":a.time_shift_minutes,"priceChangePct":a.price_change_pct,
                "setupMaturity":a.cluster_enabled.then(||job.study.spec["setupMaturity"].clone()),"horizonMinutes":job.study.spec["horizonMinutes"]},
            "matrix":best.matrix,"trialIndex":best.trial.trial_index,"support":summary(best.eligible_setup_count,Some(best.objective_score)),
            "provenance":{"optimizerVersion":format!("resistance-native-study-{}",core::RESISTANCE_STUDY_VERSION),"seed":job.study.spec["seed"],"snapshotHash":original.snapshot_hash,"capturedAt":original.captured_at,
                "nativeStudyHash":out.study_hash,"nativeInputHash":out.input_hash,"frozenInput":{"version":2,"codec":"framed-cbor-2","kind":"resistance_hlc_1m"}},
            "conclusions":[],"trendMode":job.study.spec["trendMode"].as_str().unwrap_or("mean"),"trendBendDays":job.study.spec.get("trendBendDays").cloned().unwrap_or(json!(core::TrendBendDays::Linear)),"trendBlendLambda":job.study.spec.get("trendBlendLambda").cloned().unwrap_or(json!(core::TrendBlendLambda::default())),
            "forecast":job.study.spec["forecast"],"observationCutoff":original.observation_cutoff}),
        );
        archive = Some(setups_db::study_display::ManualArchive {
            observation_cutoff: original.observation_cutoff,
            tp_pct: original.tp_pct,
            sl_pct: original.sl_pct,
            kernel: original.kernel,
            minutes: original
                .minutes
                .into_iter()
                .map(|p| setups_db::study_display::OriginalMinute {
                    signal_close_unix: p.signal_close_unix,
                    sum_r: p.sum_r,
                    closed_count: p.closed_count,
                    tp_count: p.tp_count,
                    sl_count: p.sl_count,
                })
                .collect(),
            model_daily: Some(original.model_daily),
        });
    }
    let result = json!({"progress":progress,"best":public_best,"reason":out.reason,"baseline":baseline,"invalidProposals":out.progress.invalid_proposals,
        "nativeStudyHash":out.study_hash,"nativeInputHash":out.input_hash,"nativeResultVersion":native.version});
    if serde_json::to_vec(&result).map_or(true, |bytes| bytes.len() > 8 * 1024 * 1024) {
        return Err(invalid("native public result resource limit"));
    }
    Ok(Projection {
        status: if out.reason == TerminationReason::Cancelled {
            "cancelled"
        } else {
            "completed"
        },
        progress,
        result,
        archive,
    })
}

/// Keep Projection unchanged for uncertain-ACK retries. The DB owns the single
/// transaction for science + immutable original ledger + checkpoint cleanup.
pub(in crate::optimization) async fn persist(
    pool: &PgPool,
    job: &Job,
    projection: &Projection,
    events: &Value,
) -> Result<(), JobError> {
    setups_db::optimization::finish_fenced(
        pool,
        job.study.id,
        Some(job.epoch),
        projection.status,
        &projection.progress,
        Some(&projection.result),
        None,
        events,
        projection.archive.as_ref(),
    )
    .await
    .map_err(database)
}
