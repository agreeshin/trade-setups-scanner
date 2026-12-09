//! Native original provenance lives in the existing immutable artifact identity;
//! no legacy best/provenance object or reconstruction is an input to this path.
use super::*;
use setups_domain::expectancy::{ExpectancyObjective, UtcDailyInput};

pub const KEY: &str = "nativeContinuousOriginal";
pub const KERNEL: &str = "original-resistance-continuous-close-1";
const FORMAT: &str = "resistance-continuous-v1";
const MAX_SOURCE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all="camelCase", deny_unknown_fields)]
pub struct NativeOriginalProof {
    pub version: u16,
    pub kernel: String,
    pub study_identity: String,
    pub native_spec_sha256: String,
    pub winner_sha256: String,
    pub origin: Value,
    pub selection: Value,
    pub selected_cell: Value,
    pub objective: ExpectancyObjective,
    pub model_daily_sha256: String,
    pub minutes_sha256: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all="camelCase", deny_unknown_fields)]
pub struct NativeOriginalReference {
    pub version: u16,
    pub kernel: String,
    pub artifact_key: String,
    pub minutes_sha256: String,
}

pub fn scientific_hash(value: &Value) -> Result<String, DbError> {
    bounded_object(value, MAX_SOURCE_BYTES)?;
    fn canonical(v: &Value) -> Value {
        match v {
            Value::Object(o) => Value::Object(o.iter().collect::<std::collections::BTreeMap<_,_>>()
                .into_iter().map(|(k,v)|(k.clone(),canonical(v))).collect()),
            Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
            _ => v.clone(),
        }
    }
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(&canonical(value)).map_err(crate::json_error)?)))
}

pub fn decode_proof(identity: &ArtifactIdentity) -> Result<Option<NativeOriginalProof>, DbError> {
    let Some(value) = identity.provenance.get(KEY) else { return Ok(None); };
    bounded_object(value, MAX_IDENTITY_BYTES)?;
    let proof: NativeOriginalProof = serde_json::from_value(value.clone()).map_err(crate::json_error)?;
    if proof.version != 1 || proof.kernel != KERNEL
        || proof.study_identity.len()!=32 || !proof.study_identity.bytes().all(|b|b.is_ascii_hexdigit())
        || [&proof.native_spec_sha256,&proof.winner_sha256,&proof.model_daily_sha256,&proof.minutes_sha256]
            .into_iter().any(|s|!historical::valid_hash(s))
        || identity.historical_input_hash.is_some() {
        return Err(invalid("native_original_proof_invalid"));
    }
    proof.objective.validate().map_err(|_|invalid("native_original_objective_invalid"))?;
    Ok(Some(proof))
}

/// Saved-only checks. `origin` remains the native saved schema, not a legacy DTO.
/// The trusted CPU producer owns robust selection; storage independently binds
/// its full cell, all science, objective, ownership and exact daily payload.
pub fn validate_source(identity:&ArtifactIdentity, numerical:&Value, spec:&Value, search:&Value,
    replay:&Value, study_identity:&str, cutoff:i64) -> Result<NativeOriginalProof, DbError> {
    let proof=decode_proof(identity)?.ok_or_else(||invalid("native_original_proof_missing"))?;
    let origin=&proof.origin;
    let winner=&search["best"];
    let objective=&origin["objective"];
    let native_params: setups_domain::ResistanceShortParams = serde_json::from_value(origin["params"].clone()).map_err(crate::json_error)?;
    native_params.validate().map_err(|_|invalid("native_original_params_invalid"))?;
    if search["format"]!=FORMAT || replay["format"]!=FORMAT || spec["algorithmId"]!="resistance_short"
        || spec["algorithmVersion"]!=setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION
        || spec["direction"]!="short" || proof.study_identity!=study_identity
        || search["nativeSpecSha256"]!=proof.native_spec_sha256 || scientific_hash(winner)?!=proof.winner_sha256
        || origin!=&replay["origin"] || origin["version"]!=1 || origin["algorithmId"]!=spec["algorithmId"]
        || origin["algorithmVersion"]!=spec["algorithmVersion"]
        || origin["studyHash"]!=search["studyHash"] || origin["inputHash"]!=search["inputHash"]
        || origin["params"]!=winner["trial"]["params"] || origin["candidateId"]!=winner["trial"]["candidate_id"]
        || origin["researchHash"]!=winner["research_hash"] || origin["profile"]!=search["profile"]
        || origin["profile"]["profile_id"]!=identity.slot_id.to_string()
        || origin["profile"]["min_setups_per_day"].as_f64().is_none()
        || origin["profile"]["min_setups_per_day"].as_f64()!=spec["minSetupsPerDay"].as_f64()
        || origin["options"]["run_id"]!=format!("continuous/{}/{}",identity.generation_id,identity.study_id)
        || origin["options"]["from_unix"].as_i64()!=Some(identity.from_unix)
        || origin["options"]["to_unix"].as_i64()!=Some(identity.to_unix)
        || origin["options"]["bootstrap"]!=serde_json::json!({"kind":"causal_warmup","emission_floor":identity.from_unix})
        || spec["fromUnix"].as_i64()!=Some(identity.from_unix) || spec["toUnix"].as_i64()!=Some(identity.to_unix)
        || cutoff!=identity.observation_cutoff || objective["observation_cutoff"].as_i64()!=Some(cutoff)
        || serde_json::json!(proof.objective.trend_mode)!=objective["trend_mode"]
        || serde_json::json!(proof.objective.trend_bend_days)!=objective["trend_bend_days"]
        || serde_json::json!(proof.objective.trend_blend_lambda)!=objective["trend_blend_lambda"]
        || serde_json::json!(proof.objective.forecast)!=objective["forecast"]
        || objective["trend_mode"]!=spec["trendMode"] || objective["forecast"]!=spec["forecast"]
        || identity.forecast!=proof.objective.forecast
        || proof.selection["tpPct"].as_f64()!=Some(identity.tp_pct)
        || proof.selection["slPct"].as_f64()!=Some(identity.sl_pct) {
        return Err(invalid("native_original_source_mismatch"));
    }
    let cells=winner["matrix"].as_array().ok_or_else(||invalid("native_original_matrix_missing"))?;
    let mut matching=cells.iter().filter(|c|c["tpPct"].as_f64()==Some(identity.tp_pct)&&c["slPct"].as_f64()==Some(identity.sl_pct));
    if matching.next()!=Some(&proof.selected_cell) || matching.next().is_some()
        || (winner["recommendation"].is_object() && winner["recommendation"]!=proof.selection) {
        return Err(invalid("native_original_pair_mismatch"));
    }
    let mut analytics=origin["research"]["analytics"].clone();
    if !analytics.is_object() { return Err(invalid("native_original_analytics_missing")); }
    analytics["horizonMinutes"]=origin["research"]["horizon_minutes"].clone();
    let artifact=decode_numerical(numerical)?;
    let selected=artifact.selected_cell.as_ref().ok_or_else(||invalid("native_original_metrics_missing"))?;
    let daily:Vec<UtcDailyInput>=artifact.daily.as_ref().ok_or_else(||invalid("native_original_daily_missing"))?
        .iter().map(|d|UtcDailyInput{day_start_unix:d.day_start_unix,row_count:d.row_count,tp_count:d.tp_count,sl_count:d.sl_count,mean_r:d.mean_r}).collect();
    let series=artifact.objective_series(proof.objective).map_err(|_|invalid("native_original_model_invalid"))?;
    if artifact.native_manual_original || artifact.source.forecast!=identity.forecast
        || artifact.source.derived_snapshot_id!=artifact_key(identity)?
        || artifact.source.study_id!=identity.study_id.to_string()
        || artifact.source.generation_id.as_deref()!=Some(identity.generation_id.to_string().as_str())
        || artifact.source.profile_id.as_deref()!=Some(identity.slot_id.to_string().as_str())
        || artifact.source.provenance.algorithm_id!="resistance_short"
        || artifact.source.provenance.algorithm_version!=setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION
        || artifact.source.provenance.optimizer_version!="resistance-native-study-1"
        || serde_json::json!(artifact.source.provenance.seed)!=spec["seed"]
        || serde_json::json!(artifact.source.direction)!="short"
        || artifact.from_unix!=identity.from_unix || artifact.to_unix!=identity.to_unix
        || artifact.source.provenance.observation_cutoff!=cutoff
        || artifact.source.tp_pct!=identity.tp_pct || artifact.source.sl_pct!=identity.sl_pct
        || serde_json::to_value(&artifact.source.analytics).map_err(crate::json_error)?!=analytics
        || identity.effective_analytics!=analytics
        || proof.selected_cell["tpCount"].as_u64()!=Some(selected.tp_count)
        || proof.selected_cell["slCount"].as_u64()!=Some(selected.sl_count)
        || proof.selected_cell["closedCount"].as_u64()!=Some(selected.closed_count)
        || proof.selection["rawR"].as_f64()!=selected.raw_r.as_ref().copied()
        || artifact.matrix_mean_r.as_ref().copied()!=winner["mean_score"].as_f64()
        || captured_outcome_hash(&daily)?!=proof.model_daily_sha256
        || series.decision_r.as_ref().copied()!=proof.selected_cell["riskExpectancy"].as_f64()
        || (!proof.objective.trend_mode.is_mean() && series.forecast_r.as_ref().copied()!=proof.selection["forecastR"].as_f64()) {
        return Err(invalid("native_original_metrics_mismatch"));
    }
    Ok(proof)
}

pub fn validate_saved_gate(identity:&ArtifactIdentity, numerical:&Value, gate:&crate::continuous::recovery::Gate) -> Result<NativeOriginalProof,DbError> {
    let proof=decode_proof(identity)?.ok_or_else(||invalid("native_original_proof_missing"))?;
    let analysis=&gate.result["analytics"];
    let expected_selected=analysis["winner"].get("recommendation").filter(|v|!v.is_null());
    let artifact=decode_numerical(numerical)?;
    if gate.result["format"]!=FORMAT
        || analysis["origin"]!=proof.origin || scientific_hash(&analysis["winner"])?!=proof.winner_sha256
        || gate.result["studyHash"]!=proof.origin["studyHash"] || gate.result["inputHash"]!=proof.origin["inputHash"]
        || analysis["gatePassed"].as_bool()!=Some(gate.accepted)
        || gate.accepted!=expected_selected.is_some() || gate.selected.as_ref()!=expected_selected
        || gate.mean!=analysis["winner"]["mean_score"].as_f64()
        || serde_json::json!(artifact.source.provenance.snapshot_hash)!=identity.provenance["snapshotHash"]
        || serde_json::json!(artifact.source.provenance.captured_at)!=identity.provenance["capturedAt"] {
        return Err(invalid("native_original_gate_mismatch"));
    }
    Ok(proof)
}

pub(crate) fn validate_gate(identity:&ArtifactIdentity, numerical:&Value, private:&Value, gate:&crate::continuous::recovery::Gate) -> Result<NativeOriginalProof,DbError> {
    let proof=validate_saved_gate(identity,numerical,gate)?;
    if private["nativeStudySha256"]!=proof.native_spec_sha256 {return Err(invalid("native_original_private_identity_mismatch"));}
    Ok(proof)
}

/// Survives private-input cleanup; absence is legacy, presence is a promise.
pub(crate) async fn publish_reference_in(tx:&mut Transaction<'_,Postgres>, identity:&ArtifactIdentity, proof:&NativeOriginalProof) -> Result<(),DbError> {
    let reference=serde_json::to_value(NativeOriginalReference{version:1,kernel:KERNEL.into(),artifact_key:artifact_key(identity)?,minutes_sha256:proof.minutes_sha256.clone()}).map_err(crate::json_error)?;
    let linked:bool=sqlx::query_scalar("select exists(select 1 from continuous_generations g join study_expectancy_artifacts a on a.id=g.expectancy_artifact_id join replay_batches b on b.id=g.replay_batch_id where g.id=$1 and g.owner_id=$2 and g.study_id=$3 and g.slot_id=$4 and a.owner_id=g.owner_id and a.source_generation_id=g.id and a.source_study_id=g.study_id and a.source_slot_id=g.slot_id and a.artifact_key=$5 and a.revision_key='original' and b.owner_id=g.owner_id and b.origin='continuous' and b.continuous_generation_id=g.id and b.expectancy_artifact_id=a.id)")
        .bind(identity.generation_id).bind(&identity.owner_id).bind(identity.study_id).bind(identity.slot_id).bind(artifact_key(identity)?).fetch_one(&mut **tx).await?;
    if !linked {return Err(invalid("native_original_link_mismatch"));}
    let written=sqlx::query("update continuous_generations set replay_manifest=jsonb_set(replay_manifest,'{nativeOriginal}',$2) where id=$1 and replay_manifest is not null and not (replay_manifest ? 'nativeOriginal')")
        .bind(identity.generation_id).bind(&reference).execute(&mut **tx).await?.rows_affected();
    if written==0 {
        let matches:bool=sqlx::query_scalar("select replay_manifest->'nativeOriginal'=$2 from continuous_generations where id=$1")
            .bind(identity.generation_id).bind(reference).fetch_one(&mut **tx).await?;
        if !matches {return Err(invalid("native_original_reference_conflict"));}
    }
    Ok(())
}

/// Called only under the existing transaction/fence, before returning a stored
/// gate or deleting private inputs. Completed ACKs retain the durable promise.
pub(crate) async fn verify_committed_in(tx:&mut Transaction<'_,Postgres>, job:&ChainJob, private:&Value, gate:&crate::continuous::recovery::Gate) -> Result<(),DbError> {
    let row=sqlx::query("select g.expectancy_artifact_id,g.replay_manifest->'nativeOriginal' reference,coalesce(a.gate_expectancy_required,false) required,a.snapshot_manifest from continuous_generations g left join continuous_runtime_artifacts a on a.generation_id=g.id where g.id=$1 and g.owner_id=$2 and g.study_id=$3 and g.slot_id=$4")
        .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.study_id).bind(job.slot_id).fetch_one(&mut **tx).await?;
    let reference:Option<Value>=row.try_get("reference")?;
    if reference.is_none() && !row.try_get::<bool,_>("required")? {return Ok(());}
    let reference:NativeOriginalReference=serde_json::from_value(reference.ok_or_else(||invalid("native_original_reference_missing"))?).map_err(crate::json_error)?;
    let id:i64=row.try_get::<Option<i64>,_>("expectancy_artifact_id")?.ok_or_else(||invalid("native_original_artifact_missing"))?;
    let saved=sqlx::query("select artifact_key,identity,numerical_snapshot from study_expectancy_artifacts where id=$1 and owner_id=$2 and source_generation_id=$3 and source_study_id=$4 and source_slot_id=$5 and revision_key='original' and octet_length(identity::text)<=32768 and octet_length(numerical_snapshot::text)<=1048576")
        .bind(id).bind(&job.lease.owner_id).bind(job.generation_id).bind(job.study_id).bind(job.slot_id).fetch_optional(&mut **tx).await?.ok_or_else(||invalid("native_original_artifact_missing"))?;
    let identity:ArtifactIdentity=serde_json::from_value(saved.try_get("identity")?).map_err(crate::json_error)?;
    let numerical:Value=saved.try_get("numerical_snapshot")?;
    let proof=validate_gate(&identity,&numerical,private,gate)?;
    let batch=super::validate_source_in(tx,&identity,&numerical).await?;
    let linked:bool=sqlx::query_scalar("select exists(select 1 from replay_batches where id=$1 and owner_id=$2 and origin='continuous' and continuous_generation_id=$3 and expectancy_artifact_id=$4)")
        .bind(batch).bind(&job.lease.owner_id).bind(job.generation_id).bind(id).fetch_one(&mut **tx).await?;
    if !linked || reference.version!=1 || reference.kernel!=KERNEL || reference.artifact_key!=artifact_key(&identity)?
        || reference.artifact_key!=saved.try_get::<String,_>("artifact_key")? || reference.minutes_sha256!=proof.minutes_sha256 {
        return Err(invalid("native_original_reference_mismatch"));
    }
    if let Some(snapshot)=row.try_get::<Option<Value>,_>("snapshot_manifest")? {
        if snapshot["version"]!=2 || snapshot["snapshotHash"]!=identity.provenance["snapshotHash"] || snapshot["capturedAt"]!=identity.provenance["capturedAt"] {
            return Err(invalid("native_original_frozen_manifest_mismatch"));
        }
    }
    crate::study_display::verify_native_continuous_in(tx,id,&proof.minutes_sha256).await
}
