use super::*;
use crate::continuous::{ContinuousRuntimeConfig, directional_study_request, runtime::DirectionalSnapshot};
use crate::optimization::snapshot::exact::ExactSnapshot;
use crate::resources::ComputeBudget;
use setups_worker::triangle_frames::TriangleFrameSnapshot;

pub(in crate::continuous) fn format_identity(job:&ChainJob, saved:bool) -> Value {
    let mut id=identity(job);
    if saved { id["inputFormat"]=json!("directional-saved-frames-v3"); }
    id
}

pub(in crate::continuous) async fn saved_format(pool:&PgPool,job:&ChainJob)->Result<bool,JobError> {
    let id:Option<Value>=sqlx::query_scalar("select identity from continuous_runtime_artifacts where generation_id=$1")
        .bind(job.generation_id).fetch_optional(pool).await.map_err(|e|database(e.into()))?;
    match id {
        Some(id) if id==format_identity(job,true)=>Ok(true),
        Some(id) if id==identity(job)=>Ok(false),
        _=>Err(error("frozen_input_storage","missing or incompatible directional identity")),
    }
}

pub(in crate::continuous) async fn stored_identity(pool:&PgPool,job:&ChainJob)->Result<Value,JobError> {
    Ok(format_identity(job,saved_format(pool,job).await?))
}

pub(in crate::continuous) async fn load_search(pool:&PgPool,job:&ChainJob,config:&ContinuousRuntimeConfig,
    budget:&Arc<ComputeBudget>,cancel:&CancellationToken)->Result<DirectionalSnapshot,JobError> {
    let saved=saved_format(pool,job).await?;
    let (mut input,frames,digest)=load_versioned(pool,job,config,budget,cancel,saved).await?;
    if saved { input.saved=Some((frames,digest)); }
    Ok(input)
}

const PIPE_BYTES: usize = 4 * storage::CHUNK_BYTES;

pub(in crate::continuous) fn binding(job: &ChainJob) -> [u8; 32] {
    let mut writer = HashWriter(Sha256::new());
    serde_json::to_writer(&mut writer, &identity(job)).expect("infallible hash sink");
    writer.0.finalize().into()
}

pub(in crate::continuous) async fn validate(pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig)
    -> Result<(core::StudyRequest, core::ContinuousContext), JobError> {
    let request = directional_study_request(job, &config.optimizer)
        .map_err(|e| error("invalid_persisted_spec", e))?;
    let current = setups_db::continuous::recovery::active_job(pool, &job.lease).await.map_err(database)?;
    if current.as_ref().is_none_or(|current| identity(current) != identity(job)) {
        return Err(error("frozen_input_storage", "directional generation or lease changed"));
    }
    let matches: bool = sqlx::query_scalar(
        "select exists(select 1 from continuous_generations g join continuous_slots s
         on s.id=g.slot_id and s.owner_id=g.owner_id and s.algorithm_id=g.algorithm_id
         where g.id=$1 and g.owner_id=$2 and g.algorithm_id=$3 and s.id=$4
         and g.spec->'minSetupsPerDay'=to_jsonb(s.min_setups_per_day::double precision)
         and s.min_setups_per_day::double precision=$5)")
        .bind(job.generation_id).bind(&job.lease.owner_id).bind(&job.algorithm_id)
        .bind(job.slot_id).bind(request.0.min_setups_per_day)
        .fetch_one(pool).await.map_err(|e| database(e.into()))?;
    if !matches {
        return Err(error("frozen_input_slot_mismatch", "directional slot or frequency changed"));
    }
    Ok(request)
}

pub(crate) async fn persist(
    pool: &PgPool, job: &ChainJob, input: Arc<DirectionalSnapshot>, config: &ContinuousRuntimeConfig,
    budget: &Arc<ComputeBudget>, cancel: &CancellationToken, wait: std::time::Duration,
) -> Result<(), JobError> {
    persist_versioned(pool,job,input,config,budget,cancel,wait,None).await
}

pub(crate) async fn persist_versioned(
    pool: &PgPool, job: &ChainJob, input: Arc<DirectionalSnapshot>, config: &ContinuousRuntimeConfig,
    budget: &Arc<ComputeBudget>, cancel: &CancellationToken, wait: std::time::Duration,
    frames: Option<Vec<TriangleFrameSnapshot>>,
) -> Result<(), JobError> {
    let (spec, context) = validate(pool, job, config).await?;
    if input.binding != binding(job) || input.spec != spec || input.context.observation_cutoff != context.observation_cutoff
        || input.snapshots.iter().any(|s| s.cutoff != job.observation_cutoff)
    {
        return Err(error("frozen_input_encode", "directional snapshot identity mismatch"));
    }
    let captured = input.snapshots.iter().map(|s| &s.captured_at).max().cloned()
        .ok_or_else(|| error("frozen_input_encode", "empty directional snapshot"))?;
    // The acquisition owner cancels this I/O token on shutdown too.
    let _pipe = crate::continuous::runtime::directional_lease(budget,1,PIPE_BYTES,cancel,cancel,wait).await?;
    let resident = input.snapshots.iter().map(ExactSnapshot::retained_bytes).sum::<usize>();
    // Reserve for this bundle, not the entire process quota. Include the frame
    // decoder's temporary JSON allowance as well as already retained groups.
    let mut cap = resident.saturating_add(input.snapshots.len() * 4096);
    if let Some(groups) = &frames {
        for frame in groups {
            let mut count = CountBytes(0);
            frame.stream_study_frames(&mut count).map_err(|e|error("frozen_input_encode",e))?;
            cap=cap.saturating_add(frame.retained_bytes.max(count.0.saturating_mul(8).saturating_add(8192)));
        }
    }
    let cap=cap.min(config.optimizer.max_snapshot_bytes);
    persist_stream(pool, job, format_identity(job,frames.is_some()), cap, config.max_runtime_bytes, config.max_database_bytes,
        &config.replay_admission, cancel, captured, None, move |writer, limits| {
            if let Some(frames)=frames {
                let owned=Arc::try_unwrap(input).map_err(|_|core::StudyError::InvalidInput("shared continuous bundle".into()))?;
                return ExactSnapshot::write_continuous_bundle(&(owned.snapshots,owned.catalog),&frames,&spec,owned.binding,writer,limits);
            }
            ExactSnapshot::write_bound(&input.snapshots, &input.catalog, &spec, input.binding, writer, limits)
        }).await
}

struct CountBytes(usize);
impl std::io::Write for CountBytes {
    fn write(&mut self, data:&[u8])->std::io::Result<usize> {
        self.0=self.0.saturating_add(data.len());
        Ok(data.len())
    }
    fn flush(&mut self)->std::io::Result<()> {Ok(())}
}

pub(crate) async fn load(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<ComputeBudget>, cancel: &CancellationToken,
) -> Result<DirectionalSnapshot, JobError> {
    load_versioned(pool,job,config,budget,cancel,false).await.map(|v|v.0)
}

pub(crate) async fn load_versioned(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<ComputeBudget>, cancel: &CancellationToken, saved:bool,
) -> Result<(DirectionalSnapshot,Vec<TriangleFrameSnapshot>,String), JobError> {
    let (spec, context) = validate(pool, job, config).await?;
    let id = format_identity(job,saved);
    let binding = binding(job);
    let cap = encoded_cap(config.optimizer.max_snapshot_bytes)?;
    let manifest = storage::load_manifest(pool, job, &id, cap).await.map_err(database)?;
    let mut digest = FrozenInputDigest { encoded_bytes: manifest.encoded_bytes, sha256: [0; 32] };
    for (i, byte) in digest.sha256.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&manifest.sha256[2*i..2*i+2], 16).map_err(|e| error("frozen_input_corrupt", e))?;
    }
    // Bounded exact frames; the decoder charges allocations before reserving row vectors.
    let decoded = (manifest.encoded_bytes as usize).saturating_mul(if saved { 8 } else { 4 })
        .saturating_add(spec.instruments.len() * if saved { 16384 } else { 4096 }).min(config.optimizer.max_snapshot_bytes);
    let mut memory = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(cancelled()),
        grant = budget.reserve_replay((decoded + PIPE_BYTES) as u64) =>
            grant.map_err(|_| error("resource_limit", "directional restore exceeds budget"))?,
    };
    let (spec, snapshots, catalog, frames) = load_stream(pool, job, &id, &manifest, cap, cancel, move |reader| {
        if saved {
            let ((snapshots,catalog),frames)=ExactSnapshot::read_continuous_bundle(reader,&spec,binding,&digest,&limits(decoded,cap))?;
            return Ok((spec,snapshots,catalog,frames));
        }
        let (snapshots, catalog) = ExactSnapshot::read_bound(reader, &spec, binding, &digest, &limits(decoded, cap))?;
        Ok((spec, snapshots, catalog,Vec::new()))
    }).await?;
    if manifest.snapshot_hash != manifest.sha256 || snapshots.iter().any(|s| s.cutoff != job.observation_cutoff)
        || snapshots.iter().map(|s| &s.captured_at).max() != Some(&manifest.captured_at)
    {
        return Err(error("frozen_input_corrupt", "directional snapshot provenance mismatch"));
    }
    let retained = snapshots.iter().map(ExactSnapshot::retained_bytes).sum::<usize>()
        + frames.iter().map(|f|f.retained_bytes).sum::<usize>()
        + catalog.instruments.capacity() * size_of::<setups_mdclient::CatalogInstrument>()
        + catalog.instruments.iter().map(|i| i.exchange.capacity()+i.category.capacity()+i.symbol.capacity()+i.status.capacity()).sum::<usize>();
    if retained>decoded {return Err(error("resource_limit","directional restore exceeds reservation"));}
    memory.trim_replay(retained as u64, 0);
    Ok((DirectionalSnapshot { spec, context, snapshots, catalog, binding, saved:None, _memory: memory },frames,manifest.sha256))
}
