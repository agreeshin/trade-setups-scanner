use super::*;
use crate::optimization::snapshot::exact::ExactSnapshot;
use db::triangles as store;
use setups_mdclient::InstrumentsResponse;
use tokio_util::sync::CancellationToken;

pub(crate) type Input = (Vec<ExactSnapshot>, InstrumentsResponse);

pub(crate) fn identity(job:&Job, spec:&core::StudyRequest, cutoff:i64, max_decoded:usize, limits:&Limits)->Result<Value,JobError>{
    if !limits.validate() || max_decoded==0 || cutoff%60!=0 || serde_json::from_value::<core::StudyRequest>(job.study.spec.clone()).map_err(error)? != *spec {
        return Err(error("incompatible triangle study/limits"));
    }
    let request=core::triangle_input_codec::request_hash(spec).map_err(error)?;
    Ok(serde_json::json!({"codec":store::CODEC,"studyId":job.study.id,"ownerId":job.study.owner_id,
        "request":request,"cutoff":cutoff,"maxDecoded":max_decoded,"limits":limits,"pins":job.limits}))
}

fn provenance(input:&Input,spec:&core::StudyRequest,stop:&CancellationToken)->Result<(String,String,i64),core::StudyError>{
    let mut hash=core::TriangleInputHash::new(spec)?;
    let mut captured_at=String::new();
    for instrument in &spec.instruments {
        let missing=|| core::StudyError::InvalidInput("triangle scope mismatch".into());
        let source=input.1.instruments.iter().find(|i|i.exchange==instrument.exchange && i.category==instrument.category && i.symbol==instrument.symbol).ok_or_else(missing)?;
        let s=input.0.iter().find(|s|s.instrument_id==source.id).ok_or_else(missing)?;
        let prefix=ExactSnapshot::prefixes(std::slice::from_ref(s)).next().ok_or_else(missing)?;
        hash.source(&prefix);
        captured_at=captured_at.max(prefix.captured_at);
        for (at,row) in prefix.minutes {
            if stop.is_cancelled(){return Err(core::StudyError::Execution("manual_shutdown_deferred".into()));}
            hash.minute(at,row);
        }
    }
    let (digest,cutoff)=hash.finish();
    Ok((digest,captured_at,cutoff))
}

pub(crate) async fn persist(pool:&PgPool,job:&Job,input:Arc<Input>,spec:&core::StudyRequest,max_decoded:usize,limits:&Limits,stop:&CancellationToken)->Result<SnapshotManifest,JobError>{
    let cutoff=input.0.first().ok_or_else(||error("empty triangle scope"))?.cutoff;
    let id=identity(job,spec,cutoff,max_decoded,limits)?;
    store::check_job(pool,job).await.map_err(database)?;
    let cap=db::reserve(pool,job,&id,max_decoded.saturating_mul(3),limits).await.map_err(database)?;
    let spec=spec.clone();
    let cancel=stop.clone();
    let ((digest,(snapshot_hash,captured_at,observed)),chunks)=encode(pool,job,max_decoded,cap,limits,stop,Some(&id),move|writer,codec| {
        let digest=ExactSnapshot::write_frozen(&input.0,&input.1,&spec,writer,codec)?;
        Ok((digest,provenance(&input,&spec,&cancel)?))
    }).await?;
    let manifest=SnapshotManifest{version:2,codec:store::CODEC.into(),chunks,encoded_bytes:digest.encoded_bytes,
        sha256:digest.sha256.iter().map(|b|format!("{b:02x}")).collect(),snapshot_hash,captured_at};
    store::seal(pool,job,&id,manifest.clone(),observed,limits).await.map_err(database)?;
    Ok(manifest)
}

pub(crate) async fn load(pool:&PgPool,job:&Job,spec:&core::StudyRequest,cutoff:i64,max_decoded:usize,limits:&Limits,stop:&CancellationToken)->Result<Input,JobError>{
    Ok(load_pinned(pool,job,spec,cutoff,max_decoded,limits,stop).await?.0)
}

async fn load_pinned(pool:&PgPool,job:&Job,spec:&core::StudyRequest,cutoff:i64,max_decoded:usize,limits:&Limits,stop:&CancellationToken)->Result<(Input,store::Pin),JobError>{
    let id=identity(job,spec,cutoff,max_decoded,limits)?;
    store::check_job(pool,job).await.map_err(database)?;
    let (manifest,observed)=store::manifest(pool,job,&id,max_decoded.saturating_mul(3),limits).await.map_err(database)?;
    let mut sha256=[0;32];
    for (index,byte) in sha256.iter_mut().enumerate(){*byte=u8::from_str_radix(&manifest.sha256[index*2..index*2+2],16).map_err(error)?;}
    let expected=core::FrozenInputDigest{sha256,encoded_bytes:manifest.encoded_bytes};
    let spec=spec.clone();
    let cancel=stop.clone();
    let (input,(hash,captured_at,actual))=decode(pool,job,&manifest,max_decoded,stop,Some(&id),move|reader,codec|{
        let input=ExactSnapshot::read_frozen(reader,&spec,&expected,codec)?;
        let metadata=provenance(&input,&spec,&cancel)?;
        Ok((input,metadata))
    }).await?;
    if actual!=observed || input.0.iter().any(|s|s.cutoff!=cutoff) || hash!=manifest.snapshot_hash || captured_at!=manifest.captured_at {return Err(error("triangle manifest provenance mismatch"));}
    store::check_job(pool,job).await.map_err(database)?;
    Ok((input,store::Pin{identity:id,manifest,observed}))
}

/// Internal claimed-job bridge. The caller owns pause_ack and terminal publication.
pub(crate) async fn search_claimed(pool:&PgPool,job:&Job,cutoff:i64,compute:&core::StudyLimits,
    limits:&Limits,stop:&CancellationToken,mut progress:impl FnMut(core::StudyUpdate)+Send+'static,
)->Result<Option<core::ManualSearchExit>,JobError>{
    let spec:core::StudyRequest=serde_json::from_value(job.study.spec.clone()).map_err(error)?;
    let (input,pin)=load_pinned(pool,job,&spec,cutoff,compute.max_snapshot_bytes,limits,stop).await?;
    let restored=pin.restore(pool,job,limits).await.map_err(database)?;
    let cancel=Arc::new(core::CancelToken::new());
    let pause=Arc::new(core::CancelToken::new());
    let waiting=Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (cpu_cancel,cpu_pause,cpu_waiting)=(cancel.clone(),pause.clone(),waiting.clone());
    let (status_pool,status_job)=(pool,job);
    let (pool,job,compute,limits,stop)=(pool.clone(),job.clone(),compute.clone(),limits.clone(),stop.clone());
    let runtime=tokio::runtime::Handle::current();
    let mut cpu=tokio::task::spawn_blocking(move|| {
        if let Some((sequence,bytes))=&restored {
            if core::triangle_checkpoint_sequence(bytes).map_err(error)? != *sequence {return Err(error("checkpoint sequence mismatch"));}
        }
        let (cancel,pause)=(cpu_cancel,cpu_pause);
        let status=runtime.block_on(db::status(&pool,&job)).map_err(database)?;
        if status=="cancel_requested" {
            let Some((_,bytes))=restored else {return Ok(None)};
            return core::export_triangle_partial(&spec,ExactSnapshot::catalog_rows(&input.1),
                ExactSnapshot::prefixes(&input.0),&compute,&bytes,limits.max_checkpoint_bytes as usize,
                ||stop.is_cancelled()).map_err(error);
        }
        if status=="pausing" || stop.is_cancelled() { pause.cancel(); }
        let control=core::ManualSearchControl{cancel:&cancel,pause:&pause,
            remaining_budget:crate::optimization::manual_runtime::remaining_budget(spec.max_seconds,job.elapsed_ms()),
            resume_checkpoint:restored.as_ref().map(|(_,bytes)|bytes.as_slice()),max_checkpoint_bytes:limits.max_checkpoint_bytes as usize};
        let progress=|update| {
            if stop.is_cancelled(){pause.cancel();}
            progress(update);
        };
        let admit=|wanted,bytes,deadline| {
            cpu_waiting.store(true,std::sync::atomic::Ordering::Release);
            let grant=crate::resources::ComputeBudget::process().search_packet(wanted,bytes,deadline,|| {
                if stop.is_cancelled(){pause.cancel();}
                cancel.is_cancelled() || pause.is_cancelled()
            });
            cpu_waiting.store(false,std::sync::atomic::Ordering::Release);
            grant
        };
        core::search_triangles_budgeted(&spec,ExactSnapshot::catalog_rows(&input.1),
            ExactSnapshot::prefixes(&input.0),&compute,control,progress,|info,bytes| {
            let status=loop {
                match runtime.block_on(pin.save(&pool,&job,info.sequence,bytes,&limits)) {
                    Ok(status)=>break status,
                    Err(e) if setups_db::continuous::recovery::is_transient(&e) && !stop.is_cancelled()=>std::thread::sleep(std::time::Duration::from_millis(500)),
                    Err(e)=>return Err(core::StudyError::Execution(format!("manual checkpoint not acknowledged: {e}"))),
                }
            };
            if status=="cancel_requested" {cancel.cancel();}
            if status=="pausing" || stop.is_cancelled(){pause.cancel();}
            Ok(if pause.is_cancelled(){core::CheckpointAction::Suspend}else{core::CheckpointAction::Continue})
        },&admit).map_err(error)
    });
    // While queued there is no checkpoint ACK to deliver Pause/Stop.
    let mut failure=None;
    loop {
        tokio::select! {
            result=&mut cpu=>return failure.map_or_else(||result.map_err(error)?,Err),
            _=tokio::time::sleep(crate::optimization::POLL), if failure.is_none()=>{
                if !waiting.load(std::sync::atomic::Ordering::Acquire){continue;}
                match db::status(status_pool,status_job).await {
                    Ok(s) if s=="cancel_requested"=>cancel.cancel(),
                    Ok(s) if s=="pausing"=>pause.cancel(),
                    Err(e) if !setups_db::continuous::recovery::is_transient(&e)=>{failure=Some(database(e));cancel.cancel();}
                    _=>{}
                }
            }
        }
    }
}
