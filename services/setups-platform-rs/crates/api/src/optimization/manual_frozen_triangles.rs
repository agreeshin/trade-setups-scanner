use super::*;
use crate::optimization::snapshot::exact::ExactSnapshot;
use db::triangles as store;
use setups_mdclient::InstrumentsResponse;
use tokio_util::sync::CancellationToken;
use setups_worker::triangle_frames::TriangleFrameSnapshot;

// V3 records follow the manifest's instrument order. The caller owns the
// remaining budget after minutes, chunk buffers and previously restored frames.
fn frame_budget(len: usize, remaining: usize) -> io::Result<()> {
    // Conservative peak estimate for JSON bytes, growing event vectors and strings.
    if len == 0 || len > remaining.saturating_sub(8192) / 8 {
        return Err(io::Error::other("triangle frame decode budget exceeded"));
    }
    Ok(())
}

#[allow(dead_code)]
pub(super) fn write_frame_record(
    writer: &mut impl Write, input: &TriangleFrameSnapshot, minutes: &[u8;32], remaining: usize,
) -> io::Result<[u8;32]> {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0 = self.0.checked_add(data.len()).ok_or_else(|| io::Error::other("frame length overflow"))?;
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> { Ok(()) }
    }
    let mut count = Count(0);
    input.stream_study_frames(&mut count)?;
    frame_budget(count.0, remaining)?;
    let digest = input.study_digest(minutes).map_err(|e| io::Error::other(e.to_string()))?;
    writer.write_all(&(count.0 as u64).to_le_bytes())?;
    input.stream_study_frames(writer)?;
    Ok(digest)
}

#[allow(dead_code)]
pub(super) fn read_frame_record(
    reader: &mut impl Read, minutes: &[u8;32], expected: &[u8;32], remaining: usize,
) -> io::Result<TriangleFrameSnapshot> {
    let mut header = [0;8];
    reader.read_exact(&mut header)?;
    let len = usize::try_from(u64::from_le_bytes(header)).map_err(io::Error::other)?;
    frame_budget(len, remaining)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len).map_err(io::Error::other)?;
    bytes.resize(len, 0);
    reader.read_exact(&mut bytes)?;
    TriangleFrameSnapshot::read_study_frames(&bytes, minutes, expected, len, remaining-len)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

#[test]
fn manual_frame_records_offline() {
    use setups_worker::triangle_frames::TriangleFrameEvent;
    let mut input = TriangleFrameSnapshot {
        instrument_id: 42, target_unix: 120, warmup_target_unix: 0,
        warmup: vec![setups_indicators::TriangleWarmupFrame {timeframe:"2m".into(),bars:2,start_unix:0}],
        readiness: vec![], retained_bytes: 0, ranges: vec![(0,0,120)],
        snapshot_tokens: vec![setups_mdclient::TailReadToken {epoch:"fixture".into(),revision:"1".into()}],
        events: vec![TriangleFrameEvent {frame_index:0,timeframe:"2m".into(),open_at:0,close_at:120,bar:None,extrema:None}],
    };
    let mut bytes = Vec::new();
    let cap = 65536;
    let first = write_frame_record(&mut bytes,&input,&[1;32],cap).unwrap();
    input.instrument_id += 1;
    let second = write_frame_record(&mut bytes,&input,&[1;32],cap).unwrap();
    let mut reader = bytes.as_slice();
    let a = read_frame_record(&mut reader,&[1;32],&first,cap).unwrap();
    let b = read_frame_record(&mut reader,&[1;32],&second,cap-a.retained_bytes).unwrap();
    assert_eq!((a.instrument_id,b.instrument_id,reader.len()),(42,43,0));
    assert!(read_frame_record(&mut bytes.as_slice(),&[1;32],&second,cap).is_err());
    assert!(read_frame_record(&mut &bytes[..12],&[1;32],&first,cap).is_err());
    let mut limited = bytes.as_slice();
    assert!(read_frame_record(&mut limited,&[1;32],&first,8192).is_err());
    assert_eq!(limited.len(),bytes.len()-8);
}

use sha2::{Digest, Sha256};

struct Bundle<T> { stream: T, hash: Sha256, bytes: u64 }
impl<T> Bundle<T> {
    fn new(stream:T) -> Self { Self {stream,hash:Sha256::new(),bytes:0} }
    fn account(&mut self, data:&[u8]) { self.hash.update(data); self.bytes += data.len() as u64; }
}
impl<T:Write> Write for Bundle<T> {
    fn write(&mut self,data:&[u8])->io::Result<usize>{
        let n=self.stream.write(data)?; self.account(&data[..n]); Ok(n)
    }
    fn flush(&mut self)->io::Result<()> { self.stream.flush() }
}
impl<T:Read> Read for Bundle<T> {
    fn read(&mut self,data:&mut[u8])->io::Result<usize>{
        let n=self.stream.read(data)?; self.account(&data[..n]); Ok(n)
    }
}

fn bundle_error(e:impl std::fmt::Display)->core::StudyError { core::StudyError::InvalidInput(e.to_string()) }

const CONTINUOUS_V3: &[u8; 8] = b"CTFRM003";

// The minute codec emits records in request order, not market catalog order.
fn ordered_attachments<'a>(input: &'a Input, frames: &'a [TriangleFrameSnapshot], spec: &'a core::StudyRequest)
    -> impl Iterator<Item=Result<(&'a ExactSnapshot, &'a TriangleFrameSnapshot),core::StudyError>> {
    spec.instruments.iter().map(move |instrument| {
        let id=crate::optimization::snapshot::exact::catalog_id(&input.1,instrument)
            .map_err(|_|bundle_error("invalid triangle instrument"))?;
        input.0.iter().zip(frames).find(|(s,_)|s.instrument_id==id)
            .ok_or_else(||bundle_error("missing triangle attachment"))
    })
}

impl ExactSnapshot {
    pub(crate) fn write_continuous_bundle(
        input: &Input, frames: &[TriangleFrameSnapshot], spec: &core::StudyRequest, binding: [u8;32],
        writer: &mut impl Write, limits: &core::FrozenInputCodecLimits,
    ) -> Result<core::FrozenInputDigest,core::StudyError> {
        if frames.len()!=input.0.len() { return Err(bundle_error("missing continuous frames")); }
        let minutes=Self::write_bound(&input.0,&input.1,spec,binding,&mut io::sink(),limits)?;
        let mut out=Bundle::new(writer);
        out.write_all(CONTINUOUS_V3).map_err(bundle_error)?;
        out.write_all(&minutes.encoded_bytes.to_le_bytes()).map_err(bundle_error)?;
        out.write_all(&minutes.sha256).map_err(bundle_error)?;
        Self::write_bound(&input.0,&input.1,spec,binding,&mut out,limits)?;
        let mut remaining=input.0.iter().fold(limits.max_decoded_bytes,|n,s|n.saturating_sub(s.retained_bytes()));
        for pair in ordered_attachments(input,frames,spec) {
            let (s,f)=pair?;
            if f.instrument_id!=s.instrument_id || f.target_unix!=s.cutoff {return Err(bundle_error("continuous frame mismatch"));}
            out.write_all(&f.study_digest(&minutes.sha256).map_err(bundle_error)?).map_err(bundle_error)?;
            write_frame_record(&mut out,f,&minutes.sha256,remaining).map_err(bundle_error)?;
            remaining=remaining.checked_sub(f.retained_bytes).ok_or_else(||bundle_error("continuous frame budget"))?;
        }
        if out.bytes>limits.max_encoded_bytes {return Err(bundle_error("continuous bundle too large"));}
        Ok(core::FrozenInputDigest{encoded_bytes:out.bytes,sha256:out.hash.finalize().into()})
    }

    pub(crate) fn read_continuous_bundle(
        reader: &mut impl Read, spec: &core::StudyRequest, binding: [u8;32],
        expected: &core::FrozenInputDigest, limits: &core::FrozenInputCodecLimits,
    ) -> Result<(Input,Vec<TriangleFrameSnapshot>),core::StudyError> {
        if expected.encoded_bytes>limits.max_encoded_bytes {return Err(bundle_error("continuous bundle too large"));}
        let mut stream=Bundle::new(reader.take(expected.encoded_bytes));
        let mut magic=[0;8]; let mut len=[0;8]; let mut sha256=[0;32];
        stream.read_exact(&mut magic).map_err(bundle_error)?;
        if &magic!=CONTINUOUS_V3 {return Err(bundle_error("unknown continuous bundle"));}
        stream.read_exact(&mut len).map_err(bundle_error)?;
        stream.read_exact(&mut sha256).map_err(bundle_error)?;
        let minutes=core::FrozenInputDigest{sha256,encoded_bytes:u64::from_le_bytes(len)};
        let input=Self::read_bound(&mut (&mut stream).take(minutes.encoded_bytes),spec,binding,&minutes,limits)?;
        let mut remaining=input.0.iter().fold(limits.max_decoded_bytes,|n,s|n.saturating_sub(s.retained_bytes()));
        let mut frames=Vec::new();
        for s in &input.0 {
            let mut digest=[0;32];
            stream.read_exact(&mut digest).map_err(bundle_error)?;
            let f=read_frame_record(&mut stream,&sha256,&digest,remaining).map_err(bundle_error)?;
            if f.instrument_id!=s.instrument_id || f.target_unix!=s.cutoff {return Err(bundle_error("continuous frame mismatch"));}
            remaining-=f.retained_bytes;
            frames.push(f);
        }
        if stream.bytes!=expected.encoded_bytes || stream.hash.finalize()[..]!=expected.sha256 {
            return Err(bundle_error("continuous bundle digest mismatch"));
        }
        Ok((input,frames))
    }
}

#[allow(dead_code)]
pub(crate) async fn persist_bundle(pool:&PgPool,job:&Job,input:Input,frames:Vec<TriangleFrameSnapshot>,spec:&core::StudyRequest,max:usize,limits:&Limits,stop:&CancellationToken)->Result<SnapshotManifest,JobError>{
    let cutoff=input.0.first().ok_or_else(||error("empty triangle scope"))?.cutoff;
    let mut id=identity(job,spec,cutoff,max,limits)?;
    id["codec"]=store::FRAME_CODEC.into();
    store::check_job(pool,job).await.map_err(database)?;
    let cap=db::reserve(pool,job,&id,max.saturating_mul(3),limits).await.map_err(database)?;
    let spec=spec.clone();
    let cancel=stop.clone();
    let ((bytes,sha256,captured_at,observed),chunks)=encode(pool,job,max,cap,limits,stop,Some(&id),move|writer,codec| {
        if frames.len()!=input.0.len(){return Err(bundle_error("missing triangle attachments"));}
        let (_,captured_at,observed)=provenance(&input,&spec,&cancel)?;
        let minutes=ExactSnapshot::write_frozen(&input.0,&input.1,&spec,&mut io::sink(),codec)?;
        let mut out=Bundle::new(writer);
        out.write_all(&minutes.encoded_bytes.to_le_bytes()).map_err(bundle_error)?;
        out.write_all(&minutes.sha256).map_err(bundle_error)?;
        ExactSnapshot::write_frozen(&input.0,&input.1,&spec,&mut out,codec)?;
        let mut remaining=input.0.iter().fold(max,|n,s|n.saturating_sub(s.retained_bytes()));
        for pair in ordered_attachments(&input,&frames,&spec) {
            let (s,f)=pair?;
            if cancel.is_cancelled() || f.instrument_id!=s.instrument_id || f.target_unix>cutoff {return Err(bundle_error("invalid triangle attachment"));}
            let digest=f.study_digest(&minutes.sha256).map_err(bundle_error)?;
            out.write_all(&digest).map_err(bundle_error)?;
            write_frame_record(&mut out,f,&minutes.sha256,remaining).map_err(bundle_error)?;
            remaining=remaining.saturating_sub(f.retained_bytes);
        }
        Ok((out.bytes,format!("{:x}",out.hash.finalize()),captured_at,observed))
    }).await?;
    let manifest=SnapshotManifest{version:3,codec:store::FRAME_CODEC.into(),chunks,encoded_bytes:bytes,
        snapshot_hash:sha256.clone(),sha256,captured_at};
    store::seal(pool,job,&id,manifest.clone(),observed,limits).await.map_err(database)?;
    Ok(manifest)
}

#[allow(dead_code)]
pub(crate) async fn load_bundle(pool:&PgPool,job:&Job,spec:&core::StudyRequest,cutoff:i64,max:usize,limits:&Limits,stop:&CancellationToken)->Result<(Input,Vec<TriangleFrameSnapshot>,store::Pin),JobError>{
    let mut id=identity(job,spec,cutoff,max,limits)?;
    id["codec"]=store::FRAME_CODEC.into();
    store::check_job(pool,job).await.map_err(database)?;
    let (manifest,observed)=store::manifest(pool,job,&id,max.saturating_mul(3),limits).await.map_err(database)?;
    let spec=spec.clone();
    let cancel=stop.clone();
    let expected=manifest.clone();
    let (input,frames)=decode(pool,job,&manifest,max,stop,Some(&id),move|reader,codec|{
        let mut stream=Bundle::new(reader);
        let mut len=[0;8]; let mut sha256=[0;32];
        stream.read_exact(&mut len).map_err(bundle_error)?;
        stream.read_exact(&mut sha256).map_err(bundle_error)?;
        let minutes=core::FrozenInputDigest{sha256,encoded_bytes:u64::from_le_bytes(len)};
        let input=ExactSnapshot::read_frozen(&mut (&mut stream).take(minutes.encoded_bytes),&spec,&minutes,codec)?;
        let (_,captured,actual)=provenance(&input,&spec,&cancel)?;
        let mut remaining=input.0.iter().fold(max,|n,s|n.saturating_sub(s.retained_bytes()));
        let mut frames=Vec::new();
        for s in &input.0 {
            let mut digest=[0;32];
            stream.read_exact(&mut digest).map_err(bundle_error)?;
            let f=read_frame_record(&mut stream,&sha256,&digest,remaining).map_err(bundle_error)?;
            if cancel.is_cancelled() || f.instrument_id!=s.instrument_id || s.cutoff!=cutoff || f.target_unix>cutoff {return Err(bundle_error("triangle attachment mismatch"));}
            remaining-=f.retained_bytes;
            frames.push(f);
        }
        if stream.bytes!=expected.encoded_bytes || format!("{:x}",stream.hash.finalize())!=expected.sha256
            || expected.snapshot_hash!=expected.sha256 || actual!=observed || captured!=expected.captured_at {
            return Err(bundle_error("triangle bundle mismatch"));
        }
        Ok((input,frames))
    }).await?;
    store::check_job(pool,job).await.map_err(database)?;
    Ok((input,frames,store::Pin{identity:id,manifest,observed}))
}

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
    let v3=db::artifact(pool,job,limits).await.map_err(database)?
        .is_some_and(|a| a.identity["codec"]==store::FRAME_CODEC);
    let (input,frames,pin)=if v3 {
        load_bundle(pool,job,&spec,cutoff,compute.max_snapshot_bytes,limits,stop).await?
    } else {
        let (input,pin)=load_pinned(pool,job,&spec,cutoff,compute.max_snapshot_bytes,limits,stop).await?;
        (input,Vec::new(),pin)
    };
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
            return core::export_bound_partial(&spec,ExactSnapshot::catalog_rows(&input.1),
                ExactSnapshot::prefixes(&input.0),&compute,&bytes,limits.max_checkpoint_bytes as usize,
                ||stop.is_cancelled(),v3.then_some(pin.manifest.snapshot_hash.as_str())).map_err(error);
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
        let mut compute=compute;
        let mut bars=Vec::new();
        for frame in &frames {
            let extra=frame.events.len().saturating_mul(std::mem::size_of::<(&str,Option<setups_indicators::TriangleBar>,Option<(i64,i64)>)>()+3*std::mem::size_of::<usize>());
            compute.max_snapshot_bytes=compute.max_snapshot_bytes.checked_sub(frame.retained_bytes.saturating_add(extra))
                .ok_or_else(||error("triangle group budget exceeded"))?;
            bars.push(frame.events.iter().map(|e|(e.timeframe.as_str(),e.bar,e.extrema)).collect::<Vec<_>>());
        }
        let mut groups=Vec::new();
        for (frame,rows) in frames.iter().zip(&bars) {
            let mut offset=0;
            let mut list=Vec::with_capacity(rows.len());
            for group in frame.events.chunk_by(|a,b|a.close_at==b.close_at) {
                list.push((group[0].close_at,&rows[offset..offset+group.len()]));
                offset+=group.len();
            }
            groups.push((frame.instrument_id,list));
        }
        let saved=groups.iter().map(|(id,g)|(*id,g.as_slice())).collect();
        core::search_bound_triangles(&spec,ExactSnapshot::catalog_rows(&input.1),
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
        },&admit,v3.then_some((&saved,pin.manifest.snapshot_hash.as_str()))).map_err(error)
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
