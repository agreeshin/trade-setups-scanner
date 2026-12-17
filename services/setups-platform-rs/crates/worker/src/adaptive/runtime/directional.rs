//! Muted bootstrap only. The shared Warmup owns one in-flight instrument;
//! completed instruments belong to the fenced pending store, never live state.
use super::*;
use crate::live::VerifiedHistory;

#[derive(Default)]
pub(super) struct Progress {
    pub(super) completed: usize,
    pub(super) head: Option<live::ActiveTriangleCheckpoint>,
}

impl AdaptiveLiveRuntime {
    pub(super) async fn directional_tick(&mut self, control:&PgPool, data:&PgPool,
        client:&MarketDataClient, catalog:&[CatalogInstrument], stopped:&AtomicBool,
        started:Instant, competing:bool) -> Result<usize,WorkerError> {
        let Some(owner)=self.warmup.as_mut().filter(|w|w.directional.is_some()) else {return Ok(0)};
        let limits=&self.state.limits;
        let scope=owner.pending.profile.spec["instruments"].as_array()
            .filter(|s|!s.is_empty() && s.len()<=limits.max_symbols)
            .ok_or_else(||invalid("directional warmup scope budget"))?;
        // One previous and one replacement checkpoint can coexist during a page.
        if limits.warmup_pages_per_turn==0 || limits.max_profiles==0 ||
            limits.max_profile_bytes.saturating_sub(self.state.retained_profile_bytes())
                < 2*setups_indicators::MAX_CHECKPOINT_BYTES {
            return Err(invalid("directional warmup page or checkpoint budget"));
        }
        let budget=if competing {1} else {limits.warmup_pages_per_turn};
        let mut pages=0;
        while pages<budget && started.elapsed()<WARMUP_TIME_SLICE && !stopped.load(Ordering::SeqCst) {
            let progress=owner.directional.as_mut().unwrap();
            let key=&scope[progress.completed];
            let mut matches=catalog.iter().filter(|i|key["exchange"]==i.exchange && key["category"]==i.category && key["symbol"]==i.symbol);
            let instrument=matches.next().filter(|i|i.status=="active" && i.id>0 && matches.next().is_none())
                .ok_or_else(||invalid("missing or ambiguous directional warmup instrument"))?;
            let permit=owner.supervisor.permit();
            let lease=permit.confirmed_lease(&owner.lease)?;
            let profile=&owner.pending.profile;
            let complete=match profile.direction.as_str() {
                "long"=>progress.page::<true>(data,client,instrument,profile,&lease,permit,stopped).await?,
                "short"=>progress.page::<false>(data,client,instrument,profile,&lease,permit,stopped).await?,
                _=>return Err(invalid("invalid registered warmup direction")),
            };
            pages+=1;
            if stopped.load(Ordering::SeqCst) {break;}
            if complete {
                progress.completed+=1;
                if progress.completed==scope.len() {
                    let lease=permit.confirmed_lease(&owner.lease)?;
                    if !live::report_warmup(control,&lease,"ready",Some(lease.initialization.anchor_close_unix),None).await? {
                        return Err(WorkerError::WarmupControl(WarmupControlOutcome::RenewalRejected));
                    }
                    // Pending readiness is durable; no activation or publication authority.
                    self.shutdown_warmup(control).await?;
                    return Ok(pages);
                }
            }
            tokio::task::yield_now().await;
        }
        if stopped.load(Ordering::SeqCst) {self.shutdown_warmup(control).await?;}
        Ok(pages)
    }
}

impl Progress {
    async fn page<const B:bool>(&mut self,pool:&PgPool,client:&MarketDataClient,
        instrument:&CatalogInstrument,profile:&ActiveAdaptiveSlot,lease:&live::WarmupLease,
        permit:&supervision::Permit,stopped:&AtomicBool) -> Result<bool,WorkerError> {
        let anchor=lease.initialization.anchor_close_unix;
        let mut head=match self.head.take() {
            Some(head)=>head,
            None=>{
                if let Some((source,cursor,body))=live::read_pending_triangle(pool,lease,instrument.id).await? {
                    let saved=live::ActiveTriangleCheckpoint {source,cursor,body,catch_up_through:None,
                        gap_minutes:live::triangle_gap(&profile.analytics)?,generation_id:lease.generation_id,
                        control_revision:lease.config_revision,watermark:anchor,algorithm_id:lease.algorithm_id.clone(),
                        instrument_id:instrument.id,emit_from:lease.initialization.emit_from_close_unix,winner:profile.params.clone()};
                    VerifiedHistory::restore_active_triangle::<B>(client,instrument,&saved).await?;
                    permit.check()?;
                    return Ok(true);
                }
                VerifiedHistory::capture_waiting_triangle::<B>(client,instrument,profile,anchor,anchor).await?
                    .ok_or_else(||invalid("directional warmup history unavailable"))?
            }
        };
        permit.check()?;
        if stopped.load(Ordering::SeqCst) {return Ok(false);}
        let (at,body,source,_)=VerifiedHistory::catch_up_triangle::<B>(client,instrument,&head,anchor).await?;
        if at<=head.cursor || at>anchor || body.len()>setups_indicators::MAX_CHECKPOINT_BYTES {
            return Err(invalid("invalid directional warmup page"));
        }
        let lease=permit.confirmed_lease(lease)?;
        if stopped.load(Ordering::SeqCst) {return Ok(false);}
        if at==anchor {
            if !live::save_pending_triangle(pool,&lease,instrument.id,&source,&body).await? {
                return Err(invalid("directional pending checkpoint rejected"));
            }
        } else {
            head.cursor=at;
            head.body=body;
            head.source=source;
            self.head=Some(head);
        }
        permit.check()?;
        permit.progress();
        Ok(at==anchor)
    }
}
