//! Muted bootstrap, fenced handoff and opt-in atomic active pages.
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
        started:Instant, competing:bool, active:&[Arc<ActiveAdaptiveSlot>],target:i64) -> Result<usize,WorkerError> {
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
            let Some(instrument)=listed(catalog,key) else {
                self.shutdown_warmup(control).await?;
                return Ok(pages);
            };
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
                    if self.directional_promotion {
                        let available=limits.max_profile_bytes.saturating_sub(self.state.retained_profile_bytes());
                        let prior=active.iter().find(|p|p.slot_id==lease.slot_id).map(Arc::as_ref);
                        let promoted=match profile.direction.as_str() {
                            "long"=>promote::<true>(data,client,catalog,owner,prior,target,available,stopped).await,
                            "short"=>promote::<false>(data,client,catalog,owner,prior,target,available,stopped).await,
                            _=>Err(invalid("invalid registered warmup direction")),
                        };
                        match promoted {
                            Ok(true)=>{
                                self.discard_warmup("directional_promoted").await?;
                                return Ok(pages);
                            }
                            Ok(false)=>{},
                            Err(error)=>{
                                self.shutdown_warmup(control).await?;
                                return Err(error);
                            }
                        }
                    }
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

fn listed<'a>(catalog:&'a [CatalogInstrument],key:&Value)->Option<&'a CatalogInstrument> {
    let mut matches=catalog.iter().filter(|i|key["exchange"]==i.exchange && key["category"]==i.category && key["symbol"]==i.symbol);
    matches.next().filter(|i|i.status=="active" && i.id>0 && matches.next().is_none())
}

async fn incumbent(pool:&PgPool,p:&ActiveAdaptiveSlot,id:i64)->Result<Option<live::ActiveTriangleCheckpoint>,WorkerError> {
    let mut tx=pool.begin().await?;
    let old=live::read_active_triangle(&mut tx,p,id).await?;
    tx.commit().await?;
    Ok(old)
}

impl AdaptiveLiveRuntime {
    // One guarded scan per turn. Never advance past unpublished signals.
    pub(super) async fn advance_directional(&mut self,pool:&PgPool,client:&MarketDataClient,
        catalog:&[CatalogInstrument],active:&[Arc<ActiveAdaptiveSlot>],target:i64,stopped:&AtomicBool) {
        let members=||active.iter().flat_map(|p|p.spec["instruments"].as_array().into_iter().flatten().map(move |key|(p,key)));
        let count=members().count();
        if count==0 || stopped.load(Ordering::SeqCst) {return;}
        let index=self.directional_cursor%count;
        self.directional_cursor=(index+1)%count;
        let Some((p,key))=members().nth(index) else {return};
        let Some(item)=listed(catalog,key) else {return};
        let step=async {
            let Some(old)=incumbent(pool,p,item.id).await? else {return Ok::<_,WorkerError>(())};
            if old.cursor>=target {return Ok(());}
            let end=target.min(old.cursor.saturating_add(1000*60));
            let (at,body,source,signals)=match p.direction.as_str() {
                "long"=>VerifiedHistory::prepare_triangle_publication::<true>(client,item,&old,end).await?,
                "short"=>VerifiedHistory::prepare_triangle_publication::<false>(client,item,&old,end).await?,
                _=>return Err(invalid("invalid registered warmup direction")),
            };
            if stopped.load(Ordering::SeqCst) {return Ok(());}
            if signals.is_empty() {
                live::advance_triangle(pool,p,&old,&source,at,&body).await?;
            } else if self.directional_publication {
                live::publish_triangle_page(pool,p,&old,&source,at,&body,&signals).await?;
            }
            Ok(())
        };
        if let Err(error)=step.await {
            lifecycle::emit(Level::Warn,"directional_active_deferred",json!({"generation_id":p.generation_id,
                "instrument_id":item.id,"error_code":diagnostics::error_code(&error)}));
        }
    }
}

async fn promote<const B:bool>(pool:&PgPool,client:&MarketDataClient,catalog:&[CatalogInstrument],
    owner:&Warmup,prior:Option<&ActiveAdaptiveSlot>,target:i64,mut available:usize,stopped:&AtomicBool)
    ->Result<bool,WorkerError> {
    let p=&owner.pending.profile;
    let permit=owner.supervisor.permit();
    let anchor=owner.lease.initialization.anchor_close_unix;
    if prior.map(|old|old.generation_id)!=owner.pending.expected_active_generation_id || anchor>target {return Ok(false);}
    let scope=p.spec["instruments"].as_array().ok_or_else(||invalid("missing promotion scope"))?;
    let mut prepared=Vec::new();
    let mut watermark=None;
    let started=Instant::now();
    for key in scope {
        if stopped.load(Ordering::SeqCst) || started.elapsed()>=WARMUP_TIME_SLICE || available<3*setups_indicators::MAX_CHECKPOINT_BYTES {return Ok(false);}
        let Some(item)=listed(catalog,key) else {return Ok(false)};
        let lease=permit.confirmed_lease(&owner.lease)?;
        let Some((source,cursor,body))=live::read_pending_triangle(pool,&lease,item.id).await? else {return Ok(false)};
        let saved=live::ActiveTriangleCheckpoint {source,cursor,body,catch_up_through:None,
            gap_minutes:live::triangle_gap(&p.analytics)?,generation_id:lease.generation_id,
            control_revision:lease.config_revision,watermark:anchor,algorithm_id:lease.algorithm_id.clone(),
            instrument_id:item.id,emit_from:lease.initialization.emit_from_close_unix,winner:p.params.clone()};
        let old=if let Some(profile)=prior {
            let Some(old)=incumbent(pool,profile,item.id).await? else {return Ok(false)};
            // Never hand off across an unread incumbent minute (including a
            // signal page with publication disabled).
            if old.cursor!=target || old.cursor<anchor || old.cursor-anchor>1000*60 {return Ok(false);}
            VerifiedHistory::restore_active_triangle::<B>(client,item,&old).await?;
            Some(old)
        } else {None};
        let frontier=old.as_ref().map_or(anchor,|o|o.cursor);
        if watermark.replace(frontier).is_some_and(|w|w!=frontier) {return Ok(false);}
        let advanced=if frontier>anchor {
            Some(VerifiedHistory::catch_up_triangle::<B>(client,item,&saved,frontier).await?)
        } else {
            VerifiedHistory::restore_active_triangle::<B>(client,item,&saved).await?;
            None
        };
        available=available.saturating_sub(saved.body.len()+old.as_ref().map_or(0,|o|o.body.len())
            +advanced.as_ref().map_or(0,|a|a.1.len()));
        prepared.push((saved,old,advanced));
    }
    let Some(watermark)=watermark else {return Ok(false)};
    let positions:Vec<_>=prepared.iter().map(|(saved,old,advanced)| {
        let (source,body,raw)=advanced.as_ref().map_or((&saved.source,&saved.body,None),|(_,bytes,source,raw)|(source,bytes,*raw));
        live::TrianglePosition {instrument:saved.instrument_id,source,body,cursor:watermark,
            replacement:old.as_ref().map(|incumbent|live::TriangleReplacement {incumbent,
                anchor_source:&saved.source,anchor_body:&saved.body,catch_up_raw:raw})}
    }).collect();
    let lease=permit.confirmed_lease(&owner.lease)?;
    if stopped.load(Ordering::SeqCst) {return Ok(false);}
    if watermark!=anchor && !live::report_warmup(pool,&lease,"ready",Some(watermark),None).await? {return Ok(false);}
    permit.check()?;
    if stopped.load(Ordering::SeqCst) {return Ok(false);}
    Ok(live::promote_triangle(pool,&lease,p,watermark,prior,&positions).await?)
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
