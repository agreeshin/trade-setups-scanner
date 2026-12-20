//! Muted bootstrap, fenced handoff and opt-in atomic active pages.
use super::*;
use crate::live::VerifiedHistory;

#[derive(Default)]
pub(super) struct Progress {
    pub(super) completed: usize,
    pub(super) head: Option<live::ActiveTriangleCheckpoint>,
    // Muted candidate heads belong only to this warmup lease. The durable
    // anchor stays unchanged until the final, all-instrument CAS.
    catch_up: BTreeMap<i64,(live::ActiveTriangleCheckpoint,Option<i64>)>,
}

enum Promotion { Yield, Deferred, Committed }
enum Page { More, Ready, Absent(&'static str) }

fn scope_key(key:&Value)->Result<String,WorkerError> {
    let field=|name:&str|key[name].as_str().ok_or_else(||invalid("invalid triangle scope member"));
    Ok(format!("{}/{}/{}",field("exchange")?,field("category")?,field("symbol")?))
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
            let permit=owner.supervisor.permit();
            let profile=&owner.pending.profile;
            if progress.completed==scope.len() {
                let available=limits.max_profile_bytes.saturating_sub(self.state.retained_profile_bytes());
                let prior=active.iter().find(|p|p.slot_id==owner.lease.slot_id).map(Arc::as_ref);
                let promoted=match profile.direction.as_str() {
                    "long"=>promote::<true>(data,client,catalog,owner,prior,target,available,stopped,started,&mut pages,budget).await,
                    "short"=>promote::<false>(data,client,catalog,owner,prior,target,available,stopped,started,&mut pages,budget).await,
                    _=>Err(invalid("invalid registered warmup direction")),
                };
                match promoted {
                    Ok(Promotion::Yield) if !stopped.load(Ordering::SeqCst)=>{},
                    Ok(Promotion::Committed)=>self.discard_warmup("directional_promoted").await?,
                    Ok(_)=>{self.shutdown_warmup(control).await?;},
                    Err(error)=>{self.shutdown_warmup(control).await?;return Err(error);}
                }
                return Ok(pages);
            }
            let key=&scope[progress.completed];
            let lease=permit.confirmed_lease(&owner.lease)?;
            let complete=match (listed(catalog,key)?,profile.direction.as_str()) {
                (None,_)=>Page::Absent("not_listed"),
                (Some(instrument),"long")=>progress.page::<true>(data,client,instrument,profile,&lease,permit,stopped).await?,
                (Some(instrument),"short")=>progress.page::<false>(data,client,instrument,profile,&lease,permit,stopped).await?,
                _=>return Err(invalid("invalid registered warmup direction")),
            };
            pages+=1;
            if stopped.load(Ordering::SeqCst) {break;}
            if let Page::Absent(reason)=complete {
                progress.head=None;
                owner.waiting.insert(scope_key(key)?,reason.into());
            }
            if !matches!(complete,Page::More) {
                progress.completed+=1;
                if progress.completed==scope.len() {
                    if owner.waiting.len()==scope.len() {
                        self.shutdown_warmup(control).await?;
                        return Ok(pages);
                    }
                    let lease=permit.confirmed_lease(&owner.lease)?;
                    if !live::report_warmup(control,&lease,"ready",Some(lease.initialization.anchor_close_unix),None).await? {
                        return Err(WorkerError::WarmupControl(WarmupControlOutcome::RenewalRejected));
                    }
                }
            }
            tokio::task::yield_now().await;
        }
        if stopped.load(Ordering::SeqCst) {self.shutdown_warmup(control).await?;}
        Ok(pages)
    }
}

fn listed<'a>(catalog:&'a [CatalogInstrument],key:&Value)->Result<Option<&'a CatalogInstrument>,WorkerError> {
    let mut matches=catalog.iter().filter(|i|key["exchange"]==i.exchange && key["category"]==i.category && key["symbol"]==i.symbol);
    let Some(item)=matches.next() else {return Ok(None)};
    if item.id<=0 || matches.next().is_some() {return Err(invalid("ambiguous triangle catalog member"));}
    Ok((item.status=="active").then_some(item))
}

async fn incumbent(pool:&PgPool,p:&ActiveAdaptiveSlot,id:i64)->Result<Option<live::ActiveTriangleCheckpoint>,WorkerError> {
    let mut tx=pool.begin().await?;
    let old=live::read_active_triangle(&mut tx,p,id).await?;
    tx.commit().await?;
    Ok(old)
}

// Capture returns None for an empty prefix before inspecting its token. Only
// accept a positive guarded absence proof, never a failed or ambiguous read.
async fn confirm_absence(client:&MarketDataClient,id:i64,anchor:i64)->Result<(),WorkerError> {
    let tail=client.tail_batch_guarded(&TailBatchQuery {instrument_ids:vec![id],from_unix:anchor-60,to_unix:anchor},
        &[setups_mdclient::TailReadGuardQuery {instrument_id:id,from_unix:0,to_unix:0,previous:None}])
        .await.map_err(|e|invalid(&e.to_string()))?;
    if !tail.instruments.first().is_some_and(|row| row.instrument_id==id && row.status=="known"
        && row.earliest_stored_open_time_unix.is_none_or(|at|at>=anchor && at%60==0)
        && row.candles.is_empty() && row.read_guard.as_ref().is_some_and(|g|g.status==setups_mdclient::TailReadGuardStatus::Valid)) {
        return Err(invalid("unproven triangle history absence"));
    }
    Ok(())
}

async fn join<const B:bool>(pool:&PgPool,client:&MarketDataClient,item:&CatalogInstrument,p:&ActiveAdaptiveSlot,
    entry:&live::LiveInstrumentReadiness,target:i64,stopped:&AtomicBool)->Result<(),WorkerError> {
    if target<entry.publication_floor_close_unix {return Ok(());}
    let old=match entry.reason.as_deref() {
        Some("no_data"|"not_listed")=>VerifiedHistory::capture_waiting_triangle::<B>(client,item,p,entry.publication_floor_close_unix,target).await?,
        Some("catch_up_pending")=>live::read_joining_triangle(pool,p,item.id).await?,
        _=>return Err(invalid("unknown triangle waiting state")),
    };
    let Some(old)=old else {return Ok(())};
    if stopped.load(Ordering::SeqCst) || old.catch_up_through.is_some_and(|end|end>target) {return Ok(());}
    let version=p.spec["algorithmVersion"].as_str().ok_or_else(||invalid("missing triangle version"))?;
    let page=VerifiedHistory::warm_triangle::<B>(client,item,&old,target,version).await?;
    if !stopped.load(Ordering::SeqCst) {live::join_triangle_page(pool,p,&old,target,&page).await?;}
    Ok(())
}

impl AdaptiveLiveRuntime {
    // Alternate independently rotating cohorts, starting with hot traffic.
    pub(super) async fn advance_directional(&mut self,pool:&PgPool,client:&MarketDataClient,
        catalog:&[CatalogInstrument],active:&[Arc<ActiveAdaptiveSlot>],target:i64,stopped:&AtomicBool) {
        if active.is_empty() || stopped.load(Ordering::SeqCst) {return;}
        let members=||active.iter().flat_map(|p|p.live_readiness.iter().map(move |entry|(p,entry)));
        let ready=members().filter(|(_,r)|r.status=="ready").count();
        let waiting=members().filter(|(_,r)|r.status=="waiting").count();
        if ready+waiting==0 {return;}
        let joining=ready==0 || (waiting>0 && self.directional_waiting_turn);
        self.directional_waiting_turn=!joining;
        let select=|cursor:&mut usize,count:usize,status:&str| {
            let index=*cursor%count;
            *cursor=(index+1)%count;
            let (p,entry)=members().filter(|(_,r)|r.status==status).nth(index)?;
            let item=p.spec["instruments"].as_array().and_then(|keys|keys.iter().find(|k|scope_key(k).is_ok_and(|s|s==entry.instrument_key)))
                .ok_or_else(||invalid("triangle readiness outside scope")).and_then(|key|listed(catalog,key));
            Some((p,entry,item))
        };
        // A missing catalog entry consumes its waiting turn, not the ready work budget.
        let candidate=if joining {select(&mut self.directional_waiting_cursor,waiting,"waiting")} else {None};
        let (p,entry,item,joining)=match candidate {
            None | Some((_,_,Ok(None))) if ready>0 => {
                let Some((p,entry,item))=select(&mut self.directional_cursor,ready,"ready") else {return};
                (p,entry,item,false)
            }
            Some((p,entry,item))=>(p,entry,item,true),
            None=>return,
        };
        let step=async {
            let Some(item)=item? else {return Ok(())};
            if joining {
                if self.state.limits.max_profile_bytes.saturating_sub(self.state.retained_profile_bytes())<2*setups_indicators::MAX_CHECKPOINT_BYTES {
                    return Err(invalid("triangle join checkpoint budget"));
                }
                return match p.direction.as_str() {
                    "long"=>join::<true>(pool,client,item,p,entry,target,stopped).await,
                    "short"=>join::<false>(pool,client,item,p,entry,target,stopped).await,
                    _=>Err(invalid("invalid registered join direction")),
                };
            }
            let Some(old)=incumbent(pool,p,item.id).await? else {return Ok::<_,WorkerError>(())};
            if old.cursor>=target {return Ok(());}
            let end=target.min(old.cursor.saturating_add(1000*60));
            let version=p.spec["algorithmVersion"].as_str().ok_or_else(||invalid("missing triangle version"))?;
            let (at,body,source,signals)=match p.direction.as_str() {
                "long"=>VerifiedHistory::publication_page::<true>(client,item,&old,end,version).await?,
                "short"=>VerifiedHistory::publication_page::<false>(client,item,&old,end,version).await?,
                _=>return Err(invalid("invalid registered warmup direction")),
            };
            if stopped.load(Ordering::SeqCst) {return Ok(());}
            if signals.is_empty() {
                live::advance_triangle(pool,p,&old,&source,at,&body).await?;
            } else {
                live::publish_triangle_page(pool,p,&old,&source,at,&body,&signals).await?;
            }
            Ok(())
        };
        if let Err(error)=step.await {
            lifecycle::emit(Level::Warn,"directional_active_deferred",json!({"generation_id":p.generation_id,
                "instrument_key":entry.instrument_key,"error_code":diagnostics::error_code(&error)}));
        }
    }
}

async fn promote<const B:bool>(pool:&PgPool,client:&MarketDataClient,catalog:&[CatalogInstrument],
    owner:&mut Warmup,prior:Option<&ActiveAdaptiveSlot>,target:i64,mut available:usize,stopped:&AtomicBool,
    started:Instant,pages:&mut usize,budget:usize) ->Result<Promotion,WorkerError> {
    use Promotion::{Committed,Deferred,Yield};
    let p=&owner.pending.profile;
    let version=p.spec["algorithmVersion"].as_str().ok_or_else(||invalid("missing triangle version"))?;
    let permit=owner.supervisor.permit();
    let anchor=owner.lease.initialization.anchor_close_unix;
    if prior.map(|old|old.generation_id)!=owner.pending.expected_active_generation_id || anchor>target {return Ok(Deferred);}
    let scope=p.spec["instruments"].as_array().ok_or_else(||invalid("missing promotion scope"))?;
    let heads=&mut owner.directional.as_mut().unwrap().catch_up;
    for (head,_) in heads.values() {available=available.saturating_sub(head.body.capacity());}
    let watermark=if prior.is_some() {target} else {anchor};
    let absent:Vec<_>=owner.waiting.iter().map(|(key,reason)|live::WaitingInstrument {
        instrument_key:key.clone(),reason:reason.clone()}).collect();
    let mut prepared=Vec::new();
    for key in scope {
        if owner.waiting.contains_key(&scope_key(key)?) {continue;}
        if stopped.load(Ordering::SeqCst) || available<3*setups_indicators::MAX_CHECKPOINT_BYTES {return Ok(Deferred);}
        if started.elapsed()>=WARMUP_TIME_SLICE {return Ok(Yield);}
        let Some(item)=listed(catalog,key)? else {return Ok(Deferred)};
        let lease=permit.confirmed_lease(&owner.lease)?;
        let Some((source,cursor,body))=live::read_pending_triangle(pool,&lease,item.id).await? else {return Ok(Deferred)};
        if cursor!=anchor {return Ok(Deferred);}
        let saved=live::ActiveTriangleCheckpoint {source,cursor,body,catch_up_through:None,
            gap_minutes:live::triangle_gap(&p.analytics)?,generation_id:lease.generation_id,
            control_revision:lease.config_revision,watermark:anchor,algorithm_id:lease.algorithm_id.clone(),
            instrument_id:item.id,emit_from:lease.initialization.emit_from_close_unix,winner:p.params.clone()};
        let old=if let Some(profile)=prior {
            let Some(old)=incumbent(pool,profile,item.id).await? else {return Ok(Deferred)};
            // Never hand off across an unread incumbent minute.
            if old.cursor!=target {return Ok(Deferred);}
            Some(old)
        } else {None};
        if watermark>anchor {
            if !heads.contains_key(&item.id) && heads.len()>=scope.len() {return Ok(Deferred);}
            let (head,last)=heads.entry(item.id).or_insert_with(||(live::ActiveTriangleCheckpoint {
                source:saved.source.clone(),cursor:anchor,body:Vec::new(),catch_up_through:None,
                gap_minutes:saved.gap_minutes,generation_id:lease.generation_id,control_revision:lease.config_revision,
                watermark:anchor,algorithm_id:lease.algorithm_id.clone(),instrument_id:item.id,
                emit_from:saved.emit_from,winner:p.params.clone()},None));
            if head.cursor>watermark {return Ok(Deferred);}
            while head.cursor<watermark {
                if *pages>=budget || started.elapsed()>=WARMUP_TIME_SLICE {return Ok(Yield);}
                if available<saved.body.capacity()+old.as_ref().map_or(0,|o|o.body.capacity())+setups_indicators::MAX_CHECKPOINT_BYTES {
                    return Ok(Deferred);
                }
                permit.confirmed_lease(&lease)?;
                if stopped.load(Ordering::SeqCst) {return Ok(Deferred);}
                let end=watermark.min(head.cursor.saturating_add(1000*60));
                let from=if head.cursor==anchor {&saved} else {&*head};
                let (at,bytes,source,raw)=VerifiedHistory::warm_triangle::<B>(client,item,from,end,version).await?;
                permit.confirmed_lease(&lease)?;
                if stopped.load(Ordering::SeqCst) {return Ok(Deferred);}
                if at!=end || bytes.capacity()>setups_indicators::MAX_CHECKPOINT_BYTES {return Err(invalid("invalid promotion page"));}
                available=available.saturating_add(head.body.capacity()).saturating_sub(bytes.capacity());
                head.cursor=at;
                head.body=bytes;
                head.source=source;
                if raw.is_some() {*last=raw;}
                *pages+=1;
                permit.progress();
                tokio::task::yield_now().await;
            }
        }
        available=available.saturating_sub(saved.body.capacity()+old.as_ref().map_or(0,|o|o.body.capacity()));
        prepared.push((item,saved,old));
    }
    // Revalidate all detached prefixes in the committing turn, including heads
    // completed in an earlier slice. SQL then compares the original anchors and incumbents.
    let mut positions=Vec::with_capacity(prepared.len());
    for (item,saved,old) in &prepared {
        if started.elapsed()>=WARMUP_TIME_SLICE {return Ok(Yield);}
        permit.confirmed_lease(&owner.lease)?;
        if stopped.load(Ordering::SeqCst) {return Ok(Deferred);}
        let (head,raw)=heads.get(&item.id).map_or((saved,None),|(head,last)|(head,*last));
        if head.cursor!=watermark {return Ok(Deferred);}
        if let Some(old)=old {
            let incumbent_version=prior.and_then(|p|p.spec["algorithmVersion"].as_str())
                .ok_or_else(||invalid("missing incumbent triangle version"))?;
            VerifiedHistory::verify_pending_triangle::<B>(client,item,old,incumbent_version).await?;
            permit.check()?;
            if stopped.load(Ordering::SeqCst) {return Ok(Deferred);}
        }
        VerifiedHistory::verify_pending_triangle::<B>(client,item,head,version).await?;
        positions.push(live::TrianglePosition {instrument:saved.instrument_id,source:&head.source,body:&head.body,cursor:watermark,
            replacement:old.as_ref().map(|incumbent|live::TriangleReplacement {incumbent,
                anchor_source:&saved.source,anchor_body:&saved.body,catch_up_raw:raw})});
    }
    let lease=permit.confirmed_lease(&owner.lease)?;
    if stopped.load(Ordering::SeqCst) {return Ok(Deferred);}
    if watermark!=anchor && !live::report_warmup(pool,&lease,"ready",Some(watermark),None).await? {return Ok(Deferred);}
    let lease=permit.confirmed_lease(&lease)?;
    if stopped.load(Ordering::SeqCst) {return Ok(Deferred);}
    Ok(if live::promote_triangle(pool,&lease,p,watermark,prior,&positions,&absent).await? {Committed} else {Deferred})
}

impl Progress {
    async fn page<const B:bool>(&mut self,pool:&PgPool,client:&MarketDataClient,
        instrument:&CatalogInstrument,profile:&ActiveAdaptiveSlot,lease:&live::WarmupLease,
        permit:&supervision::Permit,stopped:&AtomicBool) -> Result<Page,WorkerError> {
        let anchor=lease.initialization.anchor_close_unix;
        let version = profile.spec["algorithmVersion"].as_str().ok_or_else(||invalid("missing triangle version"))?;
        if profile.algorithm_id != lease.algorithm_id || profile.spec["algorithmId"] != profile.algorithm_id
            || profile.spec["direction"] != (if B { "long" } else { "short" })
            || profile.result["best"]["params"] != profile.params {
            return Err(invalid("inconsistent triangle warmup winner"));
        }
        let mut head=match self.head.take() {
            Some(head)=>head,
            None=>{
                if let Some((source,cursor,body))=live::read_pending_triangle(pool,lease,instrument.id).await? {
                    let saved=live::ActiveTriangleCheckpoint {source,cursor,body,catch_up_through:None,
                        gap_minutes:live::triangle_gap(&profile.analytics)?,generation_id:lease.generation_id,
                        control_revision:lease.config_revision,watermark:anchor,algorithm_id:lease.algorithm_id.clone(),
                        instrument_id:instrument.id,emit_from:lease.initialization.emit_from_close_unix,winner:profile.params.clone()};
                    VerifiedHistory::verify_pending_triangle::<B>(client,instrument,&saved,version).await?;
                    permit.check()?;
                    return Ok(Page::Ready);
                }
                let Some(head)=VerifiedHistory::capture_waiting_triangle::<B>(client,instrument,profile,anchor,anchor).await? else {
                    confirm_absence(client,instrument.id,anchor).await?;
                    permit.check()?;
                    return Ok(Page::Absent("no_data"));
                };
                head
            }
        };
        permit.check()?;
        if stopped.load(Ordering::SeqCst) {return Ok(Page::More);}
        let (at,body,source,_)=VerifiedHistory::warm_triangle::<B>(client,instrument,&head,anchor,version).await?;
        if at<=head.cursor || at>anchor || body.len()>setups_indicators::MAX_CHECKPOINT_BYTES {
            return Err(invalid("invalid directional warmup page"));
        }
        let lease=permit.confirmed_lease(lease)?;
        if stopped.load(Ordering::SeqCst) {return Ok(Page::More);}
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
        Ok(if at==anchor {Page::Ready} else {Page::More})
    }
}
