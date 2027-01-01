use super::*;
use setups_analytics::{passes_price_change,TradeDirection};
use setups_mdclient::{MarketDataClient,CandlesQuery};
use serde_json::{Value,json};

pub(super) async fn send(pool:&PgPool,worker:&str,job:&TelegramJob,stopped:&AtomicBool,access:&impl RelayAccess)->Result<TelegramOutcome,WorkerError>{
    let now=chrono::Utc::now().timestamp();
    let fail=|code|TelegramOutcome::Failed{reason:reason(code)};
    let retry=|code|retry_outcome(job,code,None,now);
    let Some(channel)=job.channel_id.as_deref() else{return Ok(fail("missing_channel"))};
    if stopped.load(Ordering::SeqCst)||!db::permitted(pool,worker,job).await?{return Ok(disabled("delivery_fenced"))}
    let key=match access.key(){Ok(k)=>k,Err(e)=>return Ok(retry(e.code))};
    let session=match access.connect(&job.endpoint_url,&key).await{Ok(v)=>v,Err(e)=>return Ok(retry(e.code))};
    let probe=match session.request(Method::GET,v3::STATUS_PATH,&[],None).await {Ok(v)=>v,Err(e)=>return Ok(retry(e.code))};
    let status=if probe.status!=200 {return Ok(retry("relay_v3_unavailable"))} else {match serde_json::from_slice::<v3::RelayStatus>(&probe.body){Ok(s) if s.validate().is_ok()=>s,_=>return Ok(retry("relay_v3_unavailable"))}};
    if !status.telegram_ready{return Ok(retry("relay_v3_unavailable"))}
    let photo_supported=status.capabilities.iter().any(|value|value=="photo_png");
    let tall_supported=status.capabilities.iter().any(|value|value=="photo_png_tall");
    let edit_supported=status.capabilities.iter().any(|value|value=="message_edit");
    let body=if let Some(body)=&job.request_body {body.clone()} else {
        let mut content=match access.presentation(pool,job).await {
            Ok(v)=>v,
            Err(e) if e.code=="image_settings_unavailable"=>return Ok(retry(e.code)),
            Err(e)=>return Ok(fail(e.code)),
        };
        if !edit_supported && is_edit_placeholder(&content) {
            content.png=None;
            content.unavailable_reason=None;
        }
        if job.target.is_some() {
            let Some(plan)=db::confirmation_terms(&job.payload) else {return Ok(fail("invalid_confirmation_terms"))};
            if let Err(e)=confirmed(&mut content,plan) {return Ok(fail(e.code))}
        }
        let edit_settings=content.edit_settings.take();
        let rendered=match render_v2_message_with_tall(job,now,content,photo_supported,tall_supported){Ok(v)=>v,Err(e)=>return Ok(fail(e.code))};
        let mut value:Value=serde_json::from_slice(&rendered.body)?;
        value["version"]=json!(3);
        value["channelId"]=json!(channel);
        let bytes=serde_json::to_vec(&value)?;
        if v3::RelayMessage::parse(&bytes,now).is_err(){return Ok(fail("invalid_v3_message"))}
        let Some(body)=db::freeze_delivery(pool,worker,job,&bytes,rendered.diagnostic.as_ref(),edit_settings.as_ref()).await? else{return Ok(disabled("delivery_fenced"))};
        body
    };
    if !v3::RelayMessage::parse(&body,now).is_ok_and(|m|m.id==job.delivery_id && m.channel_id==channel && m.expires_at==job.expires_at_unix){return Ok(fail("invalid_frozen_message"))}
    if stopped.load(Ordering::SeqCst)||!db::permitted(pool,worker,job).await?||!db::renew(pool,worker,job).await?{return Ok(disabled("delivery_fenced"))}
    let reply=match session.request(Method::POST,v3::MESSAGES_PATH,&body,Some(job.expires_at_unix)).await{Ok(v)=>v,Err(e)=>return Ok(retry(e.code))};
    if reply.status==200 {
        let Some(receipt)=serde_json::from_slice::<v3::RelayMessageResponse>(&reply.body).ok().filter(|r|r.validate().is_ok() && r.id==job.delivery_id && r.channel_id==channel) else{return Ok(retry("invalid_relay_receipt"))};
        if let Some(message_id)=receipt.telegram_message_id
            && edit_supported
            && tall_supported
            && let Ok(sent)=v3::RelayMessage::parse(&body,now)
            && sent.attachment.is_some()
        {
            match db::frozen_edit_settings(pool, job).await {
                Ok(None) => (),
                Ok(Some(settings))=>{
                    match enqueue_chart_edit(pool,job,message_id,&body,&sent.text,&sent.entities,&settings).await {
                        Ok(true)=>(),
                        Ok(false)=>eprintln!("[telegram-delivery] job={} code=edit_capacity_skipped",job.id),
                        Err(error)=>eprintln!("[telegram-delivery] job={} code=edit_enqueue_failed error={}",job.id,setups_db::diagnostics::db_error_code(&error)),
                    }
                }
                Err(_)=>eprintln!("[telegram-delivery] job={} code=edit_settings_unavailable",job.id),
            }
        }
        return Ok(TelegramOutcome::Sent);
    }
    let Ok(error)=serde_json::from_slice::<v3::RelayErrorResponse>(&reply.body) else{return Ok(retry("invalid_relay_response"))};
    if error.validate().is_err(){return Ok(retry("invalid_relay_response"))}
    let body=serde_json::to_vec(&json!({"version":1,"code":error.code,"retryAfter":error.retry_after}))?;
    Ok(match classify_reply(SignedReply{status:reply.status,body},&job.delivery_id){
        DeliveryResult::Failed(code)=>fail(code),DeliveryResult::Retry{code,after,..}=>retry_outcome(job,code,after,now),DeliveryResult::Sent=>unreachable!()
    })
}

fn price(value:&Value)->Option<f64>{
    value.as_f64().or_else(||value.as_str()?.parse().ok()).filter(|p|p.is_finite()&&*p>0.)
}

pub(super) async fn check(job:&TelegramJob,market:&MarketDataClient)->Option<bool>{
    let target=job.target?;
    let r=db::confirmation_terms(&job.payload)?;
    let threshold=r.get("priceChangePct")?;
    if threshold.is_null(){return Some(true)}
    let direction=match r["direction"].as_str()? {"long"=>TradeDirection::Long,"short"=>TradeDirection::Short,_=>return None};
    let original=price(&job.payload["raw"]["closePrice"])?;
    let close=if target==job.raw_close_unix {original} else {
        let instrument=&job.payload["instrument"];
        let item=market.instruments().await.ok()?.into_iter().find(|i| instrument["exchange"]==i.exchange && instrument["category"]==i.category && instrument["symbol"]==i.symbol)?;
        let page=market.candles(&CandlesQuery{instrument_id:item.id,from_unix:target-60,to_unix:target,limit:Some(1),after_unix:None},Duration::from_secs(2)).await.ok()?;
        let [minute]=page.candles.as_slice() else{return None};
        if minute.open_time_unix!=target-60{return None}
        price(&json!(minute.close))?
    };
    Some(passes_price_change(original,close,direction,threshold.as_f64()?))
}

pub(super) fn triangle_text(job:&TelegramJob)->Result<TelegramV2Presentation,ClientFailure>{
    let bad=||ClientFailure::before("invalid_triangle_payload");
    let raw:setups_detector::triangles::TriangleSetup=serde_json::from_value(job.payload["raw"].clone()).map_err(|_|bad())?;
    let instrument=&job.payload["instrument"];
    let symbol=instrument["symbol"].as_str().ok_or_else(bad)?;
    let exchange=instrument["exchange"].as_str().ok_or_else(bad)?;
    let name=job.payload["externalName"].as_str().ok_or_else(bad)?;
    let long=job.algorithm_id=="triangles_bullish";
    if raw.close_time_unix!=job.raw_close_unix || (raw.direction==setups_domain::RecommendationDirection::Long)!=long{return Err(bad())}
    let r=&job.payload["recommendation"];
    let fixed = r.is_null() && job.slot_id.is_none() && job.fixed_config.is_some();
    if fixed {
        // Direction comes from the saved fixed analytics even when TP/SL are
        // both empty. The old WATCH label was caused by gating the side on
        // tpPct; a planless fixed setup is still a directional publication.
        let saved=setups_domain::parameter_metadata::fixed_analytics(
            &job.algorithm_id,
            job.payload.get("fixedRecommendation").filter(|value| !value.is_null()),
        ).map_err(|_|bad())?;
        let direction=match saved["direction"].as_str() {
            Some("long")=>setups_domain::RecommendationDirection::Long,
            Some("short")=>setups_domain::RecommendationDirection::Short,
            _=>return Err(bad()),
        };
        if (direction==setups_domain::RecommendationDirection::Long)!=long{return Err(bad())}
        let caption=crate::adaptive::triangle_caption(&crate::adaptive::TriangleCaption{
            symbol,exchange,direction,price:&raw.close_price.to_string(),close_unix:raw.close_time_unix,
            expectancy_r:None,tp_pct:saved["tpPct"].as_f64(),sl_pct:saved["slPct"].as_f64(),
            time_shift_minutes:saved["timeShiftMinutes"].as_i64().unwrap_or(0),
            price_change_pct:saved["priceChangePct"].as_f64(),external_name:name,
            timeframe:&raw.figure.timeframe,study:None,
        }).map_err(|_|bad())?;
        Ok(TelegramV2Presentation{text:caption.text,entities:caption.entities,png:None,unavailable_reason:None,edit_settings:None})
    } else if !r.is_null(){
        let saved:setups_domain::AdaptiveRecommendationSnapshot=serde_json::from_value(r.clone()).map_err(|_|bad())?;
        if saved.direction!=raw.direction || r["ownerId"]!=job.owner_id || r["generationId"].as_i64()!=job.generation_id || r["slotId"].as_i64()!=job.slot_id || r["rawSignalAt"]!=job.raw_close_unix {return Err(bad())}
        let study_id=r["studyId"].as_i64().ok_or_else(bad)?;
        let study_day=chrono::DateTime::<chrono::Utc>::from_timestamp(
            r["provenance"]["observationCutoff"].as_i64().ok_or_else(bad)?,0)
            .map(|at|at.format("%d.%m.%Y").to_string()).ok_or_else(bad)?;
        let expectancy=crate::adaptive::recommendation_expectancy_r(r,raw.close_time_unix);
        let caption=crate::adaptive::triangle_caption(&crate::adaptive::TriangleCaption{
            symbol,exchange,direction:saved.direction,price:&raw.close_price.to_string(),close_unix:raw.close_time_unix,
            expectancy_r:expectancy,tp_pct:Some(saved.tp_pct),sl_pct:Some(saved.sl_pct),
            time_shift_minutes:saved.time_shift_minutes,price_change_pct:saved.price_change_pct,
            external_name:name,timeframe:&raw.figure.timeframe,study:Some((study_id,study_day)),
        }).map_err(|_|bad())?;
        Ok(TelegramV2Presentation{text:caption.text,entities:caption.entities,png:None,unavailable_reason:None,edit_settings:None})
    } else {
        // Legacy row with neither a research recommendation nor fixed
        // analytics: no direction may be invented, so the neutral label stays.
        let text=format!("{symbol} · WATCH · {exchange}\nЦена: {} USDT\n\nАлгоритм: {name}\nТаймфрейм: {}",raw.close_price,raw.figure.timeframe);
        Ok(TelegramV2Presentation{text,entities:vec![],png:None,unavailable_reason:None,edit_settings:None})
    }
}

pub(super) fn confirmed(content:&mut TelegramV2Presentation,r:&Value)->Result<(),ClientFailure>{
    let bad=||ClientFailure::before("invalid_confirmation_terms");
    let start=["Условия сделки:\n","Условия сделки (SHORT):\n","Условия сделки (LONG):\n"]
        .into_iter().find_map(|header|content.text.find(header).map(|i|i+header.len()))
        .or_else(||content.text.find("\n\nРекомендуемое время входа:").map(|i|i+2)).ok_or_else(bad)?;
    let tail=&content.text[start..];
    let end=start+tail.find("\n\nАлгоритм").or_else(||tail.find("\nИсследование №")).unwrap_or(tail.len());
    let replacement=format!("⏳ Рекомендуемое время входа: сразу\n🎯 TP = {}%, SL = {}% (от фактической цены входа)",r["tpPct"].as_f64().ok_or_else(bad)?,r["slPct"].as_f64().ok_or_else(bad)?);
    let lo=v2::utf16_len(&content.text[..start]) as u32;
    let hi=v2::utf16_len(&content.text[..end]) as u32;
    content.entities.retain_mut(|e|{
        if e.offset>=hi {e.offset=e.offset-hi+lo+v2::utf16_len(&replacement) as u32;true} else {e.offset+e.length<=lo}
    });
    content.text.replace_range(start..end,&replacement);
    Ok(())
}
