use super::*;
use setups_mdclient::{CandlesQuery, MarketDataClient, TailBatchQuery, TailReadGuard};
use setups_replay::{OhlcBarDto, OhlcPage, OhlcSourceQuery};

pub struct Observation {
    pub instrument_id: i64,
    pub earliest_open: Option<i64>,
    pub guard: TailReadGuard,
}
#[allow(async_fn_in_trait)]
pub trait VerifiedSource: OhlcSource {
    async fn observe(&self, q: &TailReadGuardQuery, cutoff: i64) -> Result<Observation, Error>;
}
pub struct MarketSource<'a> {
    pub client: &'a MarketDataClient,
    pub instrument_id: i64,
}
impl OhlcSource for MarketSource<'_> {
    async fn read(&self, q: &OhlcSourceQuery) -> Result<OhlcPage, String> {
        if q.limit.is_none_or(|v| v == 0 || v > 1000) {
            return Err("native adaptive page limit".into());
        }
        let page = self
            .client
            .chart_canonical_page(&CandlesQuery {
                instrument_id: self.instrument_id,
                from_unix: q.from_unix,
                to_unix: q.to_unix,
                after_unix: q.after_unix,
                limit: q.limit,
            })
            .await
            .map_err(|e| e.to_string())?;
        if page.candles.len() > q.limit.unwrap() as usize {
            return Err("native adaptive oversized page".into());
        }
        let bars=page.candles.into_iter().map(|row| {
            let bar=row.candle;if row.instrument_id!=self.instrument_id || [&bar.high,&bar.low,&bar.close].iter().any(|v|v.len()>128) {return Err("native adaptive source identity/value".into());}
            let close=bar.open_time_unix.checked_add(60).ok_or("native adaptive timestamp overflow")?;
            serde_json::from_value::<OhlcBarDto>(json!({"openTimeUnix":bar.open_time_unix,"closeTimeUnix":close,"high":bar.high,"low":bar.low,"close":bar.close})).map_err(|_|"native adaptive HLC".into())
        }).collect::<Result<Vec<_>,String>>()?;
        Ok(OhlcPage {
            bars,
            next_cursor_unix: page.next_cursor_unix,
        })
    }
}
impl VerifiedSource for MarketSource<'_> {
    async fn observe(&self, q: &TailReadGuardQuery, cutoff: i64) -> Result<Observation, Error> {
        if q.instrument_id != self.instrument_id || cutoff < 60 || cutoff % 60 != 0 {
            return Err(Error::Invalid("guard_route"));
        }
        let page = self
            .client
            .tail_batch_guarded(
                &TailBatchQuery {
                    instrument_ids: vec![self.instrument_id],
                    from_unix: cutoff - 60,
                    to_unix: cutoff,
                },
                std::slice::from_ref(q),
            )
            .await?;
        let row = page
            .instruments
            .into_iter()
            .next()
            .ok_or(Error::Invalid("guard_missing_instrument"))?;
        if row.instrument_id != self.instrument_id || row.status != "known" {
            return Err(Error::SourceUnknown);
        }
        Ok(Observation {
            instrument_id: row.instrument_id,
            earliest_open: row.earliest_stored_open_time_unix,
            guard: row.read_guard.ok_or(Error::SourceUnknown)?,
        })
    }
}
pub(super) async fn observe<S: VerifiedSource>(
    source: &S,
    q: &TailReadGuardQuery,
    cutoff: i64,
    cancel: Option<&CancelToken>,
) -> Result<Observation, Error> {
    cancelled(cancel)?;
    let seen = tokio::time::timeout(Duration::from_secs(2), source.observe(q, cutoff))
        .await
        .map_err(|_| Error::SourceTimeout)??;
    cancelled(cancel)?;
    if seen.instrument_id != q.instrument_id {
        return Err(Error::SourceChanged);
    }
    Ok(seen)
}
