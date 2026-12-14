use super::*;
use setups_mdclient::CandlesQuery;

const RAW_PAGE_SIZE: u32 = 5000;

pub struct Read {
    rows: Vec<Option<SourceBar>>,
    digest: String,
}
impl Read {
    pub fn with_token(self, token: TailReadToken) -> (Vec<Option<SourceBar>>, TailReadToken, String) {
        (self.rows, token, self.digest)
    }
}

pub async fn read(
    state: &ChartState,
    scope: &Scope,
    from: i64,
    end: i64,
    budget: &mut Budget,
) -> Result<Read, ChartError> {
    let mut rows = vec![None; ((end - from) / 60) as usize];
    let mut digest = Sha256::new();
    let mut after = None;
    let mut previous = from - 60;
    loop {
        budget.page()?;
        let page = state
            .market
            .chart_canonical_page(&CandlesQuery {
                instrument_id: scope.instrument_id,
                from_unix: from,
                to_unix: end,
                after_unix: after,
                limit: Some(RAW_PAGE_SIZE),
            })
            .await?;
        if page.candles.len() > RAW_PAGE_SIZE as usize {
            return Err(ChartError::source());
        }
        for row in &page.candles {
            let c = &row.candle;
            let at = c.open_time_unix;
            if row.instrument_id != scope.instrument_id
                || row.source.is_empty()
                || row.source.len() > 128
                || at <= previous
                || at < from
                || at >= end
                || at % 60 != 0
                || [
                    &c.open,
                    &c.high,
                    &c.low,
                    &c.close,
                    &c.volume,
                    &c.quote_turnover,
                ]
                .iter()
                .any(|v| !super::super::super::valid_decimal(v))
            {
                return Err(ChartError::source());
            }
            budget.digest(&mut digest, row)?;
            let mut minute = bar(at, at + 60, &c.high, &c.low, &c.close)?;
            // Only volume consumers require exact Fixed precision.
            minute.volume = c.volume.parse().ok();
            rows[((at - from) / 60) as usize] = Some(minute);
            previous = at;
        }
        let next = cursor(
            page.next_cursor_unix,
            page.candles.last().map(|r| r.candle.open_time_unix),
            after,
            end,
        )?;
        let Some(next) = next else {
            break;
        };
        after = Some(next);
        tokio::task::yield_now().await;
    }
    // Include every missing bucket and its position in the identity as well as
    // exact source rows. Missing is unknown, never synthetic OHLCV/no-trade.
    for (i, row) in rows.iter().enumerate() {
        if row.is_none() {
            budget.digest(&mut digest, &("missing", from + i as i64 * 60))?;
        }
    }
    Ok(Read {
        rows,
        digest: hex(digest.finalize()),
    })
}
