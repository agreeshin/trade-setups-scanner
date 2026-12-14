use super::*;
use setups_mdclient::CandlesQuery;

const RAW_PAGE_SIZE: u32 = 5000;

#[derive(Clone)]
pub(super) struct Tail {
    pub chunk: Chunk,
    digest: Sha256,
    bytes: usize,
}

pub(super) async fn read(
    state: &ChartState,
    scope: &Scope,
    from: i64,
    end: i64,
    budget: &mut Budget,
    prefix: Option<Tail>,
) -> Result<Tail, ChartError> {
    let count = ((end - from) / 60) as usize;
    let prefix = match prefix {
        Some(old) if old.chunk.0.len() == count => return Ok(old),
        other => other,
    };
    let mut rows = Vec::with_capacity(count);
    let mut digest = Sha256::new();
    if let Some(old) = prefix {
        rows.extend_from_slice(&old.chunk.0);
        digest = old.digest;
        budget.bytes = old.bytes;
    }
    let read_from = from + rows.len() as i64 * 60;
    rows.resize(count, None);
    let mut after = None;
    let mut previous = read_from - 60;
    loop {
        budget.page()?;
        let page = state
            .market
            .chart_canonical_page(&CandlesQuery {
                instrument_id: scope.instrument_id,
                from_unix: read_from,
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
                || at < read_from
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
            minute.open_price = c.open.parse().ok();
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
    // Resume only the real rows: every missing marker follows ALL real rows.
    let seed = digest.clone();
    let bytes = budget.bytes;
    // Include every missing bucket and its position in the identity as well as
    // exact source rows. Missing is unknown, never synthetic OHLCV/no-trade.
    for (i, row) in rows.iter().enumerate() {
        if row.is_none() {
            budget.digest(&mut digest, &("missing", from + i as i64 * 60))?;
        }
    }
    Ok(Tail {
        chunk: Arc::new((rows, hex(digest.finalize()))),
        digest: seed,
        bytes,
    })
}
