use super::*;
use setups_mdclient::{AggregateChartPage, AggregateChartQuery};

fn valid_page(
    page: &AggregateChartPage,
    expected: Option<&TailReadToken>,
) -> Result<(), ChartError> {
    page.snapshot.validate()?;
    if expected.is_some_and(|token| token != &page.snapshot) {
        return Err(ChartError::changed());
    }
    if !page.heads.is_empty() || page.candles.len() > PAGE_SIZE as usize {
        return Err(ChartError::source());
    }
    Ok(())
}

fn valid_row(
    row: &setups_mdclient::AggregateChartCandle,
    scope: &Scope,
    timeframe: &str,
    from: i64,
    end: i64,
) -> Result<SourceBar, ChartError> {
    let at = row.open_time_unix;
    if row.instrument_id != scope.instrument_id
        || row.timeframe != timeframe
        || at < from
        || at >= end
        || row.end_time_unix > end
        || bounds(timeframe, at)? != (at, row.end_time_unix)
        || !row.time_closed
        || !row.real_complete
        || row.current
    {
        return Err(ChartError::source());
    }
    let candle = row.candle.as_ref().ok_or_else(ChartError::source)?;
    if [
        &candle.open,
        &candle.high,
        &candle.low,
        &candle.close,
        &candle.volume,
        &candle.quote_turnover,
    ]
    .iter()
    .any(|v| !super::super::super::valid_decimal(v))
    {
        return Err(ChartError::source());
    }
    bar(
        at,
        row.end_time_unix,
        &candle.high,
        &candle.low,
        &candle.close,
    )
}

pub async fn read(
    state: &ChartState,
    scope: &Scope,
    timeframe: &str,
    from: i64,
    end: i64,
    budget: &mut Budget,
) -> Result<(Vec<Option<SourceBar>>, TailReadToken, String), ChartError> {
    let buckets = intervals(timeframe, from, end)?;
    budget.reserve(buckets.len())?;
    let mut rows = vec![None; buckets.len()];
    let mut digest = Sha256::new();
    let mut token = None;
    let mut after = None;
    let mut previous = from - 1;
    loop {
        budget.page()?;
        let page = state
            .market
            .chart_aggregate_page(&AggregateChartQuery {
                instrument_id: scope.instrument_id,
                timeframe,
                from_unix: from,
                to_unix: end,
                limit: PAGE_SIZE,
                after_unix: after,
                snapshot: token.as_ref(),
                cutoff_unix: Some(scope.as_of),
                include_partial: false,
            })
            .await?;
        valid_page(&page, token.as_ref())?;
        for row in &page.candles {
            let at = row.open_time_unix;
            if at <= previous {
                return Err(ChartError::source());
            }
            let projected = valid_row(row, scope, timeframe, from, end)?;
            budget.digest(&mut digest, row)?;
            let index = buckets
                .binary_search_by_key(&at, |b| b.0)
                .map_err(|_| ChartError::source())?;
            rows[index] = Some(projected);
            previous = at;
        }
        let next = cursor(
            page.next_cursor_unix,
            page.candles.last().map(|r| r.open_time_unix),
            after,
            end,
        )?;
        token = Some(page.snapshot);
        let Some(next) = next else {
            break;
        };
        after = Some(next);
        tokio::task::yield_now().await;
    }
    for ((at, close), row) in buckets.iter().zip(&rows) {
        if row.is_none() {
            budget.digest(&mut digest, &("missing_or_incomplete", at, close))?;
        }
    }
    Ok((
        rows,
        token.expect("at least one page"),
        hex(digest.finalize()),
    ))
}

/// Repeat token proof after ALL source reads, establishing a common overlap
/// between each input's first read and its final validation.
pub async fn validate(
    state: &ChartState,
    scope: &Scope,
    prepared: &Prepared,
) -> Result<(), ChartError> {
    for (from, to, token) in &prepared.aggregate_ranges {
        validate_range(state, scope, &prepared.manifest.timeframe, *from, *to, token).await?;
    }
    Ok(())
}

async fn validate_range(
    state: &ChartState,
    scope: &Scope,
    timeframe: &str,
    from: i64,
    to: i64,
    token: &TailReadToken,
) -> Result<(), ChartError> {
    let page = state
        .market
        .chart_aggregate_page(&AggregateChartQuery {
            instrument_id: scope.instrument_id,
            timeframe,
            from_unix: from,
            to_unix: to,
            limit: 1,
            after_unix: None,
            snapshot: Some(token),
            cutoff_unix: Some(scope.as_of),
                include_partial: false,
        })
        .await?;
    valid_page(&page, Some(token))?;
    if page.candles.len() > 1 {
        return Err(ChartError::source());
    }
    for row in &page.candles {
        valid_row(row, scope, timeframe, from, to)?;
    }
    cursor(
        page.next_cursor_unix,
        page.candles.last().map(|row| row.open_time_unix),
        None,
        to,
    )?;
    Ok(())
}
