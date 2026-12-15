use super::{CONTROL_BYTES, JobError, Reader, SnapshotBudget, TailReadToken, invalid};
use setups_optimizer::{ExactOhlcv, exact_minutes};
use std::mem::size_of;
use tokio_util::sync::CancellationToken;

/// A guarded prefix for one resolved instrument. Only real minutes are retained.
pub(crate) struct ExactSnapshot {
    pub instrument_id: i64,
    pub canonical_start: i64,
    pub cutoff: i64,
    pub token: TailReadToken,
    rows: Vec<(i64, ExactOhlcv)>,
}

impl ExactSnapshot {
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.token.epoch.capacity()
            + self.token.revision.capacity()
            + self.rows.capacity() * size_of::<(i64, ExactOhlcv)>()
    }

    pub fn minutes(&self) -> impl Iterator<Item = (i64, Option<ExactOhlcv>)> + '_ {
        let mut rows = self.rows.iter().peekable();
        (self.canonical_start..self.cutoff)
            .step_by(60)
            .map(move |at| (at, rows.next_if(|row| row.0 == at).map(|row| row.1)))
    }
}

/// Caller supplies the instrument's share of the available snapshot budget.
pub(crate) async fn acquire(
    instrument_id: i64,
    cutoff: i64,
    url: &str,
    key: &str,
    max_snapshot_bytes: usize,
    cancel: &CancellationToken,
) -> Result<ExactSnapshot, JobError> {
    if !(1..=i64::from(i32::MAX)).contains(&instrument_id) || cutoff <= 0 || cutoff % 60 != 0 {
        return Err(JobError::new(
            "invalid_request",
            "Invalid exact minute instrument or cutoff",
        ));
    }
    let reader = Reader {
        client: reqwest::Client::new(),
        url: url.trim_end_matches('/'),
        key,
        budget: SnapshotBudget {
            limit: max_snapshot_bytes,
            setting: "max_snapshot_bytes",
        },
        cancel,
    };
    let (origin, capture) = reader
        .guard(instrument_id, cutoff, None, CONTROL_BYTES)
        .await?;
    if origin >= cutoff {
        return Err(JobError::new(
            "canonical_origin_unavailable",
            "No real minute before cutoff",
        ));
    }
    let mut snapshot = ExactSnapshot {
        instrument_id,
        canonical_start: origin,
        cutoff,
        token: capture,
        rows: Vec::new(),
    };
    let mut cursor = None;
    let mut from = origin;
    loop {
        let retained = snapshot.retained_bytes() + CONTROL_BYTES;
        let (page, bytes) = reader
            .page(instrument_id, origin, cutoff, cursor, retained)
            .await?;
        if cursor.is_none() && page.candles.first().map(|c| c.open_time_unix) != Some(origin) {
            return Err(invalid());
        }
        let Some(last) = page.candles.last().map(|c| c.open_time_unix) else {
            break;
        };
        if last < from
            || last >= cutoff
            || last % 60 != 0
            || page.next_cursor_unix.is_some_and(|next| next != last)
        {
            return Err(invalid());
        }
        let count = page.candles.len();
        let available = max_snapshot_bytes.saturating_sub(retained + bytes);
        let rows = &mut snapshot.rows;
        if rows.capacity() - rows.len() < count {
            // Budget both old and new storage during growth, including the decoded page.
            let capacity = (available / size_of::<(i64, ExactOhlcv)>())
                .min((rows.len() + count).max(rows.capacity().saturating_mul(2)));
            if capacity < rows.len() + count {
                return Err(reader.budget.error());
            }
            rows.try_reserve_exact(capacity - rows.len())
                .map_err(|_| reader.budget.error())?;
            if rows.capacity() > available / size_of::<(i64, ExactOhlcv)>() {
                return Err(reader.budget.error());
            }
        }
        // A nonterminal page proves nothing beyond its last actual row.
        let end = last + 60;
        let input =
            exact_minutes(instrument_id, from, end, &page.candles).map_err(|_| invalid())?;
        for (i, minute) in input.enumerate() {
            if i % 512 == 0 {
                tokio::task::yield_now().await;
                reader.check()?;
            }
            let (at, row) = minute.map_err(|_| invalid())?;
            if let Some(row) = row {
                rows.push((at, row));
            }
        }
        from = end;
        cursor = page.next_cursor_unix;
        if cursor.is_none() {
            break;
        }
    }
    let retained = snapshot.retained_bytes() + CONTROL_BYTES;
    let (confirmed, token) = reader
        .guard(instrument_id, cutoff, Some(snapshot.token), retained)
        .await?;
    if confirmed != origin {
        return Err(JobError::new(
            "source_changed_or_unproven",
            "Canonical origin changed during acquisition",
        ));
    }
    snapshot.token = token;
    reader.check()?;
    Ok(snapshot)
}
