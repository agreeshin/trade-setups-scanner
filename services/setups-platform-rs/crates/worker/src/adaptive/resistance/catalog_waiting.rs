//! Actual query-time catalog facts, NOT readiness/absence/Verified permission.
use super::*;
use setups_db::continuous::live::resistance::scoped_absence::{ScopedAbsenceObservation, Side};
use setups_mdclient::MarketDataClient;
use std::collections::{BTreeMap, BTreeSet};

// Reuse the exact frozen e82 begin/recheck consumer, not a second DB observer.
#[path = "../runtime/native/promotion/proof/absence_bridge.rs"]
mod absence_bridge;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unavailable {
    DbUnavailable,
    NotAbsent,
    Changed,
    OldNonmember,
    IncumbentClassificationUnproven,
    ListedNeedsSource,
    AmbiguousCatalog,
}
pub enum Read {
    Unavailable(Unavailable),
    NotListed(NotListedObservation),
}
/// Private factual evidence only, no Clone/Serde/Verified or public ctor.
/// Requested cut is context, NOT historical catalog-as-of-cut or bar coverage.
pub struct NotListedObservation {
    absence: ScopedAbsenceObservation,
    cut: i64,
    catalog_sha256: String,
    catalog_rows: usize,
}
impl NotListedObservation {
    pub fn absence(&self) -> &ScopedAbsenceObservation {
        &self.absence
    }
    pub fn key(&self) -> &str {
        self.absence.key()
    }
    pub fn requested_cut(&self) -> i64 {
        self.cut
    }
    pub fn reason(&self) -> &'static str {
        "not_listed"
    }
    pub fn catalog_sha256(&self) -> &str {
        &self.catalog_sha256
    }
    pub fn catalog_rows(&self) -> usize {
        self.catalog_rows
    }
}
fn factual(outcome: absence_bridge::Outcome) -> Result<ScopedAbsenceObservation, Unavailable> {
    match outcome {
        absence_bridge::Outcome::Unavailable => Err(Unavailable::DbUnavailable),
        absence_bridge::Outcome::NotAbsent => Err(Unavailable::NotAbsent),
        absence_bridge::Outcome::Changed => Err(Unavailable::Changed),
        absence_bridge::Outcome::OldNonmemberAbsence(_) => Err(Unavailable::OldNonmember),
        absence_bridge::Outcome::DeclaredAbsentNeedsCatalogSource(value) => {
            // Frozen fact intentionally does not expose an old target-entry
            // readiness classification. Never downgrade a formerly Ready key.
            if value.side() != Side::Candidate || !value.new_member() {
                Err(Unavailable::IncumbentClassificationUnproven)
            } else {
                Ok(value)
            }
        }
    }
}

enum CatalogProbe {
    NotListed { sha256: String, count: usize },
    Listed,
    Ambiguous,
}
/// Existing production bounded catalog reader; never instruments()'s older
/// unbounded decode, source capture, tail/readiness inference or transport catch.
async fn probe(
    client: &MarketDataClient,
    key: &str,
    cancel: Option<&CancelToken>,
) -> Result<CatalogProbe, Error> {
    cancelled(cancel)?;
    if key.len() > 400 {
        return Err(Error::Invalid("catalog_waiting_key"));
    }
    let parts: Vec<_> = key.split('/').collect();
    if parts.len() != 3
        || parts
            .iter()
            .any(|part| part.is_empty() || part.chars().any(char::is_control))
    {
        return Err(Error::Invalid("catalog_waiting_key"));
    }
    let rows = tokio::time::timeout(Duration::from_secs(2), client.complete_instruments())
        .await
        .map_err(|_| Error::SourceTimeout)??
        .into_instruments();
    cancelled(cancel)?;
    classify(rows, key)
}
fn classify(
    mut rows: Vec<setups_mdclient::CatalogInstrument>,
    key: &str,
) -> Result<CatalogProbe, Error> {
    // Wire cap is1MiB; add finite parsed-row/index budgets. Validate all rows,
    // not only wanted key, so malformed/duplicate response is never absence.
    if rows.len() > 16384 {
        return Err(Error::ResourceLimit);
    }
    let mut ids = BTreeSet::new();
    let mut routes = BTreeMap::new();
    let mut listed = false;
    let mut ambiguous = false;
    for row in &rows {
        if row.id <= 0
            || [&row.exchange, &row.category, &row.symbol, &row.status]
                .iter()
                .any(|value| {
                    value.is_empty() || value.len() > 400 || value.chars().any(char::is_control)
                })
            || [&row.exchange, &row.category, &row.symbol]
                .iter()
                .any(|value| value.contains('/'))
        {
            return Err(Error::Invalid("catalog_waiting_response_identity"));
        }
        let route = format!("{}/{}/{}", row.exchange, row.category, row.symbol);
        if !ids.insert(row.id) || routes.insert(route.clone(), row.id).is_some() {
            return Err(Error::Invalid("catalog_waiting_response_duplicate"));
        }
        if route == key {
            listed = true;
        } else if route.eq_ignore_ascii_case(key) {
            ambiguous = true;
        }
    }
    if ambiguous {
        return Ok(CatalogProbe::Ambiguous);
    }
    if listed {
        return Ok(CatalogProbe::Listed);
    }
    rows.sort_by_key(|row| row.id);
    let sha256 = format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&rows)
                .map_err(|_| Error::Invalid("catalog_waiting_response_json"))?
        )
    );
    Ok(CatalogProbe::NotListed {
        sha256,
        count: rows.len(),
    })
}

async fn finish<F: Fn() -> bool>(
    pool: &PgPool,
    client: &MarketDataClient,
    fence: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    epoch: i64,
    first: ScopedAbsenceObservation,
    cut: i64,
    cancel: Option<&CancelToken>,
    current: &F,
) -> Result<Read, Error> {
    let catalog = probe(client, first.key(), cancel).await?;
    // Transport/parse failures propagate; they never become not_listed. Every
    // successful probe, including listed/ambiguous, is bracketed by DB facts.
    let next = absence_bridge::recheck(pool, fence, old, epoch, &first, cancel, current).await?;
    let absence = match factual(next) {
        Ok(value) => value,
        Err(why) => return Ok(Read::Unavailable(why)),
    };
    Ok(match catalog {
        CatalogProbe::Listed => Read::Unavailable(Unavailable::ListedNeedsSource),
        CatalogProbe::Ambiguous => Read::Unavailable(Unavailable::AmbiguousCatalog),
        CatalogProbe::NotListed { sha256, count } => Read::NotListed(NotListedObservation {
            absence,
            cut,
            catalog_sha256: sha256,
            catalog_rows: count,
        }),
    })
}
pub async fn assess(
    pool: &PgPool,
    client: &MarketDataClient,
    fence: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    epoch: i64,
    key: &str,
    side: Side,
    cut: i64,
    cancel: Option<&CancelToken>,
    current: impl Fn() -> bool,
) -> Result<Read, Error> {
    if cut < 0 || cut % 60 != 0 {
        return Err(Error::Invalid("catalog_waiting_cut"));
    }
    let first = absence_bridge::begin(pool, fence, old, epoch, key, side, cancel, &current).await?;
    let first = match factual(first) {
        Ok(value) => value,
        Err(why) => return Ok(Read::Unavailable(why)),
    };
    finish(
        pool, client, fence, old, epoch, first, cut, cancel, &current,
    )
    .await
}
/// A NEW real full catalog request plus exact OLD DB binding recheck before
/// and after. No recaptured cohort/initializer and no immutable lease claim.
/// Global catalog digest may change on unrelated listings while this exact
/// key remains absent; the fresh observation reports the actual new digest.
pub async fn revalidate(
    pool: &PgPool,
    client: &MarketDataClient,
    fence: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    epoch: i64,
    expected: &NotListedObservation,
    cancel: Option<&CancelToken>,
    current: impl Fn() -> bool,
) -> Result<Read, Error> {
    let first =
        absence_bridge::recheck(pool, fence, old, epoch, &expected.absence, cancel, &current)
            .await?;
    let first = match factual(first) {
        Ok(value) => value,
        Err(why) => return Ok(Read::Unavailable(why)),
    };
    finish(
        pool,
        client,
        fence,
        old,
        epoch,
        first,
        expected.cut,
        cancel,
        &current,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(id: i64, symbol: &str, status: &str) -> setups_mdclient::CatalogInstrument {
        setups_mdclient::CatalogInstrument {
            id,
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: symbol.into(),
            status: status.into(),
        }
    }
    // Classification only: these arrays cannot mint private DB+HTTP evidence.
    #[test]
    fn inactive_listing_is_not_catalog_absence() {
        assert!(matches!(
            classify(vec![row(1, "TEST", "inactive")], "bybit/linear/TEST").unwrap(),
            CatalogProbe::Listed
        ));
        assert!(matches!(
            classify(vec![row(1, "OTHER", "active")], "bybit/linear/TEST").unwrap(),
            CatalogProbe::NotListed { count: 1, .. }
        ));
    }
    #[test]
    fn duplicate_or_case_ambiguous_routes_never_mint_absence() {
        assert!(
            classify(
                vec![row(1, "TEST", "active"), row(1, "OTHER", "active")],
                "bybit/linear/MISSING"
            )
            .is_err()
        );
        assert!(
            classify(
                vec![row(1, "TEST", "active"), row(2, "TEST", "active")],
                "bybit/linear/MISSING"
            )
            .is_err()
        );
        assert!(matches!(
            classify(vec![row(1, "test", "active")], "bybit/linear/TEST").unwrap(),
            CatalogProbe::Ambiguous
        ));
    }
}
