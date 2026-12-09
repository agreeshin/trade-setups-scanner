//! Actual saved-body/private-MD proof adapter for frozen 0040. No work/Ready
//! permission, source capture, marker writer or implicit lease is created here.
use super::*;
use setups_db::continuous::live::resistance::stopped_sealer::{
    PreparedStoppedInventory, SourceGuardedStoppedInventory, SourceObservation, SourceRequirement,
};
use setups_mdclient::MarketDataClient;
use std::collections::BTreeMap;

const MAX_MEMBERS: usize = 8192;
const MAX_METADATA: usize = 8 * 1024 * 1024;
/// Caller must select the actual guarantee. No default or silent downgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceProtection {
    /// Exactly existing Prepared::revalidate semantics: a real private checksum
    /// and validated MD prefix token, observed at verification time.
    ExistingPrivateSourceProof,
    /// Not supported by current MD protocol: TailReadGuard owns no lease/pin.
    ImmutablePrefixRetention,
}
// Intentionally held, not consumed by SQL. No field is a remote lease handle.
struct MemberProof {
    _head: state::Head,
    _query: TailReadGuardQuery,
    _key: String,
    _guard: setups_mdclient::TailReadGuard,
    _proof: SourceProof,
}
/// Private constructor, no Clone/Serde. Keeps genuine existing SourceProofs and
/// their exact queries alive through the sealer's SQL COMMIT. It is NOT an MD
/// lease: later corrections remain possible and every later work path needs a
/// fresh source check. ImmutablePrefixRetention requests fail before I/O.
pub struct StoppedSourceProofs {
    members: Vec<MemberProof>,
}
impl StoppedSourceProofs {
    pub fn len(&self) -> usize {
        self.members.len()
    }
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }
    pub fn protection(&self) -> SourceProtection {
        SourceProtection::ExistingPrivateSourceProof
    }
}
fn supported(protection: SourceProtection) -> Result<(), Error> {
    if protection == SourceProtection::ImmutablePrefixRetention {
        return Err(Error::Invalid("md_retained_prefix_guard_unavailable"));
    }
    Ok(())
}
struct Count {
    bytes: usize,
    limit: usize,
    exceeded: bool,
}
impl std::io::Write for Count {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let next = self.bytes.checked_add(bytes.len());
        if next.is_none_or(|value| value > self.limit) {
            self.exceeded = true;
            return Err(std::io::Error::other("stopped source metadata limit"));
        }
        self.bytes = next.unwrap();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn size<T: Serialize>(value: &T, limit: usize) -> Result<usize, Error> {
    let mut counter = Count {
        bytes: 0,
        limit,
        exceeded: false,
    };
    if serde_json::to_writer(&mut counter, value).is_err() {
        return Err(if counter.exceeded {
            Error::ResourceLimit
        } else {
            Error::Invalid("stopped_source_metadata_json")
        });
    }
    Ok(counter.bytes)
}
fn within(
    started: std::time::Instant,
    budget: Duration,
    cancel: Option<&CancelToken>,
) -> Result<(), Error> {
    cancelled(cancel)?;
    if started.elapsed() > budget {
        return Err(Error::SourceTimeout);
    }
    Ok(())
}
fn check_snapshot(snapshot: &str, previous: &TailReadToken) -> Result<(), Error> {
    previous.validate()?;
    let (epoch, revision) = snapshot
        .rsplit_once('/')
        .ok_or(Error::Invalid("stopped_source_birth_snapshot"))?;
    let birth = TailReadToken {
        epoch: epoch.into(),
        revision: revision.into(),
    };
    birth.validate()?;
    if birth.epoch != previous.epoch
        || birth
            .revision
            .parse::<i64>()
            .map_err(|_| Error::Invalid("stopped_source_birth_revision"))?
            > previous
                .revision
                .parse::<i64>()
                .map_err(|_| Error::Invalid("stopped_source_previous_revision"))?
    {
        return Err(Error::SourceChanged);
    }
    Ok(())
}
fn query(requirement: &SourceRequirement, cutoff: i64) -> Result<TailReadGuardQuery, Error> {
    requirement.progress.validate()?;
    let identity = &requirement.identity;
    let source = &identity.detector.source;
    let state::Scope::Adaptive {
        profile_id,
        generation_id,
    } = identity.scope
    else {
        return Err(Error::Invalid("stopped_source_scope"));
    };
    if profile_id <= 0
        || generation_id <= 0
        || identity.owner_id.is_empty()
        || identity.owner_id.len() > 120
        || requirement.state_id != requirement.progress.head.id
        || identity.algorithm_version != VERSION
        || !(1..=i64::from(i32::MAX)).contains(&requirement.progress.instrument_id)
        || source.source != "canonical-1m"
        || source.timeframe != setups_indicators::Timeframe::MINUTE
        || source.canonical_start < 0
        || source.canonical_start % 60 != 0
        || requirement.progress.head.next_open_unix < source.canonical_start
        || cutoff < requirement.progress.head.next_open_unix
        || identity.bootstrap
            != (ResistanceBootstrap::CausalWarmup {
                emission_floor: source.canonical_start,
            })
        || identity.codec_limits
            != serde_json::to_value(setups_indicators::ResistanceLimits::default())
                .map_err(|_| Error::Invalid("stopped_source_codec_json"))?
    {
        return Err(Error::Invalid(
            "stopped_source_identity_or_codec_capability",
        ));
    }
    let parts: Vec<_> = identity.instrument_key.split('/').collect();
    if parts.len() != 3 || source.venue != parts[0] || source.instrument != parts[2] {
        return Err(Error::Invalid("stopped_source_key"));
    }
    let previous = md_token(&requirement.progress.read_token);
    check_snapshot(&source.snapshot, &previous)?;
    Ok(TailReadGuardQuery {
        instrument_id: requirement.progress.instrument_id,
        from_unix: source.canonical_start,
        to_unix: requirement.progress.head.next_open_unix,
        previous: Some(previous),
    })
}
async fn catalog(
    client: &MarketDataClient,
    ids: &BTreeSet<i64>,
    cancel: Option<&CancelToken>,
) -> Result<BTreeMap<i64, String>, Error> {
    cancelled(cancel)?;
    // Existing saved-only catalog reader caps response bytes at 1 MiB. Never
    // use unbounded instruments() and never start collection/backfill here.
    let rows = tokio::time::timeout(Duration::from_secs(2), client.chart_instruments())
        .await
        .map_err(|_| Error::SourceTimeout)??;
    cancelled(cancel)?;
    let mut selected = BTreeMap::new();
    for row in rows {
        if !ids.contains(&row.id) {
            continue;
        }
        if [&row.exchange, &row.category, &row.symbol]
            .iter()
            .any(|value| {
                value.is_empty() || value.len() > 400 || value.chars().any(char::is_control)
            })
        {
            return Err(Error::Invalid("stopped_source_catalog_key"));
        }
        if selected
            .insert(
                row.id,
                format!("{}/{}/{}", row.exchange, row.category, row.symbol),
            )
            .is_some()
        {
            return Err(Error::Invalid("stopped_source_catalog_duplicate"));
        }
    }
    if selected.len() != ids.len() {
        return Err(Error::SourceUnknown);
    }
    Ok(selected)
}
/// Concrete authenticated MarketDataClient only, not a caller-supplied source
/// implementation that could echo input tokens. Requirements must come from
/// the actual private DB-minted preparation. Returned DTO tokens are copied
/// exclusively from validated real MD responses, never from captured input.
pub async fn verify_for_stopped_seal(
    pool: &PgPool,
    client: &MarketDataClient,
    requirements: Vec<SourceRequirement>,
    cutoff: i64,
    protection: SourceProtection,
    budget: Duration,
    cancel: Option<&CancelToken>,
) -> Result<(Vec<SourceObservation>, StoppedSourceProofs), Error> {
    cancelled(cancel)?;
    supported(protection)?;
    if cutoff < 60
        || cutoff % 60 != 0
        || budget.is_zero()
        || budget > Duration::from_secs(6 * 60 * 60)
        || requirements.len() > MAX_MEMBERS
    {
        return Err(Error::Invalid("stopped_source_limits_or_cutoff"));
    }
    size(&requirements, MAX_METADATA)?;
    let started = std::time::Instant::now();
    let mut state_ids = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for requirement in &requirements {
        query(requirement, cutoff)?;
        if !state_ids.insert(requirement.state_id) {
            return Err(Error::Invalid("stopped_source_duplicate_state"));
        }
        ids.insert(requirement.progress.instrument_id);
    }
    // An empty DB source inventory is not an assertion of source absence and
    // never grants birth/Ready. It has no prefix requiring an MD query.
    if requirements.is_empty() {
        return Ok((
            Vec::new(),
            StoppedSourceProofs {
                members: Vec::new(),
            },
        ));
    }
    let before = catalog(client, &ids, cancel).await?;
    let mut members = Vec::with_capacity(requirements.len());
    let mut observations = Vec::with_capacity(requirements.len());
    let mut retained = 0usize;
    for requirement in requirements {
        within(started, budget, cancel)?;
        let query = query(&requirement, cutoff)?;
        if before.get(&query.instrument_id) != Some(&requirement.identity.instrument_key) {
            return Err(Error::SourceChanged);
        }
        // Full current body/hash plus authoritative native codec, sequentially.
        // No cache of full-universe bodies or decoded cores is retained.
        let saved = state::load_head(pool, &requirement.progress.head).await?;
        if saved.head != requirement.progress.head || saved.identity != requirement.identity {
            return Err(Error::Invalid("stopped_source_saved_binding"));
        }
        let detector = ResistanceShortDetector::from_checkpoint(
            &saved.payload,
            &saved.identity.detector,
            saved.identity.params.clone(),
            saved.identity.bootstrap,
            Default::default(),
        )?;
        if detector.next_open_at() != saved.head.next_open_unix {
            return Err(Error::Invalid("stopped_source_codec_cursor"));
        }
        drop(detector);
        drop(saved);
        within(started, budget, cancel)?;
        let market = source::MarketSource {
            client,
            instrument_id: query.instrument_id,
        };
        let seen = source::observe(&market, &query, cutoff, cancel).await?;
        if seen.earliest_open != Some(query.from_unix) {
            return Err(Error::SourceChanged);
        }
        if seen.guard.status == TailReadGuardStatus::Unknown {
            return Err(Error::SourceUnknown);
        }
        let token = query
            .validated_token(Some(&seen.guard))
            .ok_or(Error::SourceChanged)?;
        within(started, budget, cancel)?;
        retained = retained
            .checked_add(size(
                &(
                    &requirement.progress.head,
                    &query,
                    &requirement.identity.instrument_key,
                    &token,
                    &seen.guard,
                ),
                MAX_METADATA - retained,
            )?)
            .ok_or(Error::ResourceLimit)?;
        observations.push(SourceObservation {
            state_id: requirement.state_id,
            read_token: stored_token(token.clone()),
        });
        let proof = SourceProof {
            checksum: requirement.progress.head.checksum.clone(),
            read_token: token,
        };
        members.push(MemberProof {
            _head: requirement.progress.head,
            _query: query,
            _key: requirement.identity.instrument_key,
            _guard: seen.guard,
            _proof: proof,
        });
    }
    // Detect catalog changes during the batch, without claiming a cross-system
    // immutable snapshot. The protocol exposes no retained resource/lease.
    if catalog(client, &ids, cancel).await? != before {
        return Err(Error::SourceChanged);
    }
    within(started, budget, cancel)?;
    Ok((observations, StoppedSourceProofs { members }))
}

/// Direct frozen-0040 callback adapter. Preserve the ORIGINAL typed worker/MD
/// failure outside the DB callback's narrower error type; log it only at the
/// existing owning worker error boundary, never serialize tokens or payloads.
pub async fn verify_inventory(
    prepared: PreparedStoppedInventory,
    pool: &PgPool,
    client: &MarketDataClient,
    cutoff: i64,
    protection: SourceProtection,
    budget: Duration,
    cancel: Option<&CancelToken>,
) -> Result<SourceGuardedStoppedInventory<StoppedSourceProofs>, Error> {
    let mut failure = None;
    let failure_slot = &mut failure;
    let result = prepared
        .revalidate_with(move |requirements| async move {
            match verify_for_stopped_seal(
                pool,
                client,
                requirements,
                cutoff,
                protection,
                budget,
                cancel,
            )
            .await
            {
                Ok(proof) => Ok(proof),
                Err(error) => {
                    *failure_slot = Some(error);
                    Err(setups_db::DbError::Json(
                        "stopped_source_verification_failed".into(),
                    ))
                }
            }
        })
        .await;
    match result {
        Ok(guarded) => Ok(guarded),
        Err(error) => Err(failure.unwrap_or_else(|| Error::Database(error))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshot_keeps_original_epoch_and_does_not_guess_revision() {
        let token = TailReadToken {
            epoch: "original".into(),
            revision: "12".into(),
        };
        assert!(check_snapshot("original/2", &token).is_ok());
        assert!(check_snapshot("other/2", &token).is_err());
        assert!(check_snapshot("original/13", &token).is_err());
        assert!(check_snapshot("original", &token).is_err());
    }
    #[test]
    fn metadata_counter_stops_without_an_output_allocation() {
        assert!(size(&vec!["abcdef"; 4], 8).is_err());
        assert!(size(&vec!["a"], 8).is_ok());
    }
    #[test]
    fn immutable_retention_does_not_silently_downgrade_to_a_token() {
        assert!(supported(SourceProtection::ExistingPrivateSourceProof).is_ok());
        assert!(matches!(
            supported(SourceProtection::ImmutablePrefixRetention),
            Err(Error::Invalid("md_retained_prefix_guard_unavailable"))
        ));
    }
}
