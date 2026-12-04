//! One guarded native page per turn. Durable admission/progress are authoritative;
//! no live checkpoint cache survives a job, error, cancel or uncertain commit.
use super::*;
use futures::FutureExt;
use setups_db::resistance_live::fixed::controller as store;
use setups_mdclient::CatalogInstrument;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::Notify;

struct Settings {
    params: ResistanceShortParams,
    name: String,
}
impl Settings {
    async fn read(pool: &PgPool) -> Result<Option<Self>, Error> {
        let Some(value) = setups_db::settings_get(pool, "algorithm:resistance_short").await? else {
            return Ok(None);
        };
        // Explicit typed intent only. Missing settings must not turn on this
        // consumer merely because the legacy fence projection defaults true.
        if value["enabled"] != true {
            return Ok(None);
        }
        let params: ResistanceShortParams =
            serde_json::from_value(value.get("params").cloned().unwrap_or(json!({})))
                .map_err(|_| Error::Invalid("native_settings"))?;
        params
            .validate()
            .map_err(|_| Error::Invalid("native_settings"))?;
        let name = value
            .get("externalName")
            .and_then(|v| v.as_str())
            .unwrap_or("resistance_short");
        if name.trim().is_empty()
            || name.len() > 480
            || name.chars().count() > 120
            || name.chars().any(char::is_control)
        {
            return Err(Error::Invalid("native_external_name"));
        }
        Ok(Some(Self {
            params,
            name: name.into(),
        }))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    Disabled,
    Stale,
    Admitted {
        fence: fixed::Fence,
    },
    Idle {
        head: Option<state::Head>,
    },
    Advanced {
        head: state::Head,
        emitted: usize,
        caught_up: bool,
        reconciled: bool,
    },
}
fn key(item: &CatalogInstrument) -> Result<String, Error> {
    if !(1..=i64::from(i32::MAX)).contains(&item.id)
        || [&item.exchange, &item.category, &item.symbol]
            .iter()
            .any(|value| {
                value.is_empty()
                    || value.len() > 128
                    || value.contains('/')
                    || value.chars().any(char::is_control)
            })
    {
        return Err(Error::Invalid("native_instrument"));
    }
    Ok(format!(
        "{}/{}/{}",
        item.exchange, item.category, item.symbol
    ))
}
fn instrument(item: &CatalogInstrument) -> carrier::Instrument {
    carrier::Instrument {
        exchange: item.exchange.clone(),
        category: item.category.clone(),
        symbol: item.symbol.clone(),
    }
}
async fn admit<S: VerifiedSource, F: FnOnce(Result<(), sqlx::Error>) -> Result<(), sqlx::Error>>(
    pool: &PgPool,
    source: &S,
    item: &CatalogInstrument,
    cutoff: i64,
    control: fixed::Control,
    previous: Option<fixed::Snapshot>,
    record: Option<store::Record>,
    cancel: Option<&CancelToken>,
    ack: F,
) -> Result<Step, Error> {
    cancelled(cancel)?;
    let name = key(item)?;
    let captured = capture_source(source, item.id, &instrument(item), cutoff, cancel).await?;
    // Unknown/invalid journal state is never repaired by inventing a current
    // token for the old consumer. A real changed source gets a new source CAS.
    if previous
        .as_ref()
        .is_some_and(|snapshot| snapshot.source == captured)
        && record.as_ref().is_some_and(|record| {
            previous
                .as_ref()
                .is_some_and(|snapshot| record.admission.fence == snapshot.fence)
        })
    {
        return Err(Error::SourceChanged);
    }
    let mut tx = pool.begin().await?;
    let Some(fence) = fixed::bind_source_in(
        &mut tx,
        &control,
        &name,
        previous.as_ref().map(|snapshot| &snapshot.fence.source),
        &captured,
    )
    .await?
    else {
        tx.rollback().await?;
        return Ok(Step::Stale);
    };
    let snapshot = fixed::Snapshot {
        control,
        source: captured,
        fence: fence.clone(),
    };
    let floor = store::publication_floor_in(&mut tx, &snapshot, cutoff).await?;
    let admission = store::Admission {
        version: 1,
        fence: fence.clone(),
        bootstrap: ResistanceBootstrap::CausalWarmup {
            emission_floor: floor,
        },
        reconstruction_cutoff: cutoff,
    };
    if !store::admit_in(
        &mut tx,
        &snapshot,
        item.id,
        record.as_ref().map(|record| &record.stamp),
        &admission,
    )
    .await?
    {
        tx.rollback().await?;
        return Ok(Step::Stale);
    }
    cancelled(cancel)?;
    if let Err(error) = ack(tx.commit().await) {
        let Some(saved) = store::load(pool, &name).await? else {
            return Err(error.into());
        };
        let revision = record
            .as_ref()
            .map_or(Some(1), |record| record.stamp.revision.checked_add(1));
        if saved.admission != admission
            || saved.instrument_id != item.id
            || Some(saved.stamp.revision) != revision
            || saved.stamp.head.is_some()
        {
            return Err(error.into());
        }
    }
    Ok(Step::Admitted { fence })
}

/// Direct typed resistance-settings entry. It does not consult or enable the
/// generic algorithm registry, and never constructs legacy AlgorithmParams.
pub async fn step<S: VerifiedSource>(
    pool: &PgPool,
    source: &S,
    item: &CatalogInstrument,
    cutoff: i64,
    cancel: Option<&CancelToken>,
) -> Result<Step, Error> {
    step_with_ack(pool, source, item, cutoff, cancel, std::convert::identity).await
}
async fn step_with_ack<
    S: VerifiedSource,
    F: FnOnce(Result<(), sqlx::Error>) -> Result<(), sqlx::Error>,
>(
    pool: &PgPool,
    source: &S,
    item: &CatalogInstrument,
    cutoff: i64,
    cancel: Option<&CancelToken>,
    ack: F,
) -> Result<Step, Error> {
    cancelled(cancel)?;
    if cutoff < 60 || cutoff % 60 != 0 {
        return Err(Error::Invalid("closed_cutoff"));
    }
    let Some(settings) = Settings::read(pool).await? else {
        return Ok(Step::Disabled);
    };
    let name = key(item)?;
    let record = store::load(pool, &name).await?;
    let mut tx = pool.begin().await?;
    let control = fixed::lock_control_in(&mut tx).await?;
    if !fixed::selected_in(&mut tx, &control, &name).await? {
        tx.commit().await?;
        return Ok(Step::Disabled);
    }
    let snapshot = fixed::read_fence_in(&mut tx, &name).await?;
    tx.commit().await?;
    if control.params != settings.params {
        return Ok(Step::Stale);
    }
    let matching = record
        .as_ref()
        .zip(snapshot.as_ref())
        .is_some_and(|(record, snapshot)| record.admission.fence == snapshot.fence);
    if !matching {
        return admit(
            pool, source, item, cutoff, control, snapshot, record, cancel, ack,
        )
        .await;
    }
    let record = record.unwrap();
    let snapshot = snapshot.unwrap();
    if record.instrument_id != item.id {
        return Err(Error::Invalid("native_catalog_identity_changed"));
    }
    let admission = super::Admission::from_snapshot_at(
        snapshot.clone(),
        item.id,
        instrument(item),
        record.admission.bootstrap.emission_floor(),
        record.admission.reconstruction_cutoff,
    )?;
    let run = if let Some(value) = &record.progress {
        let Some(saved) = store::load_state(pool, &record).await? else {
            return Ok(Step::Stale);
        };
        let progress: Progress = serde_json::from_value(value.clone())
            .map_err(|_| Error::Invalid("durable_progress"))?;
        Run::restore(admission, saved, progress)?
    } else {
        Run::new(admission)?
    };
    let prepared = match run.prepare(source, cutoff, &settings.name, cancel).await {
        Ok(Preparation::Idle(_)) => {
            return Ok(Step::Idle {
                head: record.stamp.head,
            });
        }
        Ok(Preparation::Page(prepared)) => prepared,
        Err(Error::SourceChanged) => {
            return admit(
                pool,
                source,
                item,
                cutoff,
                control,
                Some(snapshot),
                Some(record),
                cancel,
                ack,
            )
            .await;
        }
        Err(error) => return Err(error),
    };
    let proof = match prepared.revalidate(source, cancel).await {
        Ok(proof) => proof,
        Err(Error::SourceChanged) => {
            return admit(
                pool,
                source,
                item,
                cutoff,
                control,
                Some(snapshot),
                Some(record),
                cancel,
                ack,
            )
            .await;
        }
        Err(error) => return Err(error),
    };
    if Settings::read(pool)
        .await?
        .is_none_or(|current| current.params != settings.params)
    {
        return Ok(Step::Stale);
    }
    let mut tx = pool.begin().await?;
    let Some(progress) = prepared
        .persist_in(&mut tx, &proof, Default::default(), cancel)
        .await?
    else {
        tx.rollback().await?;
        return Ok(Step::Stale);
    };
    let value = serde_json::to_value(&progress).map_err(|_| Error::Invalid("progress"))?;
    if !store::save_in(
        &mut tx,
        &name,
        &record.stamp,
        &record.admission,
        prepared.identity(),
        &value,
    )
    .await?
    {
        tx.rollback().await?;
        return Ok(Step::Stale);
    }
    cancelled(cancel)?;
    let mut reconciled = false;
    if let Err(error) = ack(tx.commit().await) {
        match prepared.reconcile(pool).await? {
            state::Reconciliation::Successor(head) if head == progress.head => {
                let Some(saved) = store::load(pool, &name).await? else {
                    return Err(error.into());
                };
                if saved.stamp.revision
                    != record
                        .stamp
                        .revision
                        .checked_add(1)
                        .ok_or(Error::Invalid("revision_overflow"))?
                    || saved.stamp.head.as_ref() != Some(&head)
                    || saved.progress.as_ref() != Some(&value)
                {
                    return Err(error.into());
                }
                reconciled = true;
            }
            state::Reconciliation::Changed | state::Reconciliation::Retired => {
                return Ok(Step::Stale);
            }
            _ => return Err(error.into()),
        }
    }
    Ok(Step::Advanced {
        caught_up: progress.head.next_open_unix >= cutoff,
        head: progress.head,
        emitted: prepared.setups().len(),
        reconciled,
    })
}

const WORKERS: usize = 2;
const POLL: Duration = Duration::from_secs(2);
struct Scheduled {
    item: CatalogInstrument,
    busy: bool,
    next: Instant,
    error: Option<&'static str>,
}
#[derive(Default)]
struct Schedule {
    entries: BTreeMap<i64, Scheduled>,
    queue: VecDeque<i64>,
}
impl Schedule {
    fn sync(&mut self, items: Vec<CatalogInstrument>) -> Result<(), Error> {
        if items.len() > fixed::MAX_SOURCES as usize {
            return Err(Error::ResourceLimit);
        }
        let ids: HashSet<_> = items.iter().map(|item| item.id).collect();
        if ids.len() != items.len() {
            return Err(Error::Invalid("duplicate_native_instrument"));
        }
        for item in &items {
            key(item)?;
        }
        self.entries.retain(|id, _| ids.contains(id));
        self.queue.retain(|id| ids.contains(id));
        for item in items {
            if let Some(entry) = self.entries.get_mut(&item.id) {
                entry.item = item;
            } else {
                self.queue.push_back(item.id);
                self.entries.insert(
                    item.id,
                    Scheduled {
                        item,
                        busy: false,
                        next: Instant::now(),
                        error: None,
                    },
                );
            }
        }
        Ok(())
    }
    fn take(&mut self) -> Option<CatalogInstrument> {
        for _ in 0..self.queue.len() {
            let id = self.queue.pop_front()?;
            let Some(entry) = self.entries.get_mut(&id) else {
                continue;
            };
            if entry.busy {
                continue;
            }
            if entry.next > Instant::now() {
                self.queue.push_back(id);
                continue;
            }
            entry.busy = true;
            return Some(entry.item.clone());
        }
        None
    }
    fn finish(&mut self, id: i64, result: &Result<Step, Error>) {
        let Some(entry) = self.entries.get_mut(&id) else {
            return;
        };
        entry.busy = false;
        let code = result.as_ref().err().map(error_code);
        if code.is_some() && code != entry.error {
            setups_db::diagnostics::emit(
                setups_db::diagnostics::Level::Warn,
                "resistance_fixed_job_failed",
                json!({"instrumentId":id,"code":code}),
            );
        }
        entry.error = code;
        let immediate = matches!(
            result,
            Ok(Step::Admitted { .. }
                | Step::Advanced {
                    caught_up: false,
                    ..
                })
        );
        entry.next = Instant::now() + if immediate { Duration::ZERO } else { POLL };
        self.queue.push_back(id);
    }
}
fn error_code(error: &Error) -> &'static str {
    match error {
        Error::Cancelled => "cancelled",
        Error::SourceChanged => "source_changed",
        Error::SourceUnknown => "source_unknown",
        Error::SourceTimeout => "source_timeout",
        Error::ResourceLimit | Error::State(state::Error::ResourceLimit) => "resource_limit",
        Error::State(_) => "state_error",
        Error::Replay(_) => "replay_error",
        Error::Detector(_) => "detector_error",
        Error::Market(_) => "market_error",
        Error::Carrier(_) => "carrier_error",
        Error::Database(_) => "database_error",
        Error::Settings(_) => "settings_error",
        Error::Invalid(code) => code,
    }
}

/// Independent two-slot native lane: legacy's eight workers/cold reservations
/// are unchanged. Metadata <=1000 entries and <=10000 catalog rows; checkpoints
/// exist only inside <=2 bounded jobs, never in the schedule or a global cache.
pub(crate) async fn run(
    pool: PgPool,
    client: Arc<MarketDataClient>,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
) {
    let cancel = Arc::new(CancelToken::new());
    let mut schedule = Schedule::default();
    let mut tasks = tokio::task::JoinSet::new();
    let mut catalog = Vec::<CatalogInstrument>::new();
    let mut catalog_at = Instant::now() - Duration::from_secs(60);
    let mut refresh = Instant::now();
    let mut last_error = None;
    while !stopped.load(Ordering::SeqCst) {
        if Instant::now() >= refresh {
            let result = async {
                if Settings::read(&pool).await?.is_none() {
                    return Ok::<_, Error>(Vec::new());
                }
                let control = fixed::read_control(&pool).await?;
                if !control.enabled {
                    return Ok(Vec::new());
                }
                if catalog_at.elapsed() >= Duration::from_secs(30) {
                    catalog = client.chart_instruments().await?;
                    if catalog.len() > 10000 {
                        return Err(Error::ResourceLimit);
                    }
                    catalog_at = Instant::now();
                }
                let selected: HashSet<_> =
                    setups_db::controls::instrument_list_by_kind(&pool, "live")
                        .await?
                        .into_iter()
                        .map(|item| (item.exchange_code, item.category, item.symbol))
                        .collect();
                Ok(catalog
                    .iter()
                    .filter(|item| {
                        item.status == "active"
                            && (!control.list_configured
                                || selected.contains(&(
                                    item.exchange.clone(),
                                    item.category.clone(),
                                    item.symbol.clone(),
                                )))
                    })
                    .cloned()
                    .collect())
            }
            .await
            .and_then(|items| schedule.sync(items));
            last_error = result.as_ref().err().map(error_code);
            if result.is_err() {
                schedule = Schedule::default();
            }
            let errors = schedule
                .entries
                .values()
                .filter(|entry| entry.error.is_some())
                .count();
            let _=setups_db::settings_set(&pool,"live-status:resistance_short",&json!({"running":!schedule.entries.is_empty(),
                "selected":schedule.entries.len(),"inFlight":tasks.len(),"errors":errors,"lastError":last_error})).await;
            refresh = Instant::now() + POLL;
        }
        while tasks.len() < WORKERS && !stopped.load(Ordering::SeqCst) {
            let Some(item) = schedule.take() else {
                break;
            };
            let pool = pool.clone();
            let client = client.clone();
            let cancel = cancel.clone();
            tasks.spawn(async move {
                let source = MarketSource {
                    client: &client,
                    instrument_id: item.id,
                };
                let cutoff = chrono::Utc::now().timestamp().div_euclid(60) * 60;
                let result = std::panic::AssertUnwindSafe(tokio::time::timeout(
                    Duration::from_secs(8),
                    step(&pool, &source, &item, cutoff, Some(&cancel)),
                ))
                .catch_unwind()
                .await;
                let result = match result {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(Error::SourceTimeout),
                    Err(_) => Err(Error::Invalid("native_job_panicked")),
                };
                (item.id, result)
            });
        }
        tokio::select! {
            result=tasks.join_next(),if !tasks.is_empty()=>{
                match result {Some(Ok((id,result)))=>schedule.finish(id,&result),Some(Err(_))=>{
                    schedule=Schedule::default();refresh=Instant::now();last_error=Some("native_job_join_failed");
                },None=>{}}
            },
            _=notify.notified()=>{refresh=Instant::now();},
            _=tokio::time::sleep(Duration::from_millis(20))=>{},
        }
    }
    cancel.cancel();
    schedule = Schedule::default();
    catalog.clear();
    while tasks.join_next().await.is_some() {}
    let _=setups_db::settings_set(&pool,"live-status:resistance_short",&json!({"running":false,"selected":schedule.entries.len(),"inFlight":0,"lastError":last_error})).await;
}

#[cfg(test)]
mod tests;
