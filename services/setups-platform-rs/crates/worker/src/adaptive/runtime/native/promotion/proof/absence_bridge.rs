//! Factual absence consumer only. No scientific waiting/Ready/Verified issuer.
use crate::adaptive::resistance as engine;
use setups_db::continuous::{
    ActiveAdaptiveSlot,
    live::{
        self,
        resistance::scoped_absence::{self, Read, ScopedAbsenceObservation, Side},
    },
};
use setups_replay::CancelToken;
use sqlx::PgPool;

pub(super) enum Outcome {
    Unavailable,
    NotAbsent,
    Changed,
    OldNonmemberAbsence(ScopedAbsenceObservation),
    DeclaredAbsentNeedsCatalogSource(ScopedAbsenceObservation),
}
fn check(cancel: Option<&CancelToken>, current: &impl Fn() -> bool) -> Result<(), engine::Error> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        return Err(engine::Error::Cancelled);
    }
    if !current() {
        return Err(engine::Error::Invalid("absence_bridge_local_authority"));
    }
    Ok(())
}
pub(super) async fn begin(
    pool: &PgPool,
    fence: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    epoch: i64,
    key: &str,
    side: Side,
    cancel: Option<&CancelToken>,
    current: impl Fn() -> bool,
) -> Result<Outcome, engine::Error> {
    check(cancel, &current)?;
    let read = scoped_absence::observe_scoped_absence(pool, fence, old, epoch, key, side).await?;
    check(cancel, &current)?;
    Ok(classify(read))
}
/// Caller may perform its separately owned actual catalog/source validation
/// between begin and recheck. This checks only the exact factual DB binding.
pub(super) async fn recheck(
    pool: &PgPool,
    fence: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    epoch: i64,
    first: &ScopedAbsenceObservation,
    cancel: Option<&CancelToken>,
    current: impl Fn() -> bool,
) -> Result<Outcome, engine::Error> {
    check(cancel, &current)?;
    let read =
        scoped_absence::observe_scoped_absence(pool, fence, old, epoch, first.key(), first.side())
            .await?;
    check(cancel, &current)?;
    match read {
        Read::Observed(next) if first.same_fact(&next) => Ok(classify(Read::Observed(next))),
        Read::Observed(_) => Ok(Outcome::Changed),
        other => Ok(classify(other)),
    }
}
fn classify(read: Read) -> Outcome {
    match read {
        Read::Unavailable => Outcome::Unavailable,
        Read::NotAbsent => Outcome::NotAbsent,
        Read::Observed(value)
            if value.side() == Side::Incumbent && !value.old_member() && value.new_member() =>
        {
            Outcome::OldNonmemberAbsence(value)
        }
        Read::Observed(value) => Outcome::DeclaredAbsentNeedsCatalogSource(value),
    }
}
