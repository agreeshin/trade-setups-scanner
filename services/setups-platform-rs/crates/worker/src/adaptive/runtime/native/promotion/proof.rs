//! Dormant bounded proof bookkeeping. Coverage is NOT publication permission.
//! No body/candle, paid credit, decoder or source solver is retained here.
mod absence_bridge;
mod mapper;
mod present_bridge;
pub(super) use mapper::{Capture, Failure, Mapper};
pub(super) use mapper::hot_handoff::Handoff;
use std::{collections::BTreeSet, mem::size_of};

pub(super) type Digest = [u8; 32];

/// Digests bind the actual owner/profile/generations, control/epoch, paid
/// lease/attempt/deadline, original initializer and accepted complete scope.
/// They are supplied by the approved authoritative adapter, not request JSON.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Binding {
    pub(super) authority: Digest,
    pub(super) initializer: Digest,
    pub(super) scope: Digest,
    pub(super) f: i64,
    pub(super) w: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Side {
    Incumbent,
    Candidate,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    Active,
    Pending,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    OldThroughW,
    OldWaiting,
    OldAbsent,
    ReadyAtW,
    Waiting,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Purpose {
    ConsumedPrefix,
    CutReadiness,
}

pub(super) struct Head {
    pub(super) id: i64,
    pub(super) sequence: i64,
    pub(super) identity: Digest,
    pub(super) checksum: Digest,
    pub(super) next_open: i64,
}
/// Each clause keeps its OWN exact interval and token. Never union them.
pub(super) struct SourceClause {
    pub(super) purpose: Purpose,
    pub(super) instrument_id: i64,
    pub(super) canonical_start: i64,
    pub(super) from: i64,
    pub(super) through: i64,
    pub(super) epoch: Box<str>,
    pub(super) revision: Box<str>,
}
pub(super) struct Metadata {
    pub(super) projection: Digest,
    pub(super) head: Option<Head>,
    pub(super) role: Option<Role>,
    pub(super) kind: Kind,
    pub(super) reason: Option<Box<str>>,
    pub(super) absence: Option<Digest>,
    pub(super) source: Box<[SourceClause]>,
}
impl Metadata {
    fn charge(&self) -> usize {
        size_of::<Receipt>()
            + 256
            + self.reason.as_ref().map_or(0, |v| v.len())
            + self
                .source
                .iter()
                .map(|s| size_of::<SourceClause>() + 64 + s.epoch.len() + s.revision.len())
                .sum::<usize>()
    }
    fn validate(&self, side: Side, old_member: bool, w: i64) -> Result<(), Error> {
        if self.source.len() > 2 || self.head.is_some() != self.role.is_some() {
            return Err(Error::Shape);
        }
        let waiting = matches!(self.kind, Kind::OldWaiting | Kind::Waiting);
        if waiting != self.reason.is_some()
            || self
                .reason
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 240 || s.chars().any(char::is_control))
        {
            return Err(Error::Shape);
        }
        if let Some(head) = &self.head {
            if head.id <= 0 || head.sequence < 0 || !minute(head.next_open) || head.next_open > w {
                return Err(Error::Shape);
            }
            if !self.source.iter().any(|s| {
                s.purpose == Purpose::ConsumedPrefix
                    && s.from == s.canonical_start
                    && s.through == head.next_open
            }) {
                return Err(Error::Shape);
            }
        } else if self.absence.is_none() {
            return Err(Error::AbsenceRequired);
        }
        for (index, s) in self.source.iter().enumerate() {
            if s.instrument_id <= 0
                || !minute(s.canonical_start)
                || !minute(s.from)
                || !minute(s.through)
                || s.from < s.canonical_start
                || s.through < s.from
                || s.through > w
                || s.epoch.is_empty()
                || s.revision.is_empty()
                || s.epoch.len() > 512
                || s.revision.len() > 512
                || self.source[..index].iter().any(|old| {
                    old.purpose == s.purpose
                        || old.instrument_id != s.instrument_id
                        || old.canonical_start != s.canonical_start
                })
            {
                return Err(Error::Shape);
            }
        }
        match (side, self.kind, self.head.as_ref(), self.role) {
            (Side::Incumbent, Kind::OldThroughW, Some(h), Some(Role::Active))
                if old_member && h.next_open == w => {}
            (Side::Incumbent, Kind::OldWaiting, _, _) if old_member => {}
            (Side::Incumbent, Kind::OldAbsent, None, None) if !old_member => {}
            (Side::Candidate, Kind::ReadyAtW, Some(h), Some(Role::Pending)) if h.next_open == w => {
            }
            (Side::Candidate, Kind::Waiting, _, None | Some(Role::Pending)) => {}
            _ => return Err(Error::Shape),
        }
        // A genuine catalog/absence receipt may replace a cut-availability
        // clause, but neither a missing observer nor metadata can mint it.
        if waiting
            && self.head.as_ref().is_some_and(|h| h.next_open < w)
            && self.absence.is_none()
            && !self
                .source
                .iter()
                .any(|s| s.purpose == Purpose::CutReadiness && s.through == w)
        {
            return Err(Error::Shape);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stamp {
    binding: Binding,
    cycle: u64,
    round: u64,
    version: u64,
    target: usize,
}
struct Receipt {
    stamp: Stamp,
    metadata: Metadata,
}
/// Private fields, no production constructor/serde/Clone. The missing approved
/// adapter alone may mint this after real body/codec/source/authority validation.
pub(super) struct Verified {
    stamp: Stamp,
    metadata: Metadata,
}
struct Target {
    key: usize,
    side: Side,
    old_member: bool,
    version: u64,
    receipt: Option<Receipt>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Error {
    Scope,
    Budget,
    Shape,
    AbsenceRequired,
    Incomplete,
    NoReady,
    Stale,
    Overflow,
    Authority,
}
pub(super) struct Accumulator {
    binding: Binding,
    keys: Vec<Box<str>>,
    targets: Vec<Target>,
    cursor: usize,
    cycle: u64,
    round: u64,
    used: usize,
    limit: usize,
}
fn minute(value: i64) -> bool {
    value >= 0 && value % 60 == 0
}
fn scope(keys: impl Iterator<Item = String>) -> Result<BTreeSet<String>, Error> {
    let mut result = BTreeSet::new();
    let mut bytes = 0usize;
    for key in keys {
        if key.is_empty()
            || key.len() > 400
            || key.chars().any(char::is_control)
            || key.split('/').count() != 3
            || key.split('/').any(str::is_empty)
        {
            return Err(Error::Scope);
        }
        bytes = bytes.checked_add(key.len()).ok_or(Error::Budget)?;
        if !result.insert(key.into_boxed_str().into_string()) {
            return Err(Error::Scope);
        }
        if result.len() > 1000 || bytes > 400_000 {
            return Err(Error::Budget);
        }
    }
    Ok(result)
}
impl Accumulator {
    pub(super) fn new(
        binding: Binding,
        old: impl Iterator<Item = String>,
        new: impl Iterator<Item = String>,
        retained_limit: usize,
    ) -> Result<Self, Error> {
        if binding.f < 60 || !minute(binding.f) || !minute(binding.w) || binding.w < binding.f {
            return Err(Error::Shape);
        }
        let old = scope(old)?;
        let new = scope(new)?;
        if old.is_empty() || new.is_empty() {
            return Err(Error::Scope);
        }
        let keys: Vec<Box<str>> = old
            .union(&new)
            .map(|key| key.clone().into_boxed_str())
            .collect();
        let mut targets = Vec::with_capacity(keys.len() + new.len());
        for (key, name) in keys.iter().enumerate() {
            let old_member = old.contains(name.as_ref());
            targets.push(Target {
                key,
                side: Side::Incumbent,
                old_member,
                version: 0,
                receipt: None,
            });
            if new.contains(name.as_ref()) {
                targets.push(Target {
                    key,
                    side: Side::Candidate,
                    old_member,
                    version: 0,
                    receipt: None,
                });
            }
        }
        let used = size_of::<Self>()
            + keys.capacity() * size_of::<Box<str>>()
            + keys.iter().map(|k| k.len() + 32).sum::<usize>()
            + targets.capacity() * size_of::<Target>();
        if keys.len() > 2000 || targets.len() > 3000 || used > retained_limit {
            return Err(Error::Budget);
        }
        Ok(Self {
            binding,
            keys,
            targets,
            cursor: 0,
            cycle: 0,
            round: 0,
            used,
            limit: retained_limit,
        })
    }
    fn complete(&self) -> bool {
        self.targets.iter().all(|t| {
            t.receipt.as_ref().is_some_and(|r| {
                r.stamp.round == self.round
                    && r.stamp.cycle == self.cycle
                    && r.stamp.version == t.version
            })
        })
    }
    pub(super) fn begin_revalidation(&mut self) -> Result<(), Error> {
        if !self.complete() {
            return Err(Error::Incomplete);
        }
        self.round = self.round.checked_add(1).ok_or(Error::Overflow)?;
        Ok(())
    }
    /// Not CPU/IO admission. Caller must already hold its actual scheduler unit
    /// and existing owner permit. Borrow survives the authoritative async unit.
    pub(super) fn next(&mut self) -> Option<Unit<'_>> {
        let count = self.targets.len();
        let index = (0..count)
            .map(|n| (self.cursor + n) % count)
            .find(|index| {
                self.targets[*index]
                    .receipt
                    .as_ref()
                    .is_none_or(|r| r.stamp.round != self.round)
            })?;
        self.cursor = (index + 1) % count;
        let prior = self.targets[index].receipt.take();
        Some(Unit {
            accumulator: self,
            index,
            prior,
            finished: false,
        })
    }
    pub(super) fn invalidate_target(&mut self, index: usize) -> Result<(), Error> {
        let target = self.targets.get_mut(index).ok_or(Error::Scope)?;
        let version = target.version.checked_add(1).ok_or(Error::Overflow)?;
        if let Some(receipt) = target.receipt.take() {
            self.used -= receipt.metadata.charge();
        }
        target.version = version;
        Ok(())
    }
    pub(super) fn invalidate_key(&mut self, key: &str) -> Result<(), Error> {
        let found = self
            .keys
            .binary_search_by(|name| name.as_ref().cmp(key))
            .map_err(|_| Error::Scope)?;
        for index in 0..self.targets.len() {
            if self.targets[index].key == found {
                self.invalidate_target(index)?;
            }
        }
        Ok(())
    }
    pub(super) fn invalidate_member(&mut self, key: &str, side: Side) -> Result<(), Error> {
        let found = self
            .keys
            .binary_search_by(|name| name.as_ref().cmp(key))
            .map_err(|_| Error::Scope)?;
        let index = self
            .targets
            .iter()
            .position(|target| target.key == found && target.side == side)
            .ok_or(Error::Scope)?;
        self.invalidate_target(index)
    }
    pub(super) fn invalidate_all(&mut self) -> Result<(), Error> {
        self.cycle = self.cycle.checked_add(1).ok_or(Error::Overflow)?;
        for index in 0..self.targets.len() {
            self.invalidate_target(index)?;
        }
        Ok(())
    }
    /// Changed binding/F/W/scope requires a NEW owner accumulator. No local
    /// epoch guess or cross-authority receipt reuse is performed here.
    pub(super) fn check_binding(&self, actual: Binding) -> Result<(), Error> {
        if actual != self.binding {
            return Err(Error::Authority);
        }
        Ok(())
    }
    pub(super) fn coverage(&self) -> Result<Coverage<'_>, Error> {
        if self.round == 0 || !self.complete() {
            return Err(Error::Incomplete);
        }
        if !self.targets.iter().any(|t| {
            t.side == Side::Candidate
                && t.receipt
                    .as_ref()
                    .is_some_and(|r| r.metadata.kind == Kind::ReadyAtW)
        }) {
            return Err(Error::NoReady);
        }
        Ok(Coverage(self))
    }
}

pub(super) struct Request<'a> {
    pub(super) binding: Binding,
    pub(super) key: &'a str,
    pub(super) side: Side,
    pub(super) old_member: bool,
    pub(super) previous: Option<&'a Metadata>,
    stamp: Stamp,
}
/// Missing approved bridge: observer None must error or use actual scoped
/// absence evidence, NEVER default to absent/waiting. For present state reuse
/// observe_referenced_resume + verify_body + owned full codec/source validation
/// and exact post-observation; no decoder/source/writer is implemented here.
#[allow(async_fn_in_trait)]
pub(super) trait Authoritative {
    type Failure;
    async fn verify(&mut self, request: &Request<'_>) -> Result<Verified, Self::Failure>;
    async fn revalidate(
        &mut self,
        request: &Request<'_>,
        previous: &Metadata,
    ) -> Result<Verified, Self::Failure>;
}
#[derive(Debug)]
pub(super) enum UnitError<E> {
    Authoritative(E),
    Bookkeeping(Error),
}
pub(super) async fn verify_one<A: Authoritative>(
    unit: Unit<'_>,
    hook: &mut A,
) -> Result<(), UnitError<A::Failure>> {
    let request = unit.request();
    let verified = if let Some(previous) = request.previous {
        hook.revalidate(&request, previous)
            .await
            .map_err(UnitError::Authoritative)?
    } else {
        hook.verify(&request)
            .await
            .map_err(UnitError::Authoritative)?
    };
    unit.finish(verified).map_err(UnitError::Bookkeeping)
}

#[must_use]
pub(super) struct Unit<'a> {
    accumulator: &'a mut Accumulator,
    index: usize,
    prior: Option<Receipt>,
    finished: bool,
}
impl Unit<'_> {
    pub(super) fn request(&self) -> Request<'_> {
        let a = &self.accumulator;
        let t = &a.targets[self.index];
        Request {
            binding: a.binding,
            key: &a.keys[t.key],
            side: t.side,
            old_member: t.old_member,
            previous: self.prior.as_ref().map(|r| &r.metadata),
            stamp: Stamp {
                binding: a.binding,
                cycle: a.cycle,
                round: a.round,
                version: t.version,
                target: self.index,
            },
        }
    }
    fn finish(mut self, verified: Verified) -> Result<(), Error> {
        if verified.stamp != self.request().stamp {
            return Err(Error::Stale);
        }
        let target = &self.accumulator.targets[self.index];
        verified
            .metadata
            .validate(target.side, target.old_member, self.accumulator.binding.w)?;
        let charge = verified.metadata.charge();
        if charge > 4096 {
            return Err(Error::Budget);
        }
        let old = self.prior.as_ref().map_or(0, |r| r.metadata.charge());
        let used = self
            .accumulator
            .used
            .checked_sub(old)
            .ok_or(Error::Budget)?
            .checked_add(charge)
            .ok_or(Error::Budget)?;
        if used > self.accumulator.limit {
            return Err(Error::Budget);
        }
        self.accumulator.used = used;
        self.prior.take();
        self.accumulator.targets[self.index].receipt = Some(Receipt {
            stamp: verified.stamp,
            metadata: verified.metadata,
        });
        self.finished = true;
        Ok(())
    }
}
impl Drop for Unit<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let old = self.prior.as_ref().map_or(0, |r| r.metadata.charge());
            self.accumulator.used = self
                .accumulator
                .used
                .checked_sub(old)
                .expect("native proof retained-byte invariant");
        }
    }
}
/// Read-only complete metadata view after an explicit revalidation pass.
/// This does not mint the F/W writer's locked evidence or permit COMMIT.
pub(super) struct Coverage<'a>(&'a Accumulator);
impl Coverage<'_> {
    pub(super) fn receipts(&self) -> impl Iterator<Item = (&str, Side, &Metadata)> {
        self.0.targets.iter().map(|t| {
            (
                self.0.keys[t.key].as_ref(),
                t.side,
                &t.receipt
                    .as_ref()
                    .expect("complete proof coverage invariant")
                    .metadata,
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Synthetic bookkeeping fixtures only. No scientific/native receipt is
    // constructed in production and these tests do not exercise an observer.
    fn binding() -> Binding {
        Binding {
            authority: [1; 32],
            initializer: [2; 32],
            scope: [3; 32],
            f: 120,
            w: 240,
        }
    }
    fn accumulator() -> Accumulator {
        Accumulator::new(
            binding(),
            ["x/l/A".into(), "x/l/B".into()].into_iter(),
            ["x/l/B".into(), "x/l/C".into()].into_iter(),
            16 * 1024 * 1024,
        )
        .unwrap()
    }
    fn metadata(request: &Request<'_>) -> Metadata {
        if request.side == Side::Incumbent && !request.old_member {
            return Metadata {
                projection: [4; 32],
                head: None,
                role: None,
                kind: Kind::OldAbsent,
                reason: None,
                absence: Some([5; 32]),
                source: Vec::new().into_boxed_slice(),
            };
        }
        Metadata {
            projection: [4; 32],
            head: Some(Head {
                id: 1,
                sequence: 1,
                identity: [6; 32],
                checksum: [7; 32],
                next_open: 240,
            }),
            role: Some(if request.side == Side::Incumbent {
                Role::Active
            } else {
                Role::Pending
            }),
            kind: if request.side == Side::Incumbent {
                Kind::OldThroughW
            } else {
                Kind::ReadyAtW
            },
            reason: None,
            absence: None,
            source: vec![SourceClause {
                purpose: Purpose::ConsumedPrefix,
                instrument_id: 1,
                canonical_start: 0,
                from: 0,
                through: 240,
                epoch: "e".into(),
                revision: "r".into(),
            }]
            .into_boxed_slice(),
        }
    }
    fn fill(accumulator: &mut Accumulator) {
        while let Some(unit) = accumulator.next() {
            let request = unit.request();
            let verified = Verified {
                stamp: request.stamp,
                metadata: metadata(&request),
            };
            unit.finish(verified).unwrap();
        }
    }
    #[test]
    fn full_union_requires_explicit_revalidation_and_keeps_old_absence_target() {
        let mut a = accumulator();
        assert_eq!((a.keys.len(), a.targets.len()), (3, 5));
        fill(&mut a);
        assert!(matches!(a.coverage(), Err(Error::Incomplete)));
        a.begin_revalidation().unwrap();
        assert!(matches!(a.coverage(), Err(Error::Incomplete)));
        fill(&mut a);
        assert_eq!(a.coverage().unwrap().receipts().count(), 5);
    }
    #[test]
    fn cancelled_revalidation_discards_old_receipt_and_fair_scan_continues() {
        let mut a = accumulator();
        fill(&mut a);
        a.begin_revalidation().unwrap();
        let before = a.used;
        let unit = a.next().unwrap();
        let prior = unit.prior.as_ref().unwrap().metadata.charge();
        drop(unit);
        assert_eq!(a.used, before - prior);
        assert!(!a.complete());
        fill(&mut a);
        assert!(a.coverage().is_ok());
        a.invalidate_member("x/l/B", Side::Incumbent).unwrap();
        assert_eq!(a.targets.iter().filter(|t| t.receipt.is_none()).count(), 1);
        a.invalidate_key("x/l/B").unwrap();
        assert_eq!(a.targets.iter().filter(|t| t.receipt.is_none()).count(), 2);
    }
    #[test]
    fn stale_binding_lagging_old_and_budget_fail_closed() {
        let mut a = accumulator();
        let base = a.used;
        let unit = a.next().unwrap();
        let request = unit.request();
        let mut m = metadata(&request);
        m.head.as_mut().unwrap().next_open = 180;
        m.source[0].through = 180;
        let v = Verified {
            stamp: request.stamp,
            metadata: m,
        };
        assert_eq!(unit.finish(v), Err(Error::Shape));
        assert_eq!(a.used, base);
        let mut changed = binding();
        changed.authority = [9; 32];
        assert_eq!(a.check_binding(changed), Err(Error::Authority));
        a.limit = base;
        let unit = a.next().unwrap();
        let request = unit.request();
        let v = Verified {
            stamp: request.stamp,
            metadata: metadata(&request),
        };
        assert_eq!(unit.finish(v), Err(Error::Budget));
        assert_eq!(a.used, base);
    }
    #[test]
    fn disjoint_maximum_scope_has_three_thousand_targets_not_two_thousand() {
        let a = Accumulator::new(
            binding(),
            (0..1000).map(|i| format!("x/l/A{i}")),
            (0..1000).map(|i| format!("x/l/B{i}")),
            16 * 1024 * 1024,
        )
        .unwrap();
        assert_eq!((a.keys.len(), a.targets.len()), (2000, 3000));
        assert!(matches!(
            Accumulator::new(
                binding(),
                ["x/l/A".into(), "x/l/A".into()].into_iter(),
                ["x/l/B".into()].into_iter(),
                16 * 1024 * 1024
            ),
            Err(Error::Scope)
        ));
    }
}
