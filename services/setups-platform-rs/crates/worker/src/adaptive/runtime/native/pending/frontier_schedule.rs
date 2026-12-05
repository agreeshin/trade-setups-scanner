//! Dormant scheduling only: no Ready/Waiting, proof, progress credit or writer.
//! The caller must retain the actual paid owner and all existing commit fences.
use setups_db::continuous::live::{LiveInitialization, WarmupLease};
use setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID;
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Error {
    UnpaidOrForeignClaim,
    InvalidInitializer,
    InitializerChanged,
    InvalidScope,
    ScopeBudget,
    UnknownKey,
    InvalidCursor,
    CursorRegression,
    BeyondFixedFrontier,
}

#[derive(Debug)]
pub(super) struct FixedFrontier {
    original: LiveInitialization,
}
impl FixedFrontier {
    pub(super) fn from_paid_claim(claim: &WarmupLease) -> Result<Self, Error> {
        if claim.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID
            || claim.token <= 0
            || claim.attempt <= 0
        {
            return Err(Error::UnpaidOrForeignClaim);
        }
        let init = &claim.initialization;
        if init.version != 1
            || init.anchor_close_unix < 60
            || init.anchor_close_unix % 60 != 0
            || init.detector_from_open_unix < 0
            || init.detector_from_open_unix % 60 != 0
            || init.detector_from_open_unix > init.anchor_close_unix
            || init.anchor_close_unix.checked_add(60) != Some(init.emit_from_close_unix)
        {
            return Err(Error::InvalidInitializer);
        }
        Ok(Self {
            original: init.clone(),
        })
    }
    pub(super) fn target(&self) -> i64 {
        self.original.anchor_close_unix
    }

    // Not a lease/revision authorization check. Existing owner gates still run.
    pub(super) fn check_original(&self, claim: &WarmupLease) -> Result<(), Error> {
        let other = Self::from_paid_claim(claim)?;
        if self.original != other.original {
            return Err(Error::InitializerChanged);
        }
        Ok(())
    }
}

struct Key {
    name: String,
    verified_cursor: Option<i64>,
}

pub(super) struct Schedule {
    frontier: FixedFrontier,
    keys: Vec<Key>,
    last: Option<usize>,
}
impl Schedule {
    pub(super) fn new(
        frontier: FixedFrontier,
        keys: impl Iterator<Item = String>,
    ) -> Result<Self, Error> {
        let mut scope = BTreeSet::new();
        let mut bytes = 0usize;
        for key in keys {
            if key.is_empty() || key.len() > 400 {
                return Err(Error::InvalidScope);
            }
            bytes = bytes.checked_add(key.len()).ok_or(Error::ScopeBudget)?;
            if !scope.insert(key) {
                return Err(Error::InvalidScope);
            }
            if scope.len() > 1000 || bytes > 400_000 {
                return Err(Error::ScopeBudget);
            }
        }
        if scope.is_empty() {
            return Err(Error::InvalidScope);
        }
        Ok(Self {
            frontier,
            keys: scope
                .into_iter()
                .map(|name| Key {
                    name,
                    verified_cursor: None,
                })
                .collect(),
            last: None,
        })
    }

    pub(super) fn check_original(&self, claim: &WarmupLease) -> Result<(), Error> {
        self.frontier.check_original(claim)
    }

    // Only AFTER the unchanged strong ACK/observation owner accepted this head.
    // This method never authorizes a write or establishes scientific readiness.
    pub(super) fn note_verified_cursor(&mut self, key: &str, cursor: i64) -> Result<(), Error> {
        if cursor < 0 || cursor % 60 != 0 {
            return Err(Error::InvalidCursor);
        }
        if cursor > self.frontier.target() {
            return Err(Error::BeyondFixedFrontier);
        }
        let index = self
            .keys
            .binary_search_by(|entry| entry.name.as_str().cmp(key))
            .map_err(|_| Error::UnknownKey)?;
        let entry = &mut self.keys[index];
        if entry.verified_cursor.is_some_and(|old| cursor < old) {
            return Err(Error::CursorRegression);
        }
        entry.verified_cursor = Some(cursor);
        Ok(())
    }

    pub(super) fn invalidate(&mut self, key: &str) -> Result<(), Error> {
        let index = self
            .keys
            .binary_search_by(|entry| entry.name.as_str().cmp(key))
            .map_err(|_| Error::UnknownKey)?;
        self.keys[index].verified_cursor = None;
        Ok(())
    }

    // Reached F is scheduling coverage, NOT a Ready/Waiting disposition.
    pub(super) fn reached_count(&self) -> usize {
        self.keys
            .iter()
            .filter(|key| key.verified_cursor == Some(self.frontier.target()))
            .count()
    }

    pub(super) fn next<'turn>(
        &mut self,
        turn: &'turn mut Turn,
        charge: UnitCharge,
    ) -> Option<Unit<'turn>> {
        let count = self.keys.len();
        let start = self.last.map_or(0, |last| (last + 1) % count);
        let index = (0..count)
            .map(|offset| (start + offset) % count)
            .find(|index| self.keys[*index].verified_cursor != Some(self.frontier.target()))?;
        if !turn.admit(charge) {
            return None;
        }
        self.last = Some(index);
        Some(Unit {
            key: self.keys[index].name.clone(),
            target: self.frontier.target(),
            charge,
            _turn: turn,
        })
    }
}

/// Resource caps come from the actual tick owner, not algorithm/UI defaults.
#[derive(Clone, Copy)]
pub(super) struct Budget {
    pub(super) units: usize,
    pub(super) working_bytes: usize,
    pub(super) source_bytes: usize,
    pub(super) core_steps: u64,
    pub(super) soft_dwell: Duration,
}
#[derive(Clone, Copy)]
pub(super) struct UnitCharge {
    pub(super) working_bytes: usize,
    pub(super) source_bytes: usize,
    pub(super) core_steps: u64,
}

pub(super) struct Turn {
    remaining: Budget,
    soft_deadline: Instant,
}
impl Turn {
    // A denied reservation yields no pending turn; it is not candidate failure.
    pub(super) fn after_incumbent(
        total: Budget,
        hot: Budget,
        turn_started: Instant,
    ) -> Option<Self> {
        let remaining = Budget {
            units: total.units.checked_sub(hot.units)?,
            working_bytes: total.working_bytes.checked_sub(hot.working_bytes)?,
            source_bytes: total.source_bytes.checked_sub(hot.source_bytes)?,
            core_steps: total.core_steps.checked_sub(hot.core_steps)?,
            soft_dwell: total.soft_dwell.checked_sub(hot.soft_dwell)?,
        };
        Some(Self {
            soft_deadline: turn_started.checked_add(remaining.soft_dwell)?,
            remaining,
        })
    }
    fn admit(&mut self, charge: UnitCharge) -> bool {
        if Instant::now() >= self.soft_deadline
            || self.remaining.units == 0
            || charge.working_bytes > self.remaining.working_bytes
            || charge.source_bytes > self.remaining.source_bytes
            || charge.core_steps > self.remaining.core_steps
        {
            return false;
        }
        self.remaining.units -= 1;
        self.remaining.source_bytes -= charge.source_bytes;
        self.remaining.core_steps -= charge.core_steps;
        // Working memory is a one-unit high-water cap, not cumulative IO.
        true
    }
}

/// One borrow excludes a second admission from the same turn while work runs.
/// The adapter must join/drop its charged bodies before releasing this value.
#[must_use]
pub(super) struct Unit<'turn> {
    key: String,
    target: i64,
    charge: UnitCharge,
    _turn: &'turn mut Turn,
}
impl Unit<'_> {
    pub(super) fn key(&self) -> &str {
        &self.key
    }
    pub(super) fn target(&self) -> i64 {
        self.target
    }
    pub(super) fn charge(&self) -> UnitCharge {
        self.charge
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim() -> WarmupLease {
        WarmupLease {
            owner_id: "owner".into(),
            algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
            slot_id: 1,
            generation_id: 2,
            config_revision: 3,
            worker: "fixture".into(),
            token: 4,
            attempt: 1,
            attempt_deadline_unix: 10_000,
            lease_valid_until: Instant::now() + Duration::from_secs(30),
            initialization: LiveInitialization {
                version: 1,
                anchor_close_unix: 120,
                detector_from_open_unix: 0,
                emit_from_close_unix: 180,
            },
        }
    }
    fn budget() -> Budget {
        Budget {
            units: 4,
            working_bytes: 100,
            source_bytes: 200,
            core_steps: 40,
            soft_dwell: Duration::from_secs(1),
        }
    }
    fn hot() -> Budget {
        Budget {
            units: 1,
            working_bytes: 60,
            source_bytes: 80,
            core_steps: 10,
            soft_dwell: Duration::ZERO,
        }
    }
    fn charge() -> UnitCharge {
        UnitCharge {
            working_bytes: 40,
            source_bytes: 40,
            core_steps: 10,
        }
    }
    fn schedule(keys: &[&str]) -> Schedule {
        Schedule::new(
            FixedFrontier::from_paid_claim(&claim()).unwrap(),
            keys.iter().map(|key| (*key).into()),
        )
        .unwrap()
    }

    #[test]
    fn original_anchor_survives_changed_paid_authority_without_changing_deadline() {
        let mut owner = claim();
        let fixed = FixedFrontier::from_paid_claim(&owner).unwrap();
        let original_deadline = owner.attempt_deadline_unix;
        owner.config_revision += 1;
        owner.token += 1;
        owner.attempt += 1;
        fixed.check_original(&owner).unwrap();
        assert_eq!(fixed.target(), 120);
        assert_eq!(owner.attempt_deadline_unix, original_deadline);
        owner.initialization.anchor_close_unix = 180;
        owner.initialization.emit_from_close_unix = 240;
        assert_eq!(fixed.check_original(&owner), Err(Error::InitializerChanged));
    }
    #[test]
    fn unclaimed_legacy_and_invalid_initializer_do_not_admit() {
        let mut owner = claim();
        owner.token = 0;
        assert!(matches!(
            FixedFrontier::from_paid_claim(&owner),
            Err(Error::UnpaidOrForeignClaim)
        ));
        owner = claim();
        owner.algorithm_id = "spike_short".into();
        assert!(matches!(
            FixedFrontier::from_paid_claim(&owner),
            Err(Error::UnpaidOrForeignClaim)
        ));
        owner = claim();
        owner.initialization.emit_from_close_unix = 181;
        assert!(matches!(
            FixedFrontier::from_paid_claim(&owner),
            Err(Error::InvalidInitializer)
        ));
    }
    #[test]
    fn fair_turns_skip_only_confirmed_f_and_deferred_keys_remain_unfinished() {
        let mut schedule = schedule(&["C", "A", "B"]);
        let mut turn = Turn::after_incumbent(budget(), hot(), Instant::now()).unwrap();
        let unit = schedule.next(&mut turn, charge()).unwrap();
        assert_eq!((unit.key(), unit.target()), ("A", 120));
        drop(unit);
        schedule.note_verified_cursor("A", 120).unwrap();
        for expected in ["B", "C"] {
            let unit = schedule.next(&mut turn, charge()).unwrap();
            assert_eq!(unit.key(), expected);
            drop(unit); // No accepted head: not Ready/Waiting or reached.
        }
        assert!(schedule.next(&mut turn, charge()).is_none());
        assert_eq!(schedule.reached_count(), 1);
        let mut next = Turn::after_incumbent(budget(), hot(), Instant::now()).unwrap();
        assert_eq!(schedule.next(&mut next, charge()).unwrap().key(), "B");
        schedule.invalidate("A").unwrap();
        assert_eq!(schedule.reached_count(), 0);
    }
    #[test]
    fn budgets_preserve_hot_reservation_and_denial_does_not_move_fair_cursor() {
        let mut schedule = schedule(&["A", "B"]);
        let mut reserved = hot();
        reserved.working_bytes = 101;
        assert!(Turn::after_incumbent(budget(), reserved, Instant::now()).is_none());
        let mut turn = Turn::after_incumbent(budget(), hot(), Instant::now()).unwrap();
        let oversized = UnitCharge {
            working_bytes: 41,
            ..charge()
        };
        assert!(schedule.next(&mut turn, oversized).is_none());
        assert_eq!(schedule.next(&mut turn, charge()).unwrap().key(), "A");
        let mut expired = budget();
        expired.soft_dwell = Duration::ZERO;
        let mut turn = Turn::after_incumbent(expired, hot(), Instant::now()).unwrap();
        assert!(schedule.next(&mut turn, charge()).is_none());
    }
    #[test]
    fn cannot_rewind_or_extend_actual_candidate_progress_to_fit_the_anchor() {
        let mut schedule = schedule(&["A"]);
        schedule.note_verified_cursor("A", 60).unwrap();
        assert_eq!(
            schedule.note_verified_cursor("A", 0),
            Err(Error::CursorRegression)
        );
        assert_eq!(
            schedule.note_verified_cursor("A", 180),
            Err(Error::BeyondFixedFrontier)
        );
        assert_eq!(
            schedule.note_verified_cursor("A", 61),
            Err(Error::InvalidCursor)
        );
        assert_eq!(
            schedule.note_verified_cursor("B", 120),
            Err(Error::UnknownKey)
        );
        assert_eq!(schedule.reached_count(), 0);
    }
    #[test]
    fn scope_memory_is_bounded_and_duplicates_are_not_silently_removed() {
        let fixed = || FixedFrontier::from_paid_claim(&claim()).unwrap();
        assert!(matches!(
            Schedule::new(fixed(), ["A".into(), "A".into()].into_iter()),
            Err(Error::InvalidScope)
        ));
        assert!(matches!(
            Schedule::new(fixed(), (0..1001).map(|i| format!("K{i}"))),
            Err(Error::ScopeBudget)
        ));
        assert!(matches!(
            Schedule::new(fixed(), ["X".repeat(401)].into_iter()),
            Err(Error::InvalidScope)
        ));
    }
}
