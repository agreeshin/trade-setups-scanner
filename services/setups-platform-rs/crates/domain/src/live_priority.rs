//! Best-effort live boundary priority shared by the platform binary.
//!
//! The live triangle boundary pass sets this flag for its bounded readiness and
//! evaluation window. Research/actual workers check it before claiming new
//! work; already running work is not cancelled. This is a coordination hint,
//! not a resource accounting primitive.
use std::sync::atomic::{AtomicUsize, Ordering};

static ACTIVE: AtomicUsize = AtomicUsize::new(0);

pub fn set_active(value: bool) {
    // Kept for callers that need a hard reset; a live pass uses the counted
    // guard below so two concurrent sides cannot clear each other's priority.
    ACTIVE.store(usize::from(value), Ordering::SeqCst);
}

pub fn active() -> bool {
    ACTIVE.load(Ordering::SeqCst) > 0
}

pub struct Guard;

impl Guard {
    pub fn acquire() -> Self {
        ACTIVE.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_sets_and_clears_the_flag() {
        assert!(!active());
        {
            let _guard = Guard::acquire();
            assert!(active());
        }
        assert!(!active());
    }

    #[test]
    fn nested_guards_keep_the_flag_until_the_last_drop() {
        assert!(!active());
        let first = Guard::acquire();
        let second = Guard::acquire();
        assert!(active());
        drop(first);
        assert!(active());
        drop(second);
        assert!(!active());
    }
}
