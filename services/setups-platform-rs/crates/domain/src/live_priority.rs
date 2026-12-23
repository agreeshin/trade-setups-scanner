//! Best-effort live boundary priority shared by the platform binary.
//!
//! The live triangle boundary pass sets this flag for its bounded readiness and
//! evaluation window. Research/actual workers check it before claiming new
//! work; already running work is not cancelled. This is a coordination hint,
//! not a resource accounting primitive.
use std::sync::atomic::{AtomicBool, Ordering};

static ACTIVE: AtomicBool = AtomicBool::new(false);

pub fn set_active(value: bool) {
    ACTIVE.store(value, Ordering::SeqCst);
}

pub fn active() -> bool {
    ACTIVE.load(Ordering::SeqCst)
}

pub struct Guard;

impl Guard {
    pub fn acquire() -> Self {
        set_active(true);
        Self
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        set_active(false);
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
}
