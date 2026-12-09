//! Unsealed capacity planning only, never stopped admission/write permission.
//! The DB sealer must first prove the complete source-bound scope/inventory,
//! then recheck it atomically under current authority and storage locks.
use crate::resistance_live::Head;

pub const MAX_KEYS: usize = 4000;
pub const MAX_PROOF_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyRef {
    pub generation_id: i64,
    pub head: Head,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetInput {
    Referenced(BodyRef),
    RetainedPin(BodyRef),
    /// No role/pin match does NOT prove absence. A later strict birth boundary
    /// must reject orphan/tombstone/conflicting historical target states.
    StrictBirthVerificationRequired,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsealedCapacityPlan {
    pub expected_active: Option<BodyRef>,
    pub expected_pending: Option<BodyRef>,
    pub pin_before_detach_pending: Option<BodyRef>,
    pub move_active_to_pending: bool,
    pub after_active: Option<BodyRef>,
    pub after_pending: Option<BodyRef>,
    pub target: TargetInput,
}
fn validate_body(body: &BodyRef) -> Result<(), &'static str> {
    let digest = |value: &str| {
        value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    if body.generation_id <= 0
        || body.head.id <= 0
        || body.head.sequence <= 0
        || body.head.next_open_unix < 0
        || body.head.next_open_unix % 60 != 0
        || !digest(&body.head.identity_hash)
        || !digest(&body.head.checksum)
    {
        return Err("invalid_predecessor_body_ref");
    }
    Ok(())
}
/// Inputs must come from the complete DB inventory, not caller JSON. This pure
/// result still lacks owner/source/epoch/proof/locks and cannot be committed.
pub fn plan_key_capacity(
    target_generation: i64,
    active: Option<BodyRef>,
    pending: Option<BodyRef>,
    retained_target: Option<BodyRef>,
) -> Result<UnsealedCapacityPlan, &'static str> {
    if target_generation <= 0 {
        return Err("invalid_target_generation");
    }
    for body in active
        .iter()
        .chain(pending.iter())
        .chain(retained_target.iter())
    {
        validate_body(body)?;
    }
    if active
        .as_ref()
        .zip(pending.as_ref())
        .is_some_and(|(active, pending)| active.head.id == pending.head.id)
    {
        return Err("one_state_cannot_occupy_two_roles");
    }
    if retained_target
        .as_ref()
        .is_some_and(|body| body.generation_id != target_generation)
    {
        return Err("retained_target_generation_mismatch");
    }
    let mut selected: Option<&BodyRef> = None;
    for body in active
        .iter()
        .chain(pending.iter())
        .filter(|body| body.generation_id == target_generation)
        .chain(retained_target.iter())
    {
        if selected.is_some_and(|selected| selected != body) {
            return Err("ambiguous_target_body_or_source");
        }
        selected = Some(body);
    }
    let selected = selected.cloned();
    let move_active = selected
        .as_ref()
        .zip(active.as_ref())
        .is_some_and(|(selected, active)| selected == active);
    let pin = pending
        .as_ref()
        .filter(|pending| Some(*pending) != selected.as_ref())
        .cloned();
    let target = match &selected {
        Some(body) if active.as_ref() == Some(body) || pending.as_ref() == Some(body) => {
            TargetInput::Referenced(body.clone())
        }
        Some(body) => TargetInput::RetainedPin(body.clone()),
        None => TargetInput::StrictBirthVerificationRequired,
    };
    Ok(UnsealedCapacityPlan {
        expected_active: active.clone(),
        expected_pending: pending,
        pin_before_detach_pending: pin,
        move_active_to_pending: move_active,
        after_active: if move_active { None } else { active },
        after_pending: selected,
        target,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn body(id: i64, generation: i64) -> BodyRef {
        BodyRef {
            generation_id: generation,
            head: Head {
                id,
                identity_hash: "a".repeat(64),
                sequence: 7,
                next_open_unix: 600,
                checksum: "b".repeat(64),
            },
        }
    }
    #[test]
    fn same_generation_move_frees_unique_state_role_without_new_body() {
        let current = body(1, 10);
        let displaced = body(2, 11);
        let plan =
            plan_key_capacity(10, Some(current.clone()), Some(displaced.clone()), None).unwrap();
        assert!(plan.move_active_to_pending);
        assert!(plan.after_active.is_none());
        assert_eq!(plan.after_pending, Some(current));
        assert_eq!(plan.pin_before_detach_pending, Some(displaced));
    }
    #[test]
    fn newer_generation_preserves_dormant_active_and_pins_occupied_pending() {
        let active = body(1, 10);
        let old_pending = body(2, 11);
        let plan =
            plan_key_capacity(12, Some(active.clone()), Some(old_pending.clone()), None).unwrap();
        assert_eq!(plan.after_active, Some(active));
        assert!(plan.after_pending.is_none());
        assert_eq!(plan.pin_before_detach_pending, Some(old_pending));
        assert_eq!(plan.target, TargetInput::StrictBirthVerificationRequired);
    }
    #[test]
    fn retained_target_resumes_only_explicit_same_source_body_and_rejects_ambiguity() {
        let retained = body(3, 12);
        let plan = plan_key_capacity(
            12,
            Some(body(1, 10)),
            Some(body(2, 11)),
            Some(retained.clone()),
        )
        .unwrap();
        assert_eq!(plan.target, TargetInput::RetainedPin(retained));
        assert!(plan_key_capacity(12, Some(body(3, 12)), Some(body(4, 12)), None).is_err());
        let same = body(5, 12);
        assert!(plan_key_capacity(12, Some(same.clone()), Some(same), None).is_err());
    }
}
