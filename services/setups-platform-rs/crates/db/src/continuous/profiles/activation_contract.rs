//! Standalone contract draft only: no canonical module, SQL or codec change.
//! This classifies authority changes separately from scientific identity and
//! activation admission. Caller supplies a trusted server closed-minute cut.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeActivationEpoch {
    pub version: u16,
    /// Profile's resulting control revision when this admission was committed.
    /// Later Stop or budget-only authority changes do not rewrite this value.
    pub epoch_revision: i64,
    pub admission_close_unix: i64,
    /// Lower bound only, NOT an instrument's consumed cursor or Ready proof.
    pub publication_floor_close_unix: i64,
}
impl NativeActivationEpoch {
    pub fn validate(&self, current_revision: i64) -> Result<(), &'static str> {
        if self.version != 1
            || self.epoch_revision <= 0
            || self.epoch_revision > current_revision
            || self.admission_close_unix < 0
            || self.admission_close_unix % 60 != 0
            || self.publication_floor_close_unix < self.admission_close_unix
            || self.publication_floor_close_unix % 60 != 0
        {
            return Err("invalid_native_activation_epoch");
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandEffect {
    NoChange,
    StopAuthority {
        next_revision: i64,
    },
    /// One actual new intent period, optionally with exhausted-budget grant.
    Admit {
        next_revision: i64,
        epoch: NativeActivationEpoch,
        grant_attempts: i32,
    },
    /// Same activation/anchor and scientific stream, new writer authority.
    GrantOnly {
        next_revision: i64,
        grant_attempts: i32,
    },
}
pub fn classify_native_command(
    play: bool,
    was_running: bool,
    exhausted: bool,
    stop_pending: bool,
    current_revision: i64,
    server_closed_minute: i64,
    previous_watermark: Option<i64>,
) -> Result<CommandEffect, &'static str> {
    if current_revision <= 0 {
        return Err("invalid_control_revision");
    }
    if play && stop_pending {
        return Err("profile_stopping");
    }
    if (!play && !was_running) || (play && was_running && !exhausted) {
        return Ok(CommandEffect::NoChange);
    }
    let next_revision = current_revision
        .checked_add(1)
        .ok_or("control_revision_overflow")?;
    if !play {
        return Ok(CommandEffect::StopAuthority { next_revision });
    }
    if was_running {
        return Ok(CommandEffect::GrantOnly {
            next_revision,
            grant_attempts: 3,
        });
    }
    if server_closed_minute < 0
        || server_closed_minute % 60 != 0
        || previous_watermark.is_some_and(|value| value < 0 || value % 60 != 0)
    {
        return Err("invalid_activation_boundary");
    }
    let epoch = NativeActivationEpoch {
        version: 1,
        epoch_revision: next_revision,
        admission_close_unix: server_closed_minute,
        publication_floor_close_unix: server_closed_minute.max(previous_watermark.unwrap_or(0)),
    };
    epoch.validate(next_revision)?;
    Ok(CommandEffect::Admit {
        next_revision,
        epoch,
        grant_attempts: if exhausted { 3 } else { 0 },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exhausted_running_play_does_not_create_epoch_or_replace_anchor() {
        assert_eq!(
            classify_native_command(true, true, true, false, 7, 600, Some(540)).unwrap(),
            CommandEffect::GrantOnly {
                next_revision: 8,
                grant_attempts: 3
            }
        );
    }
    #[test]
    fn stopped_exhausted_play_is_one_admission_plus_one_grant() {
        assert_eq!(
            classify_native_command(true, false, true, false, 7, 600, Some(660)).unwrap(),
            CommandEffect::Admit {
                next_revision: 8,
                grant_attempts: 3,
                epoch: NativeActivationEpoch {
                    version: 1,
                    epoch_revision: 8,
                    admission_close_unix: 600,
                    publication_floor_close_unix: 660
                }
            }
        );
    }
    #[test]
    fn stop_and_noop_cannot_mint_new_activation() {
        assert_eq!(
            classify_native_command(false, true, false, false, 7, 600, None).unwrap(),
            CommandEffect::StopAuthority { next_revision: 8 }
        );
        assert_eq!(
            classify_native_command(true, true, false, false, 7, 600, None).unwrap(),
            CommandEffect::NoChange
        );
        assert_eq!(
            classify_native_command(false, false, true, false, 7, 600, None).unwrap(),
            CommandEffect::NoChange
        );
        assert_eq!(
            classify_native_command(true, false, false, true, 7, 600, None),
            Err("profile_stopping")
        );
    }
}
