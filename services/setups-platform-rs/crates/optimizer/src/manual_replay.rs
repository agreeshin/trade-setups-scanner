//! Bridge replay factories to manual search for a single numeric search axis.
use crate::validation::invalid;
use crate::{DetectorEvent, InputStats, ManualNumericModule, ManualParameterContract, PreparedDetector, StudyError};
use serde_json::{Value, json};
use setups_detector::replay::ReplayModule;
#[cfg(feature = "replay-test-support")]
use setups_detector::replay_test_support::SECOND_FIXTURE;

// Associated constants bind the factory to the manual contract's plain fn pointers.
pub trait ManualReplay {
    const REPLAY: &'static ReplayModule;
    fn fields() -> Value;
    fn working_bytes(params: &Value, warmup_minutes: usize, stats: &InputStats) -> Result<usize, StudyError>;

    const MODULE: ManualNumericModule = ManualNumericModule {
        parameters: ManualParameterContract {
            algorithm_id: Self::REPLAY.identity.algorithm_id,
            algorithm_version: Self::REPLAY.identity.version,
            fields: Self::fields,
            validate_candidate: |params| {
                Self::REPLAY.prepare(&json!(params)).map(drop).map_err(invalid)
            },
            max_warmup_minutes: |spec| {
                let mut effective = json!(spec.algorithm_params);
                let warmup = |params: &Value| (Self::REPLAY.warmup_minutes)(params).and_then(|n| {
                    if n < 0 { Err("invalid replay warmup") } else { Ok(n) }
                });
                let mut maximum = warmup(&effective).map_err(invalid)?;
                if spec.algorithm_search.len() > 1 {
                    return Err(invalid("manual replay requires a single search axis"));
                }
                if let Some((key, domain)) = spec.algorithm_search.iter().next() {
                    let fields = ManualParameterContract::tree_fields(&Self::fields())?
                        .ok_or_else(|| invalid("manual replay requires pointer metadata"))?;
                    let path = fields.paths.get(key).ok_or_else(|| invalid("unknown replay axis"))?;
                    for value in domain {
                        *effective.pointer_mut(path).ok_or_else(|| invalid("missing replay axis"))? = value.clone();
                        maximum = maximum.max(warmup(&effective).map_err(invalid)?);
                    }
                }
                Ok(maximum)
            },
        },
        prepare_detector: |spec, params, stats| {
            let identity = Self::REPLAY.identity;
            if spec.algorithm_id != identity.algorithm_id { return Err(invalid("unknown_algorithm")); }
            if spec.algorithm_version != identity.version { return Err(invalid("algorithm_version_changed")); }
            Self::MODULE.parameters.validate_params(params)?;
            let effective = json!(params);
            let (_, warmup) = Self::REPLAY.prepare(&effective).map_err(invalid)?;
            let warmup_minutes = usize::try_from(warmup).map_err(|_| invalid("invalid replay warmup"))?;
            Ok(PreparedDetector {
                warmup_minutes,
                working_bytes: Self::working_bytes(&effective, warmup_minutes, stats)?,
                create: Box::new(move || {
                    let (mut detector, _) = Self::REPLAY.detector(&effective).map_err(invalid)?;
                    Ok(Box::new(move |bar| {
                        let (status, event) = detector(bar);
                        let event = event.map(|event| {
                            let malformed = || StudyError::Execution("invalid replay detector event".into());
                            if event["algorithmId"] != identity.algorithm_id || event["algorithmVersion"] != identity.version {
                                return Err(malformed());
                            }
                            Ok(DetectorEvent {
                                open_time_unix: event["openTimeUnix"].as_i64().ok_or_else(malformed)?,
                                close_time_unix: event["closeTimeUnix"].as_i64().ok_or_else(malformed)?,
                                close_price: event["closePrice"].as_str().ok_or_else(malformed)?.to_owned(),
                            })
                        }).transpose()?;
                        Ok((status, event))
                    }))
                }),
            })
        },
    };
}

#[cfg(feature = "replay-test-support")]
pub struct SecondFixture;

#[cfg(feature = "replay-test-support")]
impl ManualReplay for SecondFixture {
    const REPLAY: &'static ReplayModule = &SECOND_FIXTURE;
    fn working_bytes(params: &Value, _: usize, _: &InputStats) -> Result<usize, StudyError> {
        Ok(params.to_string().len().saturating_mul(4).saturating_add(1024))
    }
    fn fields() -> Value {
        json!([
            {"key":"historyMinutes","pointer":"/history/minutes","type":"integer","min":0,"max":1440},
            {"key":"label","type":"string","static":true}
        ])
    }
}
