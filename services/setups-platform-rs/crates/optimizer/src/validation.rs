use crate::*;
use serde_json::Value;
use setups_analytics::MAX_HORIZON_MINUTES;
use setups_domain::decimal::{Decimal, compare_scaled};
use setups_domain::{AlgorithmParams, parameter_metadata::{NumericParameters, ParameterDecoder, numeric_parameters}};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn invalid(message: impl Into<String>) -> StudyError {
    StudyError::InvalidRequest(message.into())
}

/// Adapter metadata for the currently registered modules. Search itself only
/// handles generic field maps; adding a module changes this adapter, not search.
pub fn default_parameter_descriptors(
    id: &str,
) -> Result<BTreeMap<String, ParameterDescriptor>, StudyError> {
    let metadata =
        setups_domain::algorithm_fields(id).ok_or_else(|| invalid("unknown_algorithm"))?;
    descriptors(&metadata)
}

fn descriptor(field: &Value) -> Result<ParameterDescriptor, StudyError> {
    let kind = match field["type"].as_str() {
        Some("integer") => ParameterKind::Integer,
        Some("decimal") => ParameterKind::Decimal,
        _ => return Err(invalid("unsupported module field kind")),
    };
    Ok(ParameterDescriptor { kind, min: field["min"].clone(), max: field["max"].clone() })
}

fn descriptors(metadata: &Value) -> Result<BTreeMap<String, ParameterDescriptor>, StudyError> {
    metadata
        .as_array()
        .expect("module metadata array")
        .iter()
        .map(|field| {
            let key = field["key"].as_str().expect("module field key").to_string();
            Ok((key, descriptor(field)?))
        })
        .collect()
}

/// Decimal descriptor bounds can be JSON numbers or strings. Expand only the
/// bounded exponent notation produced by JSON numbers, never round via f64.
fn numeric_text(value: &Value) -> Result<String, StudyError> {
    let text = match value {
        Value::String(text) => return Ok(text.clone()),
        Value::Number(number) => number.to_string(),
        _ => return Err(invalid("numeric descriptor expected")),
    };
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
        return Ok(text);
    };
    let exponent: i32 = exponent
        .parse()
        .map_err(|_| invalid("invalid descriptor exponent"))?;
    if !(-18..=18).contains(&exponent) {
        return Err(invalid("descriptor exponent out of range"));
    }
    let negative = mantissa.starts_with('-');
    let mantissa = mantissa.trim_start_matches('-');
    let point = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let digits = mantissa.replace('.', "");
    let point = point + exponent;
    let unsigned = if point <= 0 {
        format!("0.{}{}", "0".repeat((-point) as usize), digits)
    } else if point as usize >= digits.len() {
        format!("{}{}", digits, "0".repeat(point as usize - digits.len()))
    } else {
        format!(
            "{}.{}",
            &digits[..point as usize],
            &digits[point as usize..]
        )
    };
    Ok(if negative {
        format!("-{unsigned}")
    } else {
        unsigned
    })
}

pub(crate) fn decimal(text: &str) -> Result<Decimal, StudyError> {
    if text.len() > 64 {
        return Err(invalid("decimal string exceeds 64 bytes"));
    }
    Decimal::parse(text).map_err(|error| invalid(error.to_string()))
}

pub(crate) fn normalized_decimal(text: &str) -> Result<String, StudyError> {
    let Decimal { mut int, mut scale } = decimal(text)?;
    while scale > 0 && int % 10 == 0 {
        int /= 10;
        scale -= 1;
    }
    let negative = int < 0;
    let digits = int.unsigned_abs().to_string();
    let unsigned = if scale == 0 {
        digits
    } else if digits.len() <= scale as usize {
        format!("0.{}{}", "0".repeat(scale as usize - digits.len()), digits)
    } else {
        let point = digits.len() - scale as usize;
        format!("{}.{}", &digits[..point], &digits[point..])
    };
    Ok(if negative {
        format!("-{unsigned}")
    } else {
        unsigned
    })
}

fn validate_field(key: &str, value: &Value, field: &ParameterDescriptor) -> Result<(), StudyError> {
    match field.kind {
        ParameterKind::Integer => {
            let number = value
                .as_u64()
                .ok_or_else(|| invalid(format!("{key} must be an integer number")))?;
            let min = field
                .min
                .as_u64()
                .ok_or_else(|| invalid("integer descriptor min"))?;
            let max = field
                .max
                .as_u64()
                .ok_or_else(|| invalid("integer descriptor max"))?;
            if min > max || !(min..=max).contains(&number) {
                return Err(invalid(format!("{key} out of range")));
            }
        }
        ParameterKind::Decimal => {
            let number = decimal(
                value
                    .as_str()
                    .ok_or_else(|| invalid(format!("{key} must be a decimal string")))?,
            )?;
            let min = decimal(&numeric_text(&field.min)?)?;
            let max = decimal(&numeric_text(&field.max)?)?;
            let cmp = |a, b| compare_scaled(a, 1, b, 1).map_err(|error| invalid(error.to_string()));
            if cmp(min, max)?.is_gt() || cmp(number, min)?.is_lt() || cmp(number, max)?.is_gt() {
                return Err(invalid(format!("{key} out of range")));
            }
        }
    }
    Ok(())
}

pub fn parse_params(id: &str, params: &ParamMap) -> Result<AlgorithmParams, StudyError> {
    let module = numeric_parameters(id).ok_or_else(|| invalid("unknown_algorithm"))?;
    parse_module_params(params, &descriptors(&(module.fields)())?, module.decode)
}

fn parse_module_params(params: &ParamMap, fields: &BTreeMap<String, ParameterDescriptor>, decode: ParameterDecoder) -> Result<AlgorithmParams, StudyError> {
    validate_module_fields(params, fields)?;
    decode_spike_params(params, decode)
}

fn validate_module_fields(params: &ParamMap, fields: &BTreeMap<String, ParameterDescriptor>) -> Result<(), StudyError> {
    if params.len() != fields.len() {
        return Err(invalid(
            "algorithmParams must contain exactly the module fields",
        ));
    }
    for (key, value) in params {
        validate_field(
            key,
            value,
            fields
                .get(key)
                .ok_or_else(|| invalid(format!("unknown algorithm field {key}")))?,
        )?;
    }
    Ok(())
}

fn decode_spike_params(params: &ParamMap, decode: ParameterDecoder) -> Result<AlgorithmParams, StudyError> {
    let value = serde_json::to_value(params).map_err(|error| invalid(error.to_string()))?;
    let params = decode(value).map_err(|error| invalid(error.to_string()))?;
    if params.baseline_short_days() > params.baseline_long_days() {
        return Err(invalid(
            "baselineShortDays must not exceed baselineLongDays",
        ));
    }
    if params.window_minutes() >= params.baseline_short_days() * 1440 {
        return Err(invalid(
            "windowMinutes must be shorter than the short baseline",
        ));
    }
    Ok(params)
}

pub(crate) fn validate_analytics(params: &AnalyticsParams) -> Result<(), StudyError> {
    if !(1..=10_080).contains(&params.cluster_gap_minutes)
        || !(0..=43_200).contains(&params.time_shift_minutes)
    {
        return Err(invalid("analytics gap or time shift out of range"));
    }
    if params
        .price_change_pct
        .is_some_and(|pct| !pct.is_finite() || !(-100.0..=1000.0).contains(&pct))
    {
        return Err(invalid("priceChangePct out of range"));
    }
    Ok(())
}

pub(crate) fn analytics_with_value(
    params: &mut AnalyticsParams,
    key: &str,
    value: &Value,
) -> Result<(), StudyError> {
    match key {
        "clusterEnabled" => {
            params.cluster_enabled = value
                .as_bool()
                .ok_or_else(|| invalid("clusterEnabled must be boolean"))?
        }
        "clusterGapMinutes" => {
            params.cluster_gap_minutes = value
                .as_i64()
                .ok_or_else(|| invalid("clusterGapMinutes must be integer"))?
        }
        "timeShiftMinutes" => {
            params.time_shift_minutes = value
                .as_i64()
                .ok_or_else(|| invalid("timeShiftMinutes must be integer"))?
        }
        "priceChangePct" => {
            params.price_change_pct = if value.is_null() {
                None
            } else {
                Some(
                    value
                        .as_f64()
                        .ok_or_else(|| invalid("priceChangePct must be number or null"))?,
                )
            }
        }
        _ => {
            return Err(invalid(format!(
                "unknown or fixed analytics search field {key}"
            )));
        }
    }
    validate_analytics(params)
}

pub fn validate_request(
    spec: &StudyRequest,
    fields: &BTreeMap<String, ParameterDescriptor>,
) -> Result<(), StudyError> {
    validate_request_mode(spec, fields, false)
}

pub(crate) fn validate_request_mode(
    spec: &StudyRequest,
    fields: &BTreeMap<String, ParameterDescriptor>,
    continuous: bool,
) -> Result<(), StudyError> {
    let module = numeric_parameters(&spec.algorithm_id).ok_or_else(|| invalid("unknown_algorithm"))?;
    let builtin = descriptors(&(module.fields)())?;
    validate_request_fields(spec, fields, &builtin, continuous, || {
        validate_spike_version(spec, module.decode)
    })
}

pub fn validate_registered_manual_request(spec: &StudyRequest, module: NumericParameters) -> Result<(), StudyError> {
    let builtin = descriptors(&(module.fields)())?;
    validate_request_fields(spec, &builtin, &builtin, false, || {
        validate_spike_version(spec, module.decode)
    })
}

fn validate_spike_version(spec: &StudyRequest, decode: ParameterDecoder) -> Result<(), StudyError> {
    let params = decode_spike_params(&spec.algorithm_params, decode)?;
    if spec.algorithm_version != params.algorithm_version() {
        return Err(invalid("algorithm_version_changed"));
    }
    Ok(())
}

/// Module-owned validation and frozen-input lookback, independent of any
/// concrete detector's parameter representation.
pub struct ManualParameterContract {
    pub algorithm_id: &'static str,
    pub algorithm_version: &'static str,
    pub fields: fn() -> Value,
    pub validate_candidate: fn(&ParamMap) -> Result<(), StudyError>,
    pub max_warmup_minutes: fn(&StudyRequest) -> Result<i64, StudyError>,
}

// Search domains use the descriptor key. Only the resolved object pointer is
// needed to rebuild a proposal from its baseline and checkpoint dimensions.
pub(crate) struct ManualFields {
    pub paths: BTreeMap<String, String>,
    numeric: BTreeMap<String, ParameterDescriptor>,
}

impl ManualFields {
    fn validate(&self, params: &ParamMap) -> Result<(), StudyError> {
        // Reconstruct the declared projection. Equality rejects undeclared
        // siblings, including empty objects, without walking unknown subtrees.
        let mut projection = serde_json::json!({});
        for (key, pointer) in &self.paths {
            let mut parts = pointer[1..].split('/').map(|s| s.replace("~1", "/").replace("~0", "~"));
            let mut name = parts.next().unwrap();
            let mut value = params.get(&name);
            let mut parent = &mut projection;
            for part in parts {
                parent = parent.as_object_mut().ok_or_else(|| invalid("overlapping field pointers"))?
                    .entry(name).or_insert_with(|| serde_json::json!({}));
                name = part;
                value = value.and_then(|v| v.as_object()?.get(&name));
            }
            let value = value.ok_or_else(|| invalid(format!("missing field {pointer}")))?;
            if let Some(field) = self.numeric.get(key) {
                validate_field(key, value, field)?;
            } else if !value.is_string() {
                return Err(invalid(format!("{key} must be a string")));
            }
            if parent.as_object_mut().ok_or_else(|| invalid("overlapping field pointers"))?
                .insert(name, value.clone()).is_some() {
                return Err(invalid("duplicate or overlapping field pointers"));
            }
        }
        let root = projection.as_object().unwrap();
        if root.len() != params.len() || params.iter().any(|(key, value)| root.get(key) != Some(value)) {
            return Err(invalid("unexpected module fields"));
        }
        Ok(())
    }

    pub fn canonical_params(&self, params: &ParamMap) -> Result<Value, StudyError> {
        let mut tree = serde_json::json!(params);
        for (key, field) in &self.numeric {
            if field.kind == ParameterKind::Decimal {
                let value = tree.pointer_mut(&self.paths[key]).ok_or_else(|| invalid("missing decimal"))?;
                *value = Value::String(normalized_decimal(value.as_str().ok_or_else(|| invalid("expected decimal"))?)?);
            }
        }
        tree.sort_all_objects();
        Ok(tree)
    }
}

impl ManualParameterContract {
    pub(crate) fn tree_fields(metadata: &Value) -> Result<Option<ManualFields>, StudyError> {
        let fields = metadata.as_array().ok_or_else(|| invalid("module metadata array"))?;
        if !fields.iter().any(|f| f.get("pointer").is_some() || f.get("static").is_some()) {
            return Ok(None);
        }
        let mut paths = BTreeMap::new();
        let mut numeric = BTreeMap::new();
        for field in fields {
            let key = field["key"].as_str().filter(|k| !k.is_empty()).ok_or_else(|| invalid("missing field key"))?;
            let path = match field.get("pointer") {
                None => format!("/{}", key.replace('~', "~0").replace('/', "~1")),
                Some(Value::String(p)) if p.starts_with('/') && p[1..].split('/').all(|s| !s.is_empty())
                    && p.split('~').skip(1).all(|s| s.starts_with('0') || s.starts_with('1')) => p.clone(),
                _ => return Err(invalid("invalid module field pointer")),
            };
            if paths.insert(key.to_owned(), path).is_some() { return Err(invalid("duplicate module field key")); }
            match field.get("static") {
                Some(Value::Bool(true)) if field["type"] == "string" => (),
                None | Some(Value::Bool(false)) => { numeric.insert(key.to_owned(), descriptor(field)?); }
                _ => return Err(invalid("invalid static field")),
            }
        }
        Ok(Some(ManualFields { paths, numeric }))
    }

    pub fn validate_params(&self, params: &ParamMap) -> Result<(), StudyError> {
        let metadata = (self.fields)();
        if let Some(tree) = Self::tree_fields(&metadata)? {
            tree.validate(params)?;
        } else {
            validate_module_fields(params, &descriptors(&metadata)?)?;
        }
        (self.validate_candidate)(params)
    }

    pub fn validate(&self, spec: &StudyRequest) -> Result<(), StudyError> {
        if spec.algorithm_id != self.algorithm_id {
            return Err(invalid("unknown_algorithm"));
        }
        let metadata = (self.fields)();
        if let Some(tree) = Self::tree_fields(&metadata)? {
            tree.validate(&spec.algorithm_params)?;
            if spec.algorithm_version != self.algorithm_version { return Err(invalid("algorithm_version_changed")); }
            (self.validate_candidate)(&spec.algorithm_params)?;
            validate_study_coordinates(spec, false)?;
            return validate_domains(spec, &tree.numeric, &tree.numeric);
        }
        let fields = descriptors(&metadata)?;
        validate_request_fields(spec, &fields, &fields, false, || {
            if spec.algorithm_version != self.algorithm_version {
                return Err(invalid("algorithm_version_changed"));
            }
            (self.validate_candidate)(&spec.algorithm_params)
        })
    }

    pub fn required_input_bounds(&self, spec: &StudyRequest) -> Result<InputBounds, StudyError> {
        self.validate(spec)?;
        input_bounds_with_warmup(spec, (self.max_warmup_minutes)(spec)?)
    }
}

fn validate_request_fields(
    spec: &StudyRequest,
    fields: &BTreeMap<String, ParameterDescriptor>,
    builtin: &BTreeMap<String, ParameterDescriptor>,
    continuous: bool,
    validate_baseline: impl FnOnce() -> Result<(), StudyError>,
) -> Result<(), StudyError> {
    validate_module_fields(&spec.algorithm_params, builtin)?;
    validate_baseline()?;
    validate_study_coordinates(spec, continuous)?;
    validate_search_fields(spec, fields, builtin)
}

pub(crate) fn validate_study_coordinates(spec: &StudyRequest, continuous: bool) -> Result<(), StudyError> {
    if spec.from_unix < 0
        || spec.to_unix > 253_402_300_740
        || spec.from_unix >= spec.to_unix
        || (!continuous && (spec.from_unix % 60 != 0 || spec.to_unix % 60 != 0))
    {
        return Err(invalid(
            "signal bounds must be increasing minute-aligned Unix seconds",
        ));
    }
    if spec.instruments.is_empty() || spec.instruments.len() > 10_000 {
        return Err(invalid("instruments must contain 1..10000 entries"));
    }
    let mut identities = BTreeSet::new();
    for instrument in &spec.instruments {
        if [
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        ]
        .iter()
        .any(|s| s.is_empty() || s.len() > 120 || s.chars().any(char::is_control))
            || !identities.insert(instrument)
        {
            return Err(invalid("invalid or duplicate instrument"));
        }
    }
    if !(1..=4096).contains(&spec.max_trials)
        || !(1..=86_400).contains(&spec.max_seconds)
        || !(1..=MAX_HORIZON_MINUTES).contains(&spec.horizon_minutes)
        || spec.min_closed_per_cell == 0
        || !spec.setup_maturity.is_finite()
        || !(0.0..=1.0).contains(&spec.setup_maturity)
        || (spec.setup_maturity * 10.0 - (spec.setup_maturity * 10.0).round()).abs() > 1e-9
    {
        return Err(invalid(
            "invalid budget, horizon, maturity or minClosedPerCell",
        ));
    }
    if !spec.min_setups_per_day.is_finite() || spec.min_setups_per_day < 0.0 {
        return Err(invalid("minSetupsPerDay must be finite and nonnegative"));
    }
    if !spec.min_forecast_expectancy.is_finite() || !(0.0..=100.0).contains(&spec.min_forecast_expectancy) {
        return Err(invalid("minForecastExpectancy must be finite and in 0..100 R"));
    }
    if let Some(recipe) = spec.forecast {
        recipe.validate_for_study().map_err(|error| invalid(error.to_string()))?;
    }
    for levels in [&spec.tp_levels, &spec.sl_levels] {
        if levels.is_empty() || levels.len() > 64 {
            return Err(invalid("TP/SL axes require 1..64 levels"));
        }
        let mut seen = BTreeSet::new();
        for level in levels {
            if !level.is_finite()
                || *level <= 0.0
                || *level > 100.0
                || !seen.insert(level.to_bits())
            {
                return Err(invalid(
                    "TP/SL levels must be unique finite numbers in (0,100]",
                ));
            }
        }
    }
    validate_analytics(&spec.analytics_params)
}

fn validate_search_fields(
    spec: &StudyRequest,
    fields: &BTreeMap<String, ParameterDescriptor>,
    builtin: &BTreeMap<String, ParameterDescriptor>,
) -> Result<(), StudyError> {
    for (key, value) in &spec.algorithm_params {
        let descriptor = fields
            .get(key)
            .ok_or_else(|| invalid(format!("missing descriptor for {key}")))?;
        if descriptor.kind != builtin[key].kind {
            return Err(invalid(format!("descriptor kind mismatch for {key}")));
        }
        validate_field(key, value, descriptor)?;
    }
    validate_domains(spec, fields, builtin)
}

fn validate_domains(spec: &StudyRequest, fields: &BTreeMap<String, ParameterDescriptor>,
    builtin: &BTreeMap<String, ParameterDescriptor>) -> Result<(), StudyError> {
    let mut total_values = 0usize;
    for (key, values) in &spec.algorithm_search {
        let field = fields
            .get(key)
            .filter(|_| builtin.contains_key(key))
            .ok_or_else(|| invalid(format!("unknown algorithm search field {key}")))?;
        if values.is_empty() || values.len() > 4096 {
            return Err(invalid("domains require 1..4096 values"));
        }
        total_values = total_values.saturating_add(values.len());
        for value in values {
            validate_field(key, value, field)?;
            validate_field(key, value, &builtin[key])?;
        }
    }
    validate_analytics_domains(spec, total_values)
}

pub(crate) fn validate_analytics_domains(spec: &StudyRequest, mut total_values: usize) -> Result<(), StudyError> {
    for (key, values) in &spec.analytics_search {
        if values.is_empty() || values.len() > 4096 {
            return Err(invalid("domains require 1..4096 values"));
        }
        total_values = total_values.saturating_add(values.len());
        for value in values {
            let mut params = spec.analytics_params.clone();
            analytics_with_value(&mut params, key, value)?;
        }
    }
    if total_values > 16_384 {
        return Err(invalid("total domain values exceed 16384"));
    }
    Ok(())
}

pub fn required_input_bounds(spec: &StudyRequest) -> Result<InputBounds, StudyError> {
    validate_request(spec, &default_parameter_descriptors(&spec.algorithm_id)?)?;
    input_bounds_inner(spec)
}

pub(crate) fn input_bounds_inner(spec: &StudyRequest) -> Result<InputBounds, StudyError> {
    input_bounds_with_warmup(spec, spike_max_warmup_minutes(spec)?)
}

pub(crate) fn spike_max_warmup_minutes(spec: &StudyRequest) -> Result<i64, StudyError> {
    let baseline = parse_params(&spec.algorithm_id, &spec.algorithm_params)?;
    let mut max_days = i64::from(baseline.baseline_long_days());
    // The module adapter is the only component interpreting its warmup field.
    if let Some(values) = spec.algorithm_search.get("baselineLongDays") {
        for value in values {
            max_days = max_days.max(
                value
                    .as_i64()
                    .ok_or_else(|| invalid("invalid baselineLongDays"))?,
            );
        }
    }
    max_days.checked_mul(1440).ok_or_else(|| invalid("input time bounds overflow"))
}

pub(crate) fn input_bounds_with_warmup(spec: &StudyRequest, max_warmup_minutes: i64) -> Result<InputBounds, StudyError> {
    if max_warmup_minutes < 0 {
        return Err(invalid("negative detector warmup"));
    }
    let mut max_shift = spec.analytics_params.time_shift_minutes;
    if let Some(values) = spec.analytics_search.get("timeShiftMinutes") {
        for value in values {
            max_shift = max_shift.max(
                value
                    .as_i64()
                    .ok_or_else(|| invalid("invalid timeShiftMinutes"))?,
            );
        }
    }
    let overflow = || invalid("input time bounds overflow");
    let candles_from_unix = spec.from_unix.checked_sub(60).ok_or_else(overflow)?;
    let detector_to_unix = spec.to_unix.checked_sub(60).ok_or_else(overflow)?;
    let detector_from_unix = candles_from_unix
        .checked_sub(max_warmup_minutes.checked_mul(60).ok_or_else(overflow)?)
        .ok_or_else(overflow)?;
    let candles_to_unix = detector_to_unix
        .checked_add(
            max_shift
                .checked_add(spec.horizon_minutes)
                .and_then(|v| v.checked_mul(60))
                .ok_or_else(overflow)?,
        )
        .ok_or_else(overflow)?;
    Ok(InputBounds {
        from_unix: detector_from_unix,
        to_unix: candles_to_unix,
        detector_from_unix,
        detector_to_unix,
        candles_from_unix,
        candles_to_unix,
        max_warmup_minutes,
        max_time_shift_minutes: max_shift,
    })
}

#[cfg(test)]
mod manual_contract_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn independent_module_sets_frozen_bounds_and_validates_candidates() {
        let module = ManualParameterContract {
            algorithm_id: "range-fixture",
            algorithm_version: "1",
            fields: || json!([{ "key": "lookback", "type": "integer", "min": 1, "max": 60 }]),
            validate_candidate: |params| {
                if params["lookback"].as_i64().unwrap() % 2 == 0 { Ok(()) }
                else { Err(invalid("fixture lookback must be even")) }
            },
            max_warmup_minutes: |spec| {
                Ok(std::iter::once(&spec.algorithm_params["lookback"])
                    .chain(spec.algorithm_search.get("lookback").into_iter().flatten())
                    .map(|value| value.as_i64().unwrap()).max().unwrap())
            },
        };
        let mut spec: StudyRequest = serde_json::from_value(json!({
            "algorithmId":"range-fixture", "algorithmVersion":"1",
            "algorithmParams":{"lookback":4}, "algorithmSearch":{"lookback":[8,12]},
            "analyticsParams":AnalyticsParams::default(),
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"FIXTURE"}],
            "fromUnix":1200, "toUnix":1800, "direction":"short", "seed":1,
        })).unwrap();
        assert!(numeric_parameters(&spec.algorithm_id).is_none());
        let bounds = module.required_input_bounds(&spec).unwrap();
        assert_eq!(bounds.max_warmup_minutes, 12);
        assert_eq!(bounds.detector_from_unix, 1200 - 60 - 12 * 60);
        for value in [7, 62] {
            assert!(module.validate_params(&BTreeMap::from([("lookback".into(), json!(value))])).is_err());
        }
        spec.algorithm_version = "2".into();
        assert!(matches!(module.required_input_bounds(&spec), Err(StudyError::InvalidRequest(reason)) if reason == "algorithm_version_changed"));
    }
}
