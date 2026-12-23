use setups_db::admission::ReplayAdmissionLimits;

const MANUAL_RESISTANCE_TRIAL_STEPS_ENV: &str = "OPTIMIZATION_MANUAL_RESISTANCE_MAX_CORE_STEPS_PER_TRIAL";
const MANUAL_RESISTANCE_COMMITTED_STEPS_ENV: &str = "OPTIMIZATION_MANUAL_RESISTANCE_MAX_COMMITTED_CORE_STEPS";
const MAX_MANUAL_RESISTANCE_TRIAL_STEPS: u64 = 300_000_000;
const MAX_MANUAL_RESISTANCE_COMMITTED_STEPS: u64 = 2_700_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlatformConfig {
    pub database_url: String,
    pub api_keys: Vec<String>,
    pub market_data_url: String,
    pub market_data_api_key: String,
    pub market_data_database_url: Option<String>,
    pub port: u16,
    pub host: String,
    pub log_level: String,
    pub backup_dir: String,
    pub backup_max_upload_bytes: i64,
    pub market_backup_max_upload_bytes: i64,
    pub backup_script: String,
    pub replay_limits: ReplayAdmissionLimits,
    pub replay_workers: usize,
    pub optimization: OptimizationConfig,
    pub resources: crate::resources::RuntimeResources,
}

const MANUAL_RESISTANCE_MATRIX_UPDATES: u64 = 8_200_000;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OptimizationConfig {
    pub cpu_threads: usize,
    pub batch_size: usize,
    pub max_snapshot_bytes: usize,
    pub max_working_bytes: usize,
    pub max_setups_per_candidate: usize,
    pub max_instruments: usize,
    pub max_request_bytes: usize,
    pub max_domain_values: usize,
    #[serde(default)]
    pub manual: setups_db::optimization::manual::Limits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manual_resistance_max_core_steps_per_trial: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manual_resistance_max_committed_core_steps: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manual_resistance_max_matrix_updates: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manual_resistance_wave: Option<(usize, usize)>,
}

impl Default for OptimizationConfig {
    fn default() -> Self {
        let available = std::thread::available_parallelism().map_or(2, usize::from);
        let cpu_threads = available.saturating_sub(1).clamp(1, 4);
        Self {
            cpu_threads,
            batch_size: cpu_threads * 2,
            max_snapshot_bytes: 8 * 1024 * 1024 * 1024,
            max_working_bytes: 256 * 1024 * 1024,
            max_setups_per_candidate: 100_000,
            max_instruments: 1000,
            max_request_bytes: 256 * 1024,
            max_domain_values: 4096,
            manual: Default::default(),
            manual_resistance_max_core_steps_per_trial: None,
            manual_resistance_max_committed_core_steps: None,
            manual_resistance_max_matrix_updates: Some(MANUAL_RESISTANCE_MATRIX_UPDATES),
            manual_resistance_wave: None,
        }
    }
}

impl OptimizationConfig {
    fn from_lookup(get: &mut dyn FnMut(&str) -> Option<String>) -> Result<Self, String> {
        let defaults = Self::default();
        // Compose auto preserves the existing non-SHORT defaults. The dispatcher
        // grants actual resources per wave; these are only upper bounds.
        let cpu = get("OPTIMIZATION_CPU_THREADS");
        let memory = get("OPTIMIZATION_MAX_WORKING_BYTES");
        let auto_cpu = cpu.as_deref() == Some("auto");
        let auto_memory = memory.as_deref() == Some("auto");
        let mut lookup = |key: &str| match key {
            "OPTIMIZATION_CPU_THREADS" if auto_cpu => Some("2".into()),
            "OPTIMIZATION_CPU_THREADS" => cpu.clone(),
            "OPTIMIZATION_MAX_WORKING_BYTES" if auto_memory => None,
            "OPTIMIZATION_MAX_WORKING_BYTES" => memory.clone(),
            _ => get(key),
        };
        let get = &mut lookup;
        let mut bounded = |key, fallback: usize, max: usize| -> Result<usize, String> {
            let value = positive_integer(get, key, fallback as i64)?;
            if value > max as i64 {
                return Err(format!("{key} must be at most {max}"));
            }
            Ok(value as usize)
        };
        let mut config = Self {
            cpu_threads: bounded("OPTIMIZATION_CPU_THREADS", defaults.cpu_threads, 64)?,
            batch_size: bounded("OPTIMIZATION_BATCH_SIZE", defaults.batch_size, 64)?,
            max_snapshot_bytes: bounded(
                "OPTIMIZATION_MAX_SNAPSHOT_BYTES",
                defaults.max_snapshot_bytes,
                64 * 1024 * 1024 * 1024,
            )?,
            max_working_bytes: bounded(
                "OPTIMIZATION_MAX_WORKING_BYTES",
                defaults.max_working_bytes,
                4 * 1024 * 1024 * 1024,
            )?,
            max_setups_per_candidate: bounded(
                "OPTIMIZATION_MAX_SETUPS_PER_CANDIDATE",
                defaults.max_setups_per_candidate,
                1_000_000,
            )?,
            max_instruments: bounded(
                "OPTIMIZATION_MAX_INSTRUMENTS",
                defaults.max_instruments,
                10_000,
            )?,
            max_request_bytes: bounded(
                "OPTIMIZATION_MAX_REQUEST_BYTES",
                defaults.max_request_bytes,
                256 * 1024,
            )?,
            max_domain_values: bounded(
                "OPTIMIZATION_MAX_DOMAIN_VALUES",
                defaults.max_domain_values,
                4096,
            )?,
            manual: setups_db::optimization::manual::Limits {
                max_pending: bounded("OPTIMIZATION_MANUAL_MAX_PENDING",64,64)? as i64,
                max_spec_bytes: bounded("OPTIMIZATION_MANUAL_MAX_SPEC_BYTES",8*1024*1024,8*1024*1024)? as i64,
                max_checkpoint_bytes: bounded("OPTIMIZATION_MANUAL_MAX_CHECKPOINT_BYTES",16*1024*1024,16*1024*1024)? as i64,
                max_runtime_bytes: bounded("OPTIMIZATION_MANUAL_MAX_RUNTIME_BYTES",defaults.manual.max_runtime_bytes as usize,setups_db::optimization::manual::MAX_RUNTIME_BYTES as usize)? as i64,
                max_database_bytes: positive_integer(get,"OPTIMIZATION_MANUAL_MAX_DATABASE_BYTES",48*1024*1024*1024)?,
            },
            manual_resistance_max_core_steps_per_trial: optional_u64(get, MANUAL_RESISTANCE_TRIAL_STEPS_ENV)?,
            manual_resistance_max_committed_core_steps: optional_u64(get, MANUAL_RESISTANCE_COMMITTED_STEPS_ENV)?,
            manual_resistance_max_matrix_updates: defaults.manual_resistance_max_matrix_updates,
            manual_resistance_wave: None,
        };
        if auto_cpu || auto_memory {
            config.manual_resistance_wave = Some((
                if auto_cpu { 8 } else { config.cpu_threads },
                if auto_memory { 512 << 20 } else { config.max_working_bytes },
            ));
        }
        if !config.manual.validate() {return Err("invalid manual execution storage limits".into());}
        config.validate_manual_resistance_limits()?;
        Ok(config)
    }

    pub fn study_limits(&self) -> setups_optimizer::StudyLimits {
        setups_optimizer::StudyLimits {
            cpu_threads: self.cpu_threads,
            batch_size: self.batch_size,
            max_snapshot_bytes: self.max_snapshot_bytes,
            max_working_bytes: self.max_working_bytes,
            max_setups_per_candidate: self.max_setups_per_candidate,
            max_domain_values: self.max_domain_values,
        }
    }

    pub(crate) fn manual_resistance_limits(&self) -> setups_optimizer::ResistanceStudyLimits {
        let mut limits = setups_optimizer::ResistanceStudyLimits::default();
        // The server's configured snapshot budget owns native manual admission.
        limits.research.detector.max_input_bytes = self.max_snapshot_bytes;
        // Pins written before the matrix budget was explicit retain their original cap.
        limits.research.max_matrix_updates = self.manual_resistance_max_matrix_updates.unwrap_or(1_000_000);
        if let Some(steps) = self.manual_resistance_max_core_steps_per_trial {
            limits.research.detector.max_core_steps = steps;
        }
        if let Some(steps) = self.manual_resistance_max_committed_core_steps {
            limits.max_committed_core_steps = steps;
        }
        limits
    }

    pub(crate) fn validate_manual_resistance_limits(&self) -> Result<(), String> {
        if let Some((threads, bytes)) = self.manual_resistance_wave
            && (!(1..=64).contains(&threads) || !(1..=4usize << 30).contains(&bytes))
        {
            return Err("invalid manual SHORT wave limits".into());
        }
        let limits = self.manual_resistance_limits();
        if !(1..=MANUAL_RESISTANCE_MATRIX_UPDATES).contains(&limits.research.max_matrix_updates) {
            return Err("invalid manual resistance matrix update limit".into());
        }
        let trial = limits.research.detector.max_core_steps;
        let committed = limits.max_committed_core_steps;
        for (key, value, max) in [
            (MANUAL_RESISTANCE_TRIAL_STEPS_ENV, trial, MAX_MANUAL_RESISTANCE_TRIAL_STEPS),
            (MANUAL_RESISTANCE_COMMITTED_STEPS_ENV, committed, MAX_MANUAL_RESISTANCE_COMMITTED_STEPS),
        ] {
            if !(1..=max).contains(&value) {
                return Err(format!("{key} must be in 1..={max}"));
            }
        }
        if committed < trial {
            return Err(format!("{MANUAL_RESISTANCE_COMMITTED_STEPS_ENV} must be at least {MANUAL_RESISTANCE_TRIAL_STEPS_ENV} (effective limits)"));
        }
        Ok(())
    }
}

fn optional_u64(get: &mut dyn FnMut(&str) -> Option<String>, key: &str) -> Result<Option<u64>, String> {
    match get(key).as_deref() {
        // Compose forwards an empty string when the optional setting is unset.
        None | Some("") => Ok(None),
        Some(text) => text.parse().map(Some).map_err(|_| format!("{key} must be an unsigned integer")),
    }
}

fn required(get: &mut dyn FnMut(&str) -> Option<String>, key: &str) -> Result<String, String> {
    let value = get(key);
    match value {
        Some(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(format!("Missing required environment variable: {key}")),
    }
}

fn positive_integer(
    get: &mut dyn FnMut(&str) -> Option<String>,
    key: &str,
    fallback: i64,
) -> Result<i64, String> {
    let raw = get(key);
    let value = match raw {
        Some(text) => text
            .parse::<i64>()
            .map_err(|_| format!("{key} must be a positive safe integer"))?,
        None => fallback,
    };
    if value < 1 {
        return Err(format!("{key} must be a positive safe integer"));
    }
    Ok(value)
}

impl PlatformConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup(mut get: impl FnMut(&str) -> Option<String>) -> Result<Self, String> {
        let database_url = required(&mut get, "DATABASE_URL")?;
        let api_keys = get("API_KEYS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_string)
            .collect();
        let market_data_url = required(&mut get, "MARKET_DATA_URL")?;
        let market_data_api_key = required(&mut get, "MARKET_DATA_API_KEY")?;
        let port = match get("PORT") {
            Some(text) if !text.trim().is_empty() => text
                .trim()
                .parse::<u16>()
                .map_err(|_| "PORT must be a positive safe integer".to_string())?,
            _ => 8082,
        };
        let host = get("HOST").unwrap_or_else(|| "127.0.0.1".to_string());
        let log_level = get("LOG_LEVEL").unwrap_or_else(|| "info".to_string());
        let backup_dir = get("BACKUP_DIR").unwrap_or_else(|| "./backups".to_string());
        let backup_script = get("BACKUP_SCRIPT_PATH")
            .unwrap_or_else(|| "./scripts/postgres-backup.mjs".to_string());
        let backup_max_upload_bytes =
            positive_integer(&mut get, "BACKUP_MAX_UPLOAD_BYTES", 60 * 1024 * 1024 * 1024)?;
        let market_backup_max_upload_bytes = positive_integer(
            &mut get,
            "MARKET_DATA_BACKUP_MAX_UPLOAD_BYTES",
            120 * 1024 * 1024 * 1024,
        )?;
        let defaults = ReplayAdmissionLimits::default();
        let replay_limits = ReplayAdmissionLimits {
            max_pending_runs: positive_integer(
                &mut get,
                "REPLAY_MAX_PENDING_RUNS",
                defaults.max_pending_runs,
            )?,
            max_work_minutes: positive_integer(
                &mut get,
                "REPLAY_MAX_WORK_MINUTES",
                defaults.max_work_minutes,
            )?,
            max_database_bytes: positive_integer(
                &mut get,
                "REPLAY_MAX_DATABASE_BYTES",
                defaults.max_database_bytes,
            )?,
            estimated_bytes_per_work_minute: positive_integer(
                &mut get,
                "REPLAY_ESTIMATED_BYTES_PER_MINUTE",
                defaults.estimated_bytes_per_work_minute,
            )?,
        };
        let replay_workers = match get("REPLAY_WORKERS") {
            Some(text) if !text.trim().is_empty() => text
                .trim()
                .parse::<usize>()
                .map_err(|_| "REPLAY_WORKERS must be a non-negative integer".to_string())?,
            _ => 2,
        };
        let optimization = OptimizationConfig::from_lookup(&mut get)?;
        let resources = crate::resources::RuntimeResources::from_lookup(&mut get)?;
        Ok(PlatformConfig {
            database_url,
            api_keys,
            market_data_url,
            market_data_api_key,
            market_data_database_url: get("MARKET_DATA_DATABASE_URL").filter(|value| !value.trim().is_empty()),
            port,
            host,
            log_level,
            backup_dir,
            backup_max_upload_bytes,
            market_backup_max_upload_bytes,
            backup_script,
            replay_limits,
            replay_workers,
            optimization,
            resources,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl FnMut(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        move |key| map.get(key).cloned()
    }

    const BASE: &[(&str, &str)] = &[
        ("DATABASE_URL", "postgres://localhost/signals"),
        ("MARKET_DATA_URL", "http://localhost:8081"),
        ("MARKET_DATA_API_KEY", "secret"),
    ];

    #[test]
    fn missing_required_variable_reports_ts_message() {
        let error = PlatformConfig::from_lookup(env(&[])).expect_err("config required");
        assert_eq!(error, "Missing required environment variable: DATABASE_URL");
    }

    #[test]
    fn defaults_match_ts() {
        let config = PlatformConfig::from_lookup(env(BASE)).expect("config loads");
        assert_eq!(config.port, 8082);
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.log_level, "info");
        assert_eq!(config.backup_dir, "./backups");
        assert_eq!(config.backup_max_upload_bytes, 60 * 1024 * 1024 * 1024);
        assert_eq!(
            config.market_backup_max_upload_bytes,
            120 * 1024 * 1024 * 1024
        );
        assert!(config.api_keys.is_empty());
        assert_eq!(config.replay_limits, ReplayAdmissionLimits::default());
        assert_eq!(config.replay_workers, 2);
    }

    #[test]
    fn api_keys_split_trim_and_filter() {
        let config = PlatformConfig::from_lookup(env(&[
            ("DATABASE_URL", "postgres://x"),
            ("MARKET_DATA_URL", "http://x"),
            ("MARKET_DATA_API_KEY", "k"),
            ("API_KEYS", " one , two ,,  "),
        ]))
        .expect("config loads");
        assert_eq!(config.api_keys, vec!["one".to_string(), "two".to_string()]);
    }

    #[test]
    fn positive_integer_rejects_invalid_values() {
        let error = PlatformConfig::from_lookup(env(&[
            ("DATABASE_URL", "postgres://x"),
            ("MARKET_DATA_URL", "http://x"),
            ("MARKET_DATA_API_KEY", "k"),
            ("REPLAY_MAX_PENDING_RUNS", "0"),
        ]))
        .expect_err("zero rejected");
        assert_eq!(
            error,
            "REPLAY_MAX_PENDING_RUNS must be a positive safe integer"
        );
    }

    #[test]
    fn manual_wave_auto_keeps_other_limits_and_explicit_caps() {
        for (cpu, memory, expected) in [
            ("auto", "auto", Some((8, 512 << 20))),
            ("1", "auto", Some((1, 512 << 20))),
            ("auto", "134217728", Some((8, 128 << 20))),
            ("2", "268435456", None),
        ] {
            let mut values = BASE.to_vec();
            values.extend([("OPTIMIZATION_CPU_THREADS", cpu), ("OPTIMIZATION_MAX_WORKING_BYTES", memory), ("OPTIMIZATION_BATCH_SIZE", "4")]);
            let config = PlatformConfig::from_lookup(env(&values)).unwrap().optimization;
            assert_eq!(config.manual_resistance_wave, expected);
            assert_eq!(config.batch_size, 4);
            assert_eq!(config.cpu_threads, if cpu == "1" { 1 } else { 2 });
            assert_eq!(config.max_working_bytes, if memory == "134217728" { 128 << 20 } else { 256 << 20 });
            let pin = serde_json::to_value(&config).unwrap();
            assert_eq!(pin.get("manual_resistance_wave").is_some(), expected.is_some());
            assert_eq!(serde_json::from_value::<OptimizationConfig>(pin).unwrap(), config);
        }
    }

    #[test]
    fn optimization_limits_are_portable_explicit_and_bounded() {
        let defaults = PlatformConfig::from_lookup(env(BASE)).unwrap().optimization;
        assert_eq!(defaults.max_snapshot_bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(defaults.manual.max_runtime_bytes, 16 * 1024 * 1024 * 1024);
        assert!((1..=4).contains(&defaults.cpu_threads));
        for (key, value) in [
            ("OPTIMIZATION_CPU_THREADS", "0"),
            ("OPTIMIZATION_CPU_THREADS", "65"),
            ("OPTIMIZATION_MAX_SNAPSHOT_BYTES", "0"),
            ("OPTIMIZATION_MAX_SNAPSHOT_BYTES", "68719476737"),
            ("OPTIMIZATION_MANUAL_MAX_RUNTIME_BYTES", "68719476737"),
            ("OPTIMIZATION_MAX_REQUEST_BYTES", "262145"),
            ("OPTIMIZATION_BATCH_SIZE", "65"),
        ] {
            let mut values = BASE.to_vec();
            values.push((key, value));
            assert!(
                PlatformConfig::from_lookup(env(&values)).is_err(),
                "{key}={value}"
            );
        }
        let mut values = BASE.to_vec();
        values.extend([
            ("OPTIMIZATION_CPU_THREADS", "1"),
            ("OPTIMIZATION_MAX_SNAPSHOT_BYTES", "1048576"),
        ]);
        let config = PlatformConfig::from_lookup(env(&values))
            .unwrap()
            .optimization;
        assert_eq!(config.cpu_threads, 1);
        assert_eq!(config.max_snapshot_bytes, 1048576);
    }

    #[test]
    fn manual_snapshot_and_storage_budgets_can_cover_full_short_history() {
        let mut values = BASE.to_vec();
        values.extend([
            ("OPTIMIZATION_MAX_SNAPSHOT_BYTES", "42949672960"),
            ("OPTIMIZATION_MANUAL_MAX_RUNTIME_BYTES", "42949672960"),
        ]);
        let config = PlatformConfig::from_lookup(env(&values)).unwrap().optimization;
        assert_eq!(config.manual_resistance_limits().research.detector.max_input_bytes, 40 * 1024 * 1024 * 1024);
        assert_eq!(config.manual.max_runtime_bytes, 40 * 1024 * 1024 * 1024);
        assert!(config.manual.validate());

        values.push(("OPTIMIZATION_MANUAL_MAX_DATABASE_BYTES", "42949672960"));
        assert!(PlatformConfig::from_lookup(env(&values)).is_err());
    }

    #[test]
    fn manual_resistance_core_steps_are_optional_and_bounded() {
        let parse = |overrides: &[(&str, &str)]| {
            let mut values = BASE.to_vec();
            values.extend_from_slice(overrides);
            OptimizationConfig::from_lookup(&mut env(&values))
        };
        let trial = MANUAL_RESISTANCE_TRIAL_STEPS_ENV;
        let committed = MANUAL_RESISTANCE_COMMITTED_STEPS_ENV;
        let unset = parse(&[]).unwrap();
        let empty = parse(&[(trial, ""), (committed, "")]).unwrap();
        assert_eq!(unset, empty);
        let pin = serde_json::to_value(empty).unwrap();
        assert!(pin.get("manual_resistance_max_core_steps_per_trial").is_none());
        assert!(pin.get("manual_resistance_max_committed_core_steps").is_none());
        let defaults = unset.manual_resistance_limits();
        assert_eq!(pin["manual_resistance_max_matrix_updates"], 8_200_000);
        assert_eq!(defaults.research.max_matrix_updates, 8_200_000);
        assert_eq!(defaults.research.detector.max_core_steps, 5_000_000);
        assert_eq!(defaults.max_committed_core_steps, 100_000_000);

        let configured = parse(&[(trial, "300000000"), (committed, "2700000000")]).unwrap();
        let limits = configured.manual_resistance_limits();
        assert_eq!(limits.research.detector.max_core_steps, 300_000_000);
        assert_eq!(limits.max_committed_core_steps, 2_700_000_000);
        assert_eq!(parse(&[(trial, "100000000")]).unwrap().manual_resistance_limits().max_committed_core_steps, 100_000_000);
        assert_eq!(parse(&[(committed, "5000000")]).unwrap().manual_resistance_limits().research.detector.max_core_steps, 5_000_000);

        for key in [trial, committed] {
            for value in ["0", "-1", "1.5", " ", "18446744073709551616"] {
                assert!(parse(&[(key, value)]).unwrap_err().contains(key), "{key}={value}");
            }
        }
        for (key, value) in [(trial, "300000001"), (committed, "2700000001"), (trial, "100000001"), (committed, "4999999")] {
            assert!(parse(&[(key, value)]).is_err(), "{key}={value}");
        }
        assert!(parse(&[(trial, "300000000"), (committed, "299999999")]).is_err());
    }
}
