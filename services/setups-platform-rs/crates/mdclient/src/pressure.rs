use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
pub struct FreshPressure(Arc<Mutex<Option<Sample>>>);

struct Sample {
    started: Instant,
    overloaded: Option<bool>,
}

pub(super) fn parse(headers: &reqwest::header::HeaderMap) -> Option<bool> {
    let mut values = headers.get_all("x-fresh-pressure").iter();
    match (values.next()?.as_bytes(), values.next()) {
        (b"0", None) => Some(false),
        (b"1", None) => Some(true),
        _ => None,
    }
}

impl FreshPressure {
    /// Unknown is not evidence that the collector has spare capacity.
    pub fn overloaded(&self) -> Option<bool> {
        self.at(Instant::now())
    }

    fn at(&self, now: Instant) -> Option<bool> {
        let latest = self.0.lock().expect("fresh pressure poisoned");
        let sample = latest.as_ref()?;
        sample.overloaded.filter(|_| now.saturating_duration_since(sample.started) < TTL)
    }

    pub(super) fn record(&self, started: Instant, overloaded: Option<bool>) {
        let mut latest = self.0.lock().expect("fresh pressure poisoned");
        // Keep the watermark even for missing or malformed headers.
        if latest.as_ref().is_none_or(|old| started > old.started) {
            *latest = Some(Sample { started, overloaded });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expires_from_request_start_and_rejects_late_updates() {
        let pressure = FreshPressure::default();
        let now = Instant::now();
        pressure.record(now, Some(true));
        pressure.record(now - Duration::from_millis(1), Some(false));
        assert_eq!(pressure.at(now), Some(true));
        assert_eq!(pressure.at(now + TTL), None);
        pressure.record(now + TTL, None);
        pressure.record(now + Duration::from_secs(9), Some(false));
        assert_eq!(pressure.at(now + TTL), None);
    }

    #[test]
    fn ambiguous_header_is_unknown() {
        let mut headers = reqwest::header::HeaderMap::new();
        assert_eq!(parse(&headers), None);
        headers.insert("x-fresh-pressure", "true".parse().unwrap());
        assert_eq!(parse(&headers), None);
        headers.insert("x-fresh-pressure", "0".parse().unwrap());
        headers.append("x-fresh-pressure", "1".parse().unwrap());
        assert_eq!(parse(&headers), None);
    }
}
