//! Atomically charge optional process and account limits after a key token is available.
use crate::Config;
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

struct Bucket {
    burst: f64,
    qps: f64,
    available: f64,
    last: Instant,
    blocked_until: Option<Instant>,
}
impl Bucket {
    fn new(qps: f64, burst: u32) -> Self {
        Self {
            burst: burst.into(),
            available: burst.into(),
            qps,
            last: Instant::now(),
            blocked_until: None,
        }
    }
    fn wait(&mut self, now: Instant) -> Option<Duration> {
        if let Some(left) = self
            .blocked_until
            .and_then(|until| until.checked_duration_since(now))
        {
            return Some(left);
        }
        self.available = (self.available
            + now.saturating_duration_since(self.last).as_secs_f64() * self.qps)
            .min(self.burst);
        self.last = now;
        (self.available < 1.).then(|| {
            Duration::try_from_secs_f64((1. - self.available) / self.qps).unwrap_or(Duration::MAX)
        })
    }
}
#[derive(Debug, Clone, Copy)]
pub(crate) enum Wait {
    Key(Duration),
    Group(Duration),
    Total(Duration),
}
impl Wait {
    pub fn duration(self) -> Duration {
        match self {
            Self::Key(d) | Self::Group(d) | Self::Total(d) => d,
        }
    }
}

pub(crate) struct Quotas {
    total: Option<Bucket>,
    groups: Vec<Bucket>,
    members: HashMap<String, usize>,
}
impl Quotas {
    pub fn new(c: &Config) -> Option<Mutex<Self>> {
        let rate = &c.rate_limiter;
        if rate.qps_total == 0. && rate.groups.is_empty() {
            return None;
        }
        let mut quotas = Self {
            total: (rate.qps_total > 0.)
                .then(|| Bucket::new(rate.qps_total, rate.burst_total as u32)),
            groups: rate
                .groups
                .values()
                .map(|g| Bucket::new(g.qps, g.burst))
                .collect(),
            members: Default::default(),
        };
        quotas.bind(c, &c.keys);
        Some(Mutex::new(quotas))
    }
    // Group definitions are restart-only. Only the key occupying each position can change.
    pub fn bind(&mut self, c: &Config, keys: &[String]) {
        self.members.clear();
        for (i, g) in c.rate_limiter.groups.values().enumerate() {
            for &index in &g.key_indices {
                if let Some(key) = keys.get(index.wrapping_sub(1)) {
                    self.members.insert(key.clone(), i);
                }
            }
        }
    }
    // Keep the deadline on the group across a key replacement, even if the
    // request is cancelled while the individual keys are being marked.
    pub fn cool_group(&mut self, key: &str, delay: Duration) -> Vec<String> {
        if let Some(&i) = self.members.get(key) {
            let b = &mut self.groups[i];
            let now = Instant::now();
            let until = now
                .checked_add(delay)
                .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 86400));
            b.blocked_until = Some(b.blocked_until.map_or(until, |old| old.max(until)));
        }
        match self.members.get(key) {
            Some(group) => self
                .members
                .iter()
                .filter(|(_, g)| *g == group)
                .map(|(k, _)| k.clone())
                .collect(),
            None => vec![key.to_owned()],
        }
    }
    pub fn charge(&mut self, key: &str, now: Instant) -> Result<(), Wait> {
        let group = self.members.get(key).copied();
        if let Some(d) = self.total.as_mut().and_then(|b| b.wait(now)) {
            return Err(Wait::Total(d));
        }
        if let Some(i) = group {
            if let Some(d) = self.groups[i].wait(now) {
                return Err(Wait::Group(d));
            }
            self.groups[i].available -= 1.;
        }
        if let Some(b) = &mut self.total {
            b.available -= 1.;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn group_rejection_is_free_and_total_refills_on_clock() {
        let c:Config=toml::from_str("keys=['first-local','second-local']\n[rate_limiter]\nqps_total=2\nburst_total=2\n[rate_limiter.groups.one]\nkey_indices=[1]\nqps=1\nburst=1").unwrap();
        let mut quotas = Quotas::new(&c).unwrap().into_inner().unwrap();
        let now = Instant::now();
        quotas.charge(&c.keys[0], now).unwrap();
        assert!(matches!(
            quotas.charge(&c.keys[0], now),
            Err(Wait::Group(_))
        ));
        quotas.charge(&c.keys[1], now).unwrap();
        assert!(matches!(
            quotas.charge(&c.keys[1], now + Duration::from_millis(499)),
            Err(Wait::Total(_))
        ));
        quotas
            .charge(&c.keys[1], now + Duration::from_millis(500))
            .unwrap();
        quotas
            .charge(&c.keys[0], now + Duration::from_secs(1))
            .unwrap();
    }
}
