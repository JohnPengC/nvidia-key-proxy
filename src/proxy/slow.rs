//! Only active for configured primaries with a compatible fallback.
//! A single normal request tests recovery. No additional inference is sent.
use crate::SlowModel;
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

pub(super) struct Gate {
    pub rule: SlowModel,
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    streak: u32,
    until: Option<Instant>,
    testing: bool,
    generation: u64,
}

pub(super) struct Permit<'a> {
    gate: &'a Gate,
    generation: u64,
    trial: bool,
}

impl Gate {
    pub fn new(rule: SlowModel) -> Self {
        Self {
            rule,
            state: Default::default(),
        }
    }

    pub fn remaining(&self) -> u64 {
        let s = self.state.lock().unwrap();
        s.until
            .map(|t| {
                t.saturating_duration_since(Instant::now())
                    .as_secs_f64()
                    .ceil() as u64
            })
            .unwrap_or(0)
    }

    pub fn enter(&self) -> Option<Permit<'_>> {
        let mut s = self.state.lock().unwrap();
        if s.testing || s.until.is_some_and(|t| t > Instant::now()) {
            return None;
        }
        let trial = s.until.is_some();
        s.testing = trial;
        Some(Permit {
            gate: self,
            generation: s.generation,
            trial,
        })
    }
}

impl Permit<'_> {
    pub fn is_current(&self) -> bool {
        self.gate.state.lock().unwrap().generation == self.generation
    }

    pub fn is_slow(&self, elapsed: Duration) -> bool {
        elapsed >= Duration::from_secs(self.gate.rule.header_seconds.into())
    }

    pub fn observe(&self, elapsed: Duration, success: bool) {
        let rule = &self.gate.rule;
        let slow = self.is_slow(elapsed);
        // A short alias deadline alone says nothing about the shared model.
        if !success && !slow {
            return;
        }
        let mut s = self.gate.state.lock().unwrap();
        if s.generation != self.generation {
            return;
        }
        if slow {
            s.streak = s.streak.saturating_add(1);
            if self.trial || s.streak >= rule.consecutive {
                s.until = Some(Instant::now() + Duration::from_secs(rule.cooldown_seconds.into()));
                s.testing = false;
                s.generation += 1;
            }
        } else {
            s.streak = 0;
            if self.trial {
                s.until = None;
                s.testing = false;
                s.generation += 1;
            }
        }
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if self.trial {
            let mut s = self.gate.state.lock().unwrap();
            if s.generation == self.generation {
                s.testing = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_success_does_not_reopen_and_cancelled_trial_releases_slot() {
        let g = Gate::new(SlowModel {
            header_seconds: 5,
            consecutive: 2,
            cooldown_seconds: 60,
        });
        let late = g.enter().unwrap();
        g.enter().unwrap().observe(Duration::from_secs(1), false);
        g.enter().unwrap().observe(Duration::from_secs(6), true);
        assert_eq!(g.remaining(), 0);
        g.enter().unwrap().observe(Duration::from_secs(5), false);
        late.observe(Duration::ZERO, true);
        assert!(g.enter().is_none());
        assert!(!late.is_current());
        g.state.lock().unwrap().until = Some(Instant::now());
        let trial = g.enter().unwrap();
        assert!(g.enter().is_none());
        drop(trial);
        g.enter().unwrap().observe(Duration::from_secs(2), true);
        let _a = g.enter().unwrap();
        assert!(g.enter().is_some());
    }
}
