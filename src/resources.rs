//! Shared admission counters. Leases release capacity on every exit path.
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub fn positive(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(s) => s
            .parse()
            .ok()
            .filter(|n| *n > 0)
            .unwrap_or_else(|| panic!("{name} must be a positive integer")),
        Err(std::env::VarError::NotPresent) => default,
        Err(_) => panic!("{name} must contain valid text"),
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub max_connections: usize,
    pub max_account_connections: usize,
    pub max_subscriptions: usize,
    pub max_account_subscriptions: usize,
    pub max_total_pending_bytes: usize,
    pub max_total_input_bytes: usize,
    pub max_payload: usize,
    pub max_control_line: usize,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            max_connections: 65_536,
            max_account_connections: 65_536,
            max_subscriptions: 65_536,
            max_account_subscriptions: 1_000_000,
            max_total_pending_bytes: 1024 * 1024 * 1024,
            max_total_input_bytes: 256 * 1024 * 1024,
            max_payload: 1024 * 1024,
            max_control_line: 4096,
        }
    }
}
impl Settings {
    pub fn from_env() -> Self {
        Self::default().with_env()
    }
    pub fn with_env(mut self) -> Self {
        macro_rules! env {
            ($field:ident, $name:literal) => {
                self.$field = positive($name, self.$field);
            };
        }
        env!(max_connections, "WISP_MAX_CONNECTIONS");
        env!(max_account_connections, "WISP_MAX_ACCOUNT_CONNECTIONS");
        env!(max_subscriptions, "WISP_MAX_SUBSCRIPTIONS");
        env!(max_account_subscriptions, "WISP_MAX_ACCOUNT_SUBSCRIPTIONS");
        env!(max_total_pending_bytes, "WISP_MAX_TOTAL_PENDING_BYTES");
        env!(max_total_input_bytes, "WISP_MAX_TOTAL_INPUT_BYTES");
        env!(max_payload, "WISP_MAX_PAYLOAD");
        env!(max_control_line, "WISP_MAX_CONTROL_LINE");
        self
    }
}
#[derive(Debug)]
pub struct Budget {
    pub max: usize,
    pub used: AtomicUsize,
}
impl Budget {
    pub fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            max,
            used: AtomicUsize::new(0),
        })
    }
    pub fn reserve(&self, amount: usize) -> bool {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                (amount <= self.max.saturating_sub(used)).then(|| used + amount)
            })
            .is_ok()
    }
    pub fn release(&self, amount: usize) {
        self.used.fetch_sub(amount, Ordering::AcqRel);
    }
    pub fn lease(self: &Arc<Self>, amount: usize) -> Option<Lease> {
        self.reserve(amount).then(|| Lease {
            budget: self.clone(),
            amount,
        })
    }
}
#[derive(Debug)]
pub struct Lease {
    budget: Arc<Budget>,
    amount: usize,
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.budget.release(self.amount);
    }
}

#[derive(Debug)]
pub struct Resources {
    pub settings: Settings,
    pub metrics: Arc<crate::metrics::Metrics>,
    pub connections: Arc<Budget>,
    pub pending: Arc<Budget>,
    pub input: Arc<Budget>,
    pub subscriptions: AtomicUsize,
    accounts: Mutex<HashMap<String, Arc<Budget>>>,
}
impl Resources {
    pub fn new(settings: Settings) -> Arc<Self> {
        Arc::new(Self {
            settings,
            metrics: Arc::new(crate::metrics::Metrics::default()),
            connections: Budget::new(settings.max_connections),
            pending: Budget::new(settings.max_total_pending_bytes),
            input: Budget::new(settings.max_total_input_bytes),
            subscriptions: AtomicUsize::new(0),
            accounts: Mutex::new(HashMap::new()),
        })
    }
    pub fn account(&self, name: &str) -> Option<Lease> {
        self.accounts
            .lock()
            .unwrap()
            .entry(name.into())
            .or_insert_with(|| Budget::new(self.settings.max_account_connections))
            .lease(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_reservations_respect_limit_and_release() {
        let budget = Budget::new(10);
        let leases = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..32 {
                let b = budget.clone();
                let leases = &leases;
                scope.spawn(move || {
                    if let Some(lease) = b.lease(1) {
                        leases.lock().unwrap().push(lease);
                    }
                });
            }
        });
        assert_eq!(budget.used.load(Ordering::Relaxed), 10);
        leases.lock().unwrap().clear();
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        assert!(!budget.reserve(usize::MAX));
    }
}
