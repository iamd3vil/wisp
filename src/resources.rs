//! Shared admission counters. Leases release capacity on every exit path.
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
    pub fn borrow_lease(&self, amount: usize) -> Option<BorrowedLease<'_>> {
        self.reserve(amount).then(|| BorrowedLease {
            budget: self,
            amount,
        })
    }
    pub fn lease(self: &Arc<Self>, amount: usize) -> Option<Lease> {
        self.reserve(amount).then(|| Lease {
            budget: self.clone(),
            amount,
        })
    }
}
/// Scoped reservations do not need to increment the budget's Arc refcount.
/// Dropping the future still releases admission before its borrowed owner dies.
pub struct BorrowedLease<'a> {
    budget: &'a Budget,
    amount: usize,
}
impl Drop for BorrowedLease<'_> {
    fn drop(&mut self) {
        self.budget.release(self.amount);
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
    #[tokio::test]
    async fn borrowed_reservations_refund_on_cancellation_and_never_refund_failed_admission() {
        let budget = Budget::new(10);
        let task_budget = budget.clone();
        let (reserved, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _lease = task_budget.borrow_lease(10).unwrap();
            reserved.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        ready.await.unwrap();
        assert!(budget.borrow_lease(1).is_none());
        assert_eq!(budget.used.load(Ordering::Relaxed), 10);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        assert!(budget.borrow_lease(usize::MAX).is_none());
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
    }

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
