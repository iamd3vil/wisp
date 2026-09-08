//! Bounded, sharded FIFO cache. Hits do not update a shared clock, and eviction
//! removes one key in constant expected time rather than scanning all subjects.
use ahash::{AHashMap, RandomState};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct Shard<T> {
    generation: u64,
    entries: AHashMap<Arc<str>, Arc<T>>,
    fifo: VecDeque<Arc<str>>,
}

#[derive(Debug)]
pub struct DispatchCache<T> {
    shards: Vec<Mutex<Shard<T>>>,
    hash: RandomState,
    capacity: usize,
    len: AtomicUsize,
}

impl<T> DispatchCache<T> {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0);
        let count = (capacity / 16).clamp(1, 64);
        Self {
            shards: (0..count)
                .map(|_| {
                    Mutex::new(Shard {
                        generation: 0,
                        entries: AHashMap::new(),
                        fifo: VecDeque::new(),
                    })
                })
                .collect(),
            hash: RandomState::new(),
            capacity,
            len: AtomicUsize::new(0),
        }
    }

    fn shard(&self, subject: &str) -> &Mutex<Shard<T>> {
        &self.shards[self.hash.hash_one(subject) as usize % self.shards.len()]
    }

    pub fn get(&self, subject: &str, generation: u64) -> Option<Arc<T>> {
        let shard = self.shard(subject).lock().unwrap();
        if shard.generation != generation {
            return None;
        }
        shard.entries.get(subject).cloned()
    }

    pub fn insert(&self, subject: &str, generation: u64, value: Arc<T>) {
        let mut shard = self.shard(subject).lock().unwrap();
        // A miss racing a subscription update must not overwrite a newer plan.
        if shard.generation > generation {
            return;
        }
        if shard.generation != generation {
            self.len.fetch_sub(shard.entries.len(), Ordering::Relaxed);
            shard.entries.clear();
            shard.fifo.clear();
            shard.generation = generation;
        }
        if shard.entries.contains_key(subject) {
            return;
        }
        // Pool capacity across shards: fixed per-shard quotas thrash when a
        // cache-sized working set hashes unevenly, despite free space elsewhere.
        if self
            .len
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |len| {
                (len < self.capacity).then_some(len + 1)
            })
            .is_err()
        {
            let Some(key) = shard.fifo.pop_front() else {
                return;
            };
            shard.entries.remove(&key);
        }
        let key: Arc<str> = subject.into();
        shard.fifo.push_back(key.clone());
        shard.entries.insert(key, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stays_bounded_through_repeated_eviction_and_invalidation() {
        let cache = DispatchCache::new(3);
        for generation in 1..5 {
            for i in 0..1000 {
                cache.insert(&i.to_string(), generation, Arc::new(i));
                assert_eq!(*cache.get(&i.to_string(), generation).unwrap(), i);
            }
            assert!(cache.get("999", generation + 1).is_none());
            let count: usize = cache
                .shards
                .iter()
                .map(|s| s.lock().unwrap().entries.len())
                .sum();
            assert!(count <= 3);
        }
    }

    #[test]
    fn concurrent_eviction_and_generation_changes_preserve_capacity_accounting() {
        let cache = Arc::new(DispatchCache::new(128));
        let tasks: Vec<_> = (0..8)
            .map(|thread| {
                let cache = cache.clone();
                std::thread::spawn(move || {
                    for i in 0..1000 {
                        cache.insert(&format!("{thread}.{i}"), i / 100, Arc::new(i));
                    }
                })
            })
            .collect();
        for task in tasks {
            task.join().unwrap();
        }
        let count: usize = cache
            .shards
            .iter()
            .map(|s| s.lock().unwrap().entries.len())
            .sum();
        assert!(count <= 128);
        assert_eq!(count, cache.len.load(Ordering::Relaxed));
    }

    #[test]
    fn stale_insert_cannot_replace_new_generation() {
        let cache = DispatchCache::new(1);
        cache.insert("a", 2, Arc::new(2));
        cache.insert("a", 1, Arc::new(1));
        assert_eq!(*cache.get("a", 2).unwrap(), 2);
        assert!(cache.get("a", 1).is_none());
    }
}
