//! Fail-fast concurrency limits (back-pressure).
//!
//! Discord protects hot services with a counting semaphore that never queues:
//! when the limit is reached the caller gets an immediate "busy" answer instead
//! of waiting, so timeouts can't pile up into retries that take the service down.
//!
//! Unlike an ETS counter, a [`Permit`] gives its slot back when it is dropped,
//! so a panic or a cancelled future can never leak a slot.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A fail-fast counting semaphore.
#[derive(Debug)]
pub struct Limiter {
    name: &'static str,
    max: usize,
    in_use: AtomicUsize,
    rejected: AtomicU64,
}

/// A held slot; released on drop.
#[derive(Debug)]
pub struct Permit<'a> {
    limiter: &'a Limiter,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.limiter.in_use.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Limiter {
    /// Create a limiter that allows at most `max` holders at once.
    pub const fn new(name: &'static str, max: usize) -> Self {
        Self {
            name,
            max,
            in_use: AtomicUsize::new(0),
            rejected: AtomicU64::new(0),
        }
    }

    /// Take a slot if one is free, otherwise return `None` immediately.
    pub fn try_acquire(&self) -> Option<Permit<'_>> {
        let mut current = self.in_use.load(Ordering::Acquire);
        loop {
            if current >= self.max {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            match self.in_use.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Permit { limiter: self }),
                Err(actual) => current = actual,
            }
        }
    }

    /// Name given at construction (for logs and metrics).
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Slots currently held.
    pub fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Acquire)
    }

    /// How many acquisitions were refused since start.
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }
}

/// A fail-fast limit per key (for example per channel or per user),
/// so one hot key cannot take every slot of a shared limiter.
#[derive(Debug)]
pub struct KeyedLimiter<K: Eq + Hash + Clone> {
    max_per_key: usize,
    counts: Mutex<HashMap<K, usize>>,
    rejected: AtomicU64,
}

/// A held slot for one key; released on drop.
#[derive(Debug)]
pub struct KeyedPermit<'a, K: Eq + Hash + Clone> {
    limiter: &'a KeyedLimiter<K>,
    key: Option<K>,
}

impl<K: Eq + Hash + Clone> Drop for KeyedPermit<'_, K> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            let mut counts = self.limiter.counts.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(count) = counts.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    counts.remove(&key);
                }
            }
        }
    }
}

impl<K: Eq + Hash + Clone> KeyedLimiter<K> {
    /// At most `max_per_key` holders for any single key.
    pub fn new(max_per_key: usize) -> Self {
        Self {
            max_per_key,
            counts: Mutex::new(HashMap::new()),
            rejected: AtomicU64::new(0),
        }
    }

    /// Take a slot for `key` if one is free, otherwise `None` immediately.
    pub fn try_acquire(&self, key: K) -> Option<KeyedPermit<'_, K>> {
        let mut counts = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        let count = counts.entry(key.clone()).or_insert(0);
        if *count >= self.max_per_key {
            self.rejected.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        *count += 1;
        Some(KeyedPermit {
            limiter: self,
            key: Some(key),
        })
    }

    /// Keys that currently hold at least one slot.
    pub fn active_keys(&self) -> usize {
        self.counts.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// How many acquisitions were refused since start.
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }
}

/// Shared handle type for limiters that live in statics.
pub type SharedLimiter = Arc<Limiter>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fails_fast_and_releases_on_drop() {
        let l = Limiter::new("t", 2);
        let a = l.try_acquire().unwrap();
        let _b = l.try_acquire().unwrap();
        assert!(l.try_acquire().is_none());
        assert_eq!(l.rejected(), 1);
        drop(a);
        assert!(l.try_acquire().is_some());
    }

    #[test]
    fn keyed_limits_are_independent() {
        let l = KeyedLimiter::new(1);
        let a = l.try_acquire("x").unwrap();
        assert!(l.try_acquire("x").is_none());
        assert!(l.try_acquire("y").is_some());
        drop(a);
        assert!(l.try_acquire("x").is_some());
        assert_eq!(l.active_keys(), 0);
    }
}
