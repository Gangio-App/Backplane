//! Request coalescing (single-flight).
//!
//! When many callers ask for the same thing at the same moment (everyone in a
//! busy channel loading the latest messages after a ping), only the first one
//! hits the database. The others wait on that same query and share its answer.
//!
//! Runtime-agnostic: built on `futures::future::Shared`, so it works under
//! tokio (the API) and async-std (the gateway).

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use futures::future::{BoxFuture, FutureExt, Shared};

/// Coalesces concurrent calls that use the same key.
pub struct Coalescer<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    inflight: Mutex<HashMap<K, Shared<BoxFuture<'static, V>>>>,
    started: AtomicU64,
    joined: AtomicU64,
}

impl<K, V> Default for Coalescer<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> Coalescer<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn new() -> Self {
        Self {
            inflight: Mutex::new(HashMap::new()),
            started: AtomicU64::new(0),
            joined: AtomicU64::new(0),
        }
    }

    /// Run `make()` for `key`, or join the call already running for it.
    ///
    /// Only calls that overlap in time are shared; nothing is cached after
    /// the call finishes, so results are never stale.
    pub async fn run<F, Fut>(&self, key: K, make: F) -> V
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = V> + Send + 'static,
        V: Send + Sync + 'static,
    {
        let shared = {
            let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&key) {
                self.joined.fetch_add(1, Ordering::Relaxed);
                existing.clone()
            } else {
                self.started.fetch_add(1, Ordering::Relaxed);
                let fut = make().boxed().shared();
                map.insert(key.clone(), fut.clone());
                fut
            }
        };

        let value = shared.clone().await;

        // Whoever finishes first removes the entry (only if it is still ours).
        let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
        if map.get(&key).is_some_and(|f| f.ptr_eq(&shared)) {
            map.remove(&key);
        }

        value
    }

    /// Calls that actually ran.
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::Relaxed)
    }

    /// Calls that were answered by joining one already running.
    pub fn joined(&self) -> u64 {
        self.joined.load(Ordering::Relaxed)
    }

    /// Keys with a call in flight right now.
    pub fn inflight(&self) -> usize {
        self.inflight.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread")]
    async fn overlapping_calls_share_one_run() {
        let c: Arc<Coalescer<&'static str, usize>> = Arc::new(Coalescer::new());
        let runs = Arc::new(AtomicUsize::new(0));

        let mut handles = vec![];
        for _ in 0..50 {
            let c = c.clone();
            let runs = runs.clone();
            handles.push(tokio::spawn(async move {
                c.run("chan", move || async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    42usize
                })
                .await
            }));
        }
        for h in handles {
            assert_eq!(h.await.unwrap(), 42);
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.started() + c.joined(), 50);
    }

    #[tokio::test]
    async fn sequential_calls_are_not_cached() {
        let c: Coalescer<u8, u32> = Coalescer::new();
        assert_eq!(c.run(1, || async { 1 }).await, 1);
        assert_eq!(c.run(1, || async { 2 }).await, 2);
    }
}
