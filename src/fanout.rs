//! One Redis subscriber per gateway process, fanned out locally.
//!
//! Before: every websocket connection opened its own Redis subscriber
//! connection. A message in a server with 5,000 online members on one gateway
//! made Redis write it 5,000 times over 5,000 TCP connections, and the gateway
//! decoded it 5,000 times.
//!
//! After (the idea behind Discord's Manifold): the gateway subscribes to each
//! topic once, Redis sends each event once per gateway, the event is decoded
//! once, and the hub hands an `Arc` of it to each local connection that wants it.
//!
//! Back-pressure: each connection has a bounded queue. A connection that can't
//! keep up is disconnected (the client reconnects and resyncs) instead of
//! growing memory without limit.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fred::error::RedisError;
use fred::interfaces::{ClientLike, EventInterface, PubsubInterface};
use fred::types::{Builder, Message, ReconnectPolicy, RedisConfig};
use tokio::sync::broadcast::error::RecvError;

/// An event delivered to a connection.
#[derive(Debug)]
pub struct Delivery<T> {
    /// Redis channel (topic) the event was published on
    pub topic: String,
    /// The decoded event, shared by every connection that receives it
    pub event: T,
}

/// Tuning for the hub.
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// Events a single connection may have queued before it is dropped
    pub connection_queue: usize,
    /// Events Redis may have buffered for the hub before it lags
    pub redis_buffer: usize,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            connection_queue: 2048,
            redis_buffer: 65_536,
        }
    }
}

/// Counters for monitoring.
#[derive(Debug, Default)]
pub struct HubStats {
    /// Messages received from Redis
    pub received: AtomicU64,
    /// Deliveries handed to connections
    pub delivered: AtomicU64,
    /// Messages that could not be decoded
    pub undecodable: AtomicU64,
    /// Connections dropped for being too slow
    pub slow_disconnects: AtomicU64,
    /// Times the hub fell behind Redis
    pub lagged: AtomicU64,
}

enum Op {
    Subscribe(String),
    Unsubscribe(String),
}

struct Conn<T> {
    tx: async_channel::Sender<Arc<Delivery<T>>>,
    topics: HashSet<String>,
}

struct State<T> {
    topics: HashMap<String, HashSet<u64>>,
    conns: HashMap<u64, Conn<T>>,
}

struct Inner<T> {
    state: Mutex<State<T>>,
    ops: async_channel::Sender<Op>,
    next_id: AtomicU64,
    config: HubConfig,
    stats: HubStats,
}

/// Process-wide fan-out hub. Cheap to clone.
pub struct Hub<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for Hub<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Send + Sync + 'static> Hub<T> {
    /// Connect to Redis and start the hub.
    ///
    /// `decode` turns a raw pub/sub message into an event; it runs once per
    /// message per process. Must be called inside a tokio runtime context.
    pub async fn connect<D>(redis_url: &str, config: HubConfig, decode: D) -> Result<Self, RedisError>
    where
        D: Fn(&Message) -> Option<T> + Send + Sync + 'static,
    {
        let redis_config = RedisConfig::from_url(redis_url)?;
        let mut builder = Builder::from_config(redis_config);
        builder
            .set_policy(ReconnectPolicy::new_exponential(0, 100, 10_000, 2))
            .with_performance_config(|perf| perf.broadcast_channel_capacity = config.redis_buffer);
        let client = builder.build_subscriber_client()?;
        client.init().await?;
        // re-subscribe to every topic after Redis reconnects
        let _ = client.manage_subscriptions();

        let (ops_tx, ops_rx) = async_channel::unbounded();
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                topics: HashMap::new(),
                conns: HashMap::new(),
            }),
            ops: ops_tx,
            next_id: AtomicU64::new(1),
            config,
            stats: HubStats::default(),
        });

        // Subscription changes are applied to Redis one at a time, in order.
        {
            let client = client.clone();
            tokio::spawn(async move {
                while let Ok(op) = ops_rx.recv().await {
                    let result = match &op {
                        Op::Subscribe(topic) => client.subscribe(topic.as_str()).await,
                        Op::Unsubscribe(topic) => client.unsubscribe(topic.as_str()).await,
                    };
                    if let Err(err) = result {
                        log::error!("backplane: redis subscription change failed: {err:?}");
                    }
                }
            });
        }

        // Dispatch: one receive and one decode per message, then local fan-out.
        {
            let inner = inner.clone();
            let mut rx = client.message_rx();
            tokio::spawn(async move {
                let _client = client; // keep the connection alive
                loop {
                    match rx.recv().await {
                        Ok(message) => {
                            inner.stats.received.fetch_add(1, Ordering::Relaxed);
                            let Some(event) = decode(&message) else {
                                inner.stats.undecodable.fetch_add(1, Ordering::Relaxed);
                                log::error!("backplane: could not decode event on {}", message.channel);
                                continue;
                            };
                            let delivery = Arc::new(Delivery {
                                topic: message.channel.to_string(),
                                event,
                            });
                            inner.dispatch(delivery);
                        }
                        Err(RecvError::Lagged(missed)) => {
                            // Events were lost; make every client reconnect and resync,
                            // the same outcome a lagging per-connection subscriber had.
                            inner.stats.lagged.fetch_add(1, Ordering::Relaxed);
                            log::warn!("backplane: hub lagged behind Redis by {missed} events; resyncing clients");
                            inner.close_all();
                        }
                        Err(RecvError::Closed) => {
                            log::error!("backplane: redis subscriber closed");
                            inner.close_all();
                            break;
                        }
                    }
                }
            });
        }

        Ok(Self { inner })
    }

    /// Register a connection.
    pub fn attach(&self) -> Subscription<T> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = async_channel::bounded(self.inner.config.connection_queue);
        self.inner.lock().conns.insert(
            id,
            Conn {
                tx,
                topics: HashSet::new(),
            },
        );
        Subscription {
            id,
            hub: self.clone(),
            rx,
        }
    }

    /// Monitoring counters.
    pub fn stats(&self) -> &HubStats {
        &self.inner.stats
    }

    /// (connections, distinct topics subscribed in Redis)
    pub fn size(&self) -> (usize, usize) {
        let state = self.inner.lock();
        (state.conns.len(), state.topics.len())
    }
}

impl<T> Inner<T> {
    fn lock(&self) -> std::sync::MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn dispatch(&self, delivery: Arc<Delivery<T>>) {
        let state = self.lock();
        let Some(ids) = state.topics.get(&delivery.topic) else {
            return;
        };
        for id in ids {
            if let Some(conn) = state.conns.get(id) {
                match conn.tx.try_send(delivery.clone()) {
                    Ok(()) => {
                        self.stats.delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(async_channel::TrySendError::Full(_)) => {
                        // too slow: disconnect rather than buffer forever
                        if conn.tx.close() {
                            self.stats.slow_disconnects.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(async_channel::TrySendError::Closed(_)) => {}
                }
            }
        }
    }

    fn close_all(&self) {
        for conn in self.lock().conns.values() {
            conn.tx.close();
        }
    }

    /// Point connection `id` at exactly `wanted`. Redis is only told about a
    /// topic when the first local connection wants it or the last one leaves.
    fn sync(&self, id: u64, wanted: &HashSet<String>) {
        let mut ops = Vec::new();
        {
            let mut state = self.lock();
            let State { topics, conns } = &mut *state;
            let Some(conn) = conns.get_mut(&id) else {
                return;
            };

            let remove: Vec<String> = conn.topics.difference(wanted).cloned().collect();
            let add: Vec<String> = wanted.difference(&conn.topics).cloned().collect();

            for topic in remove {
                conn.topics.remove(&topic);
                if let Some(set) = topics.get_mut(&topic) {
                    set.remove(&id);
                    if set.is_empty() {
                        topics.remove(&topic);
                        ops.push(Op::Unsubscribe(topic));
                    }
                }
            }
            for topic in add {
                conn.topics.insert(topic.clone());
                let set = topics.entry(topic.clone()).or_default();
                if set.is_empty() {
                    ops.push(Op::Subscribe(topic));
                }
                set.insert(id);
            }
        }
        for op in ops {
            // unbounded channel: never blocks, and keeps the order of changes
            let _ = self.ops.try_send(op);
        }
    }

    fn detach(&self, id: u64) {
        self.sync(id, &HashSet::new());
        self.lock().conns.remove(&id);
    }
}

/// One connection's view of the hub. Dropping it unsubscribes everything.
pub struct Subscription<T> {
    id: u64,
    hub: Hub<T>,
    rx: async_channel::Receiver<Arc<Delivery<T>>>,
}

impl<T> Subscription<T> {
    /// Subscribe to exactly these topics (adds and removes as needed).
    pub fn sync(&self, topics: &HashSet<String>) {
        self.hub.inner.sync(self.id, topics);
    }

    /// Next event, or `None` when the hub disconnected this connection
    /// (too slow, or the hub lost Redis); the caller should close the socket.
    pub async fn recv(&self) -> Option<Arc<Delivery<T>>> {
        self.rx.recv().await.ok()
    }
}

impl<T> Drop for Subscription<T> {
    fn drop(&mut self) {
        self.hub.inner.detach(self.id);
    }
}
