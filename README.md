# Backplane

Gangio's scaling layer. A small Rust library used by the Gangio gateway
(`bonfire`) and API (`delta`) in [Gangio-App/stoat-server](https://github.com/Gangio-App/stoat-server),
built on the techniques Discord has written about publicly:

| Module | What it does | Discord's version |
| --- | --- | --- |
| `fanout` | One Redis subscriber per gateway process. Each event is received and decoded once, then handed to every local connection that wants it. Slow connections are disconnected instead of buffering forever. | Manifold (batched fan-out to nodes) |
| `limiter` | Fail-fast counting semaphores, global or per key. When full, callers get an instant "busy" instead of queueing into timeouts. Slots are released on drop, so they can't leak. | `discord/semaphore` |
| `coalesce` | Single-flight: concurrent identical reads share one database query. | Data services with request coalescing |
| `ring` | Weighted rendezvous hashing: a key (channel ID) always maps to the same node; removing a node only moves its own keys. | Consistent-hash routing to data services |

## Use

```toml
[dependencies]
backplane = { git = "https://github.com/Gangio-App/Backplane" }
```

```rust
use backplane::{Coalescer, Limiter};

static HISTORY: Limiter = Limiter::new("message-history", 256);

let Some(_permit) = HISTORY.try_acquire() else {
    return Err(busy()); // 503, client retries with backoff
};
let messages = COALESCER
    .run(key, || async move { db.fetch_messages(query).await })
    .await;
```

```rust
use backplane::fanout::{Hub, HubConfig};

let hub = Hub::connect(&redis_url, HubConfig::default(), |msg| decode(msg)).await?;
let sub = hub.attach();          // one per websocket
sub.sync(&topics);               // subscribe to exactly these topics
while let Some(d) = sub.recv().await { send(&d.event).await; }
// dropping `sub` unsubscribes everything
```

## Tests

```
cargo test
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how this fits into Gangio and what comes next.

## License

MIT
