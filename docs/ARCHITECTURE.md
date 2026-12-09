# Architecture

How Gangio scales messaging, and which Discord lessons each part applies.

```
clients ──websocket──► bonfire (N gateways) ◄── Redis pub/sub ◄── delta (M API nodes) ──► MongoDB
                          │  one subscriber per gateway                │  limiter + coalescer
                          └─ local fan-out (Backplane fanout)          └─ (later) routed by channel via ring
```

## 1. Gateway fan-out (done)

**Problem.** Upstream bonfire opened one Redis subscriber connection per
websocket. With 10,000 people online that is 10,000 Redis connections, and an
event in a large server is written by Redis once per online member and decoded
once per member.

**Fix.** `fanout::Hub` keeps one subscriber per gateway process. Topic
subscriptions are reference-counted: Redis hears `SUBSCRIBE` when the first
local connection wants a topic and `UNSUBSCRIBE` when the last leaves. Each
event is decoded once and shared via `Arc`. This is the Manifold idea: send
once per node, fan out locally.

**Back-pressure.** Every connection has a bounded queue (2,048 events). A
client that can't keep up is disconnected and resyncs on reconnect, so one
slow phone can't grow gateway memory. If the hub itself falls behind Redis
(65,536-event buffer), every client is told to resync, the same outcome the
old per-connection subscriber had.

## 2. Back-pressure on the API (done)

Fail-fast `Limiter`s guard the expensive database paths (message history,
search). At the limit the API answers `503` at once instead of letting
requests queue into timeouts and retries, the failure mode Discord describes
for its guild registry. Limits are per process and sized well above normal
load; they only bite during a stampede.

## 3. Request coalescing (done)

Identical message-history reads that arrive at the same time (everyone opening
a busy channel after a ping) share one MongoDB query via `Coalescer`. Nothing
is cached afterwards, so results are never stale.

## 4. Routing by channel (next, when there is more than one API node)

Coalescing only helps if a channel's concurrent reads hit the same process.
With several API nodes, route `/channels/{id}/messages` by channel ID using
the `ring` module (or nginx `hash $channel consistent;`, see
`deploy/nginx-routing.conf`).

## 5. Storage (MongoDB today)

Discord's storage lessons that apply to MongoDB:

- Messages are read newest-first per channel: keep the compound index
  `{ channel: 1, _id: -1 }` (Snowflake/ULID IDs sort by time).
- Hot partitions: one huge channel should not slow the rest. The limiter and
  coalescer above are the first defence. Sharding MongoDB by
  `{ channel: "hashed" }` is the step after a single replica set.
- Discord moved to ScyllaDB at about 177 Cassandra nodes. We are far from
  that; the data-service layer (limiter + coalescer + routing) is what makes
  a later storage swap invisible to the rest of the system.

## 6. Search indexing (planned)

Follows *How Discord indexes trillions of messages*:

- A durable queue (Redis Streams with consumer groups: `XADD`, `XREADGROUP`,
  `XACK`) instead of fire-and-forget pub/sub, so messages are never dropped
  when the indexer is busy.
- An indexer that groups messages by destination index and sends bulk
  requests per destination, so one failing node fails one batch, not all.
- Indexes per server ("cells" later), DMs indexed per user.
- Bounded queues between router and writers, so a slow index applies
  back-pressure instead of growing memory.
