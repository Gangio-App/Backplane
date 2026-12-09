//! # Backplane
//!
//! Gangio's scaling layer, built on techniques Discord described publicly:
//!
//! - [`fanout`]: one Redis subscriber per gateway process, decoded once and
//!   fanned out locally to connections (Manifold-style batched fan-out), with
//!   bounded per-connection queues for back-pressure.
//! - [`limiter`]: fail-fast counting semaphores (discord/semaphore), so
//!   overload turns into quick "busy" answers instead of timeouts and retries.
//! - [`coalesce`]: request coalescing for hot reads (Discord's data services).
//! - [`ring`]: consistent routing by key (channel ID) so a channel's reads
//!   always land on the same node and coalesce there.
//!
//! See `docs/ARCHITECTURE.md` for how these fit into Gangio.

pub mod coalesce;
pub mod limiter;
pub mod ring;

#[cfg(feature = "redis")]
pub mod fanout;

pub use coalesce::Coalescer;
pub use limiter::{KeyedLimiter, Limiter};
pub use ring::Ring;
