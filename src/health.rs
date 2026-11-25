//! TDX server health probe + sorted-connection registry.
//!
//! Background
//! ----------
//! Commit 2462acf capped [`crate::client::TdxClient::connect`] to
//! `max_attempts = 3` to bound worst-case latency during a cluster outage.
//! In practice the first three `HQ_SERVERS` entries (long-cheng-guo-rui)
//! are all unreachable from this host, so the cap silently excluded every
//! reachable server — `connect()` always returned `Err` and the warmup
//! poller had to fall back to stale cache.
//!
//! This module probes every HQ server in parallel (one SETUP_CMD1
//! handshake each), records RTT for the ones that answered, and exposes
//! a `sorted_indices` order for [`crate::client::TdxClient`] to consume.
//! The order is recomputed every hour by a background task spawned from
//! `main.rs` so the registry self-heals when a server recovers or drops.

use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::protocol::{HQ_SERVERS, send_setup};

/// Per-server TCP + SETUP_CMD1 handshake timeout.
///
/// Reachable servers complete the round-trip in tens of ms; 2s is generous
/// enough for a slow link but still caps a single failed probe so the
/// parallel batch finishes in ~2s wall-clock regardless of how many
/// servers are down.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Sentinel RTT recorded for servers that failed the probe.
///
/// Any non-`None` value sorts ahead of `None`; we pick a value well above
/// any realistic RTT (max ~5s across the public Internet) so OK servers
/// always precede failed ones regardless of their actual latency.
const FAILED_RTT: Duration = Duration::from_secs(99);

/// Snapshot of TDX server health, sorted by probe RTT ascending.
///
/// `sorted_indices` are offsets into [`crate::protocol::HQ_SERVERS`].
/// OK servers come first (lowest RTT first); failed servers are pushed
/// to the tail in their original index order so `connect()` still has a
/// deterministic iteration over the unreachable set when every server
/// happens to be down.
#[derive(Debug, Clone)]
pub struct TdxServerHealth {
    /// Server indices into [`HQ_SERVERS`], sorted by latency ascending.
    /// OK servers first (lowest RTT first), failed servers at the end.
    pub sorted_indices: Vec<usize>,
    /// When the probe finished (UTC). Older probes are still valid; the
    /// background task refreshes hourly so this is mostly informational.
    pub probed_at: chrono::DateTime<chrono::Utc>,
}

impl TdxServerHealth {
    /// Probe every entry in [`HQ_SERVERS`] in parallel and return a
    /// sorted registry.
    ///
    /// Implementation: `std::thread::scope` spawns one OS thread per
    /// server. Each thread opens a TCP connection, writes `SETUP_CMD1`,
    /// and reads back the 16-byte response header — same handshake the
    /// real client uses, so a server that answers SETUP is virtually
    /// guaranteed to also answer the data endpoints. Wall-clock cost is
    /// bounded by the single slowest probe (~2s when at least one server
    /// is unreachable).
    pub fn probe_all() -> Self {
        let servers = HQ_SERVERS;
        let n = servers.len();

        let mut results: Vec<(usize, Option<Duration>)> = Vec::with_capacity(n);
        std::thread::scope(|s| {
            let handles: Vec<_> = (0..n)
                .map(|i| {
                    let (name, host, port) = servers[i];
                    // Drop `name`: we only need host/port for the probe;
                    // keeping it in the closure forces a lifetime the
                    // scoped thread can't satisfy (it's a `&'static str`
                    // in practice, but be explicit).
                    let _ = name;
                    s.spawn(move || (i, probe_one(host, port)))
                })
                .collect();
            for h in handles {
                if let Ok((i, rtt)) = h.join() {
                    results.push((i, rtt));
                }
            }
        });

        // If a thread panicked we may be missing indices — fall back to
        // appending them as failed so `sorted_indices.len() == n` still
        // holds (callers rely on every server appearing exactly once).
        if results.len() != n {
            let seen: std::collections::HashSet<usize> = results.iter().map(|(i, _)| *i).collect();
            for i in 0..n {
                if !seen.contains(&i) {
                    results.push((i, None));
                }
            }
        }

        // Stable sort preserves original index order among ties — so the
        // tail of failed servers (all sharing FAILED_RTT) stays in the
        // canonical HQ_SERVERS order rather than being shuffled by RTT.
        results.sort_by_key(|(i, rtt)| {
            let latency = rtt.unwrap_or(FAILED_RTT);
            (latency, *i)
        });

        TdxServerHealth {
            sorted_indices: results.into_iter().map(|(i, _)| i).collect(),
            probed_at: chrono::Utc::now(),
        }
    }

    /// Convenience constructor used by unit tests: build a registry from
    /// a precomputed `(index, rtt)` list without touching the network.
    pub fn from_rtts(results: Vec<(usize, Option<Duration>)>) -> Self {
        let mut sorted: Vec<(usize, Duration, usize)> = results
            .iter()
            .map(|(i, rtt)| (*i, rtt.unwrap_or(FAILED_RTT), *i))
            .collect();
        sorted.sort_by_key(|(_, rtt, orig)| (*rtt, *orig));
        TdxServerHealth {
            sorted_indices: sorted.into_iter().map(|(i, _, _)| i).collect(),
            probed_at: chrono::Utc::now(),
        }
    }
}

/// Probe one TDX server end-to-end.
///
/// Steps: DNS/Socket parse → TCP `connect_timeout` → full 2-packet
/// 2026-09 handshake (`SETUP_CMD1` + `SETUP_CMD2`). Any step failing
/// returns `None`; the caller treats `None` as `FAILED_RTT` so it sorts
/// after every OK server and excludes half-dead nodes that stall on
/// `SETUP_CMD2`.
fn probe_one(host: &str, port: u16) -> Option<Duration> {
    let t0 = Instant::now();
    let addr: SocketAddr = format!("{}:{}", host, port).parse().ok()?;
    let mut stream = TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).ok()?;
    stream.set_read_timeout(Some(PROBE_TIMEOUT)).ok()?;
    stream.set_write_timeout(Some(PROBE_TIMEOUT)).ok()?;
    stream.set_nodelay(true).ok()?;
    send_setup(&mut stream).ok()?;
    Some(t0.elapsed())
}

/// Server iteration order when no probe has completed yet: prioritizes the
/// 2026 cloud masters (`38..len`) ahead of legacy nodes (`0..38`), because
/// several leading legacy hosts time out on modern networks.
pub fn preferred_fallback_order(start_offset: usize) -> Vec<usize> {
    preferred_fallback_order_in(HQ_SERVERS.len(), start_offset)
}

/// Length-aware variant of [`preferred_fallback_order`] for callers that
/// iterate a server table other than the global [`HQ_SERVERS`] —
/// [`crate::client::TdxClient::connect_over`] passes the table it was given
/// so synthetic (test) tables stay in bounds.
pub fn preferred_fallback_order_in(n: usize, start_offset: usize) -> Vec<usize> {
    if n == 0 {
        return Vec::new();
    }
    const CLOUD_START: usize = 38;
    if n > CLOUD_START && start_offset == 0 {
        (CLOUD_START..n).chain(0..CLOUD_START).collect()
    } else {
        let start = start_offset % n;
        (0..n).map(|o| (start + o) % n).collect()
    }
}

/// Shared, lock-protected `Option<TdxServerHealth>`.
///
/// `None` means "no probe has completed yet" — `connect()` falls back to
/// the original sequential order in that window. After the first probe
/// completes (a few seconds after startup) the slot is `Some(_)` for the
/// lifetime of the process.
pub type SharedHealth = Arc<RwLock<Option<TdxServerHealth>>>;

/// Construct a fresh shared slot preloaded with `None`.
///
/// Used by `AppState::new` so every consumer (TdxClient, log helpers,
/// the probe task itself) shares the same Arc.
pub fn new_shared() -> SharedHealth {
    Arc::new(RwLock::new(None))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// OK servers must sort ahead of failed ones, with ascending RTT
    /// among the OK set and stable original-index order among ties.
    #[test]
    fn test_sort_orders_ok_first_then_by_latency() {
        let results = vec![
            (0usize, None),                            // fail
            (1usize, Some(Duration::from_millis(50))), // ok
            (2usize, None),                            // fail
            (3usize, Some(Duration::from_millis(10))), // ok, fastest
            (4usize, Some(Duration::from_millis(10))), // ok, tie
        ];
        let reg = TdxServerHealth::from_rtts(results);
        // 3 (10ms, orig 3) before 4 (10ms, orig 4) before 1 (50ms),
        // then the two failures in original index order.
        assert_eq!(reg.sorted_indices, vec![3, 4, 1, 0, 2]);
    }

    /// All-failed input keeps every index in original order.
    #[test]
    fn test_sort_all_failed_preserves_order() {
        let results = vec![(0usize, None), (1usize, None), (2usize, None)];
        let reg = TdxServerHealth::from_rtts(results);
        assert_eq!(reg.sorted_indices, vec![0, 1, 2]);
    }

    /// `new_shared` starts as None and round-trips through RwLock.
    #[test]
    fn test_new_shared_starts_none() {
        let h = new_shared();
        let guard = h.read().unwrap();
        assert!(guard.is_none());
    }

    /// `probe_all` against the real network is environment-dependent —
    /// we only assert the structural contract (every server appears
    /// exactly once in `sorted_indices`). The actual RTT ordering is
    /// validated by `test_sort_*` above against mock data.
    #[test]
    fn test_probe_all_returns_full_registry() {
        // Skip in CI sandboxes that block port 7709 entirely — the
        // function still returns a valid (all-failed) registry.
        let reg = TdxServerHealth::probe_all();
        assert_eq!(reg.sorted_indices.len(), HQ_SERVERS.len());
        // Every index 0..n must appear exactly once.
        let mut copy = reg.sorted_indices.clone();
        copy.sort_unstable();
        assert_eq!(copy, (0..HQ_SERVERS.len()).collect::<Vec<_>>());
    }
}
