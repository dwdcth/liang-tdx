//! [`TdxClientFactory`] — per-use fresh TDX connections with cached health
//! ordering and an expiring server blacklist (2026-11-03 统一治理).
//!
//! ## Why this exists (evidence: task research/on-demand-backfill-smoke.md §4)
//!
//! The orchestrator's long-lived [`crate::client::TdxClient`] is shared by
//! every consumer. A caller that wraps a fetch in a short timeout (e.g. the
//! 30s market-snapshot refresher's 3s probe) *abandons* the blocking task
//! while it still holds the client mutex; meanwhile each failed server gets
//! rolled into the client's 5-min blacklist until it fills up. The shared
//! client then spins forever inside the server process even though a fresh
//! process succeeds in seconds. `backfill::with_retry` documented the same
//! lesson: **on failure you must switch to a brand-new client**.
//!
//! The factory makes that pattern first-class instead of a per-callsite
//! workaround:
//!
//! - [`TdxClientFactory::connect_fresh`] builds a **new** `TdxClient` + new
//!   TCP connection on every call (the SETUP handshake is tens of ms —
//!   cheap compared to a degraded shared connection). No mutex is ever
//!   shared between callers, so an abandoned blocking task can only strand
//!   its own connection, never anyone else's.
//! - Health probe results are **cached** (10-min TTL): a fresh probe runs
//!   at most once per TTL window (serialized under the factory mutex) and
//!   is written back into the shared [`crate::health::SharedHealth`] slot,
//!   so the hourly background probe and the factory accelerate each other.
//! - The factory keeps its **own** server blacklist with a 30-min expiry.
//!   When every server is blacklisted (a full outage rolled the list) the
//!   filter is ignored and the full sorted order is retried — a full
//!   blacklist can delay but never lock out connections.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};

use crate::client::TdxClient;
use crate::health::SharedHealth;
use crate::protocol::HQ_SERVERS;

/// How long a cached health probe stays fresh. Probing all 43 servers costs
/// ~2s wall-clock (parallel, 2s per-probe cap), so we re-probe lazily at
/// most once per window instead of on every `connect_fresh`.
pub const PROBE_TTL: Duration = Duration::from_secs(600);

/// How long a server that failed `connect_fresh` stays banned at the
/// factory level. Deliberately longer than the in-client 5-min TTL: the
/// factory sees only full connect+handshake failures (dead hosts), and a
/// longer ban avoids hammering them from every refresh tick. The
/// all-blacklisted fallback (see [`effective_order`]) makes total lockout
/// impossible regardless of this value.
pub const BLACKLIST_TTL: Duration = Duration::from_secs(1800);

/// Max real connect attempts per `connect_fresh` (mirrors
/// `TdxClient::connect`'s cap; a healthy probe sorts reachable servers at
/// the head so the first try usually wins).
pub const CONNECT_ATTEMPTS: usize = 5;

/// Factory for per-use fresh TDX connections. Clone is cheap (one `Arc`);
/// share one instance per process (e.g. `AppState::tdx_factory`).
#[derive(Clone)]
pub struct TdxClientFactory {
    inner: Arc<FactoryInner>,
}

struct FactoryInner {
    /// Shared health slot (same `Arc` as `AppState::tdx_health`). The
    /// factory refreshes it when stale; every other consumer benefits.
    health: SharedHealth,
    /// Guards probe dedup + the factory blacklist.
    state: Mutex<FactoryState>,
}

#[derive(Default)]
struct FactoryState {
    blacklist: HashMap<usize, Instant>,
}

impl TdxClientFactory {
    /// Build a factory around a shared health slot. Pass the same `Arc` the
    /// background hourly probe writes to so both sides converge on one
    /// cached ordering.
    pub fn new(health: SharedHealth) -> Self {
        Self {
            inner: Arc::new(FactoryInner {
                health,
                state: Mutex::new(FactoryState::default()),
            }),
        }
    }

    /// The shared health slot this factory accelerates.
    pub fn health(&self) -> SharedHealth {
        self.inner.health.clone()
    }

    /// Open a **fresh** connection: new `TdxClient`, new TCP socket, server
    /// chosen from the cached health order minus the factory blacklist.
    ///
    /// Blocking (may probe ~2s when the cached ordering is stale; each
    /// connect attempt is bounded by the client's 2s connect timeout).
    /// Call from `spawn_blocking` / sync contexts, like every `TdxClient`
    /// API.
    pub fn connect_fresh(&self) -> Result<TdxClient> {
        self.ensure_health();
        let order = self.connect_order();

        let mut last_err: Option<anyhow::Error> = None;
        let mut tried = 0usize;
        for &idx in order.iter() {
            if tried >= CONNECT_ATTEMPTS {
                break;
            }
            let (name, host, port) = HQ_SERVERS[idx];
            let mut client = TdxClient::new().with_health(self.inner.health.clone());
            match client.connect_to_index(idx) {
                Ok(()) => {
                    tracing::debug!(
                        "TdxClientFactory: fresh connection to {} ({}:{})",
                        name,
                        host,
                        port
                    );
                    return Ok(client);
                }
                Err(e) => {
                    tracing::debug!(
                        "TdxClientFactory: {} ({}:{}) failed, blacklisting: {e:#}",
                        name,
                        host,
                        port
                    );
                    self.ban(idx);
                    last_err = Some(e);
                    tried += 1;
                }
            }
        }
        Err(anyhow!(
            "TdxClientFactory: no server connected (tried {tried}, order len {}): {}",
            order.len(),
            last_err
                .map(|e| format!("{e:#}"))
                .unwrap_or_else(|| "no attempt".into())
        ))
    }

    /// Ensure the shared health slot holds a probe no older than
    /// [`PROBE_TTL`]. Serialized under the factory mutex so concurrent
    /// `connect_fresh` callers probe at most once per window
    /// (double-checked: the probe runs after re-reading the slot under the
    /// lock, so a concurrent background-probe write is honored too).
    fn ensure_health(&self) {
        // Hold the factory mutex across the probe so concurrent callers
        // probe at most once per TTL window (the binding itself is unused —
        // the guard's lifetime IS the serialization).
        let _guard = match self.inner.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(reg) = self.inner.health.read().ok().and_then(|g| g.clone())
            && !health_stale(reg.probed_at, chrono::Utc::now())
        {
            return;
        }
        let reg = crate::health::TdxServerHealth::probe_all();
        if let Ok(mut slot) = self.inner.health.write() {
            *slot = Some(reg);
        }
    }

    /// Server order for the next `connect_fresh`: cached sorted order minus
    /// unexpired blacklist; falls back to the full order when everything is
    /// banned (防滚满锁死).
    fn connect_order(&self) -> Vec<usize> {
        let guard = match self.inner.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let now = Instant::now();
        let sorted: Vec<usize> = self
            .inner
            .health
            .read()
            .ok()
            .and_then(|g| g.as_ref().map(|r| r.sorted_indices.clone()))
            .unwrap_or_else(|| (0..HQ_SERVERS.len()).collect());
        effective_order(&sorted, &guard.blacklist, now)
    }

    fn ban(&self, idx: usize) {
        let mut guard = match self.inner.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        // Opportunistic cleanup: drop expired entries so the map never
        // outgrows the active-failure set.
        guard
            .blacklist
            .retain(|_, t| now_safe().duration_since(*t) < BLACKLIST_TTL);
        guard.blacklist.insert(idx, Instant::now());
    }
}

/// `Instant::now()` wrapper for test readability.
fn now_safe() -> Instant {
    Instant::now()
}

/// True when a probe stamped at `probed_at` is older than [`PROBE_TTL`].
/// Pure (both timestamps injected) — unit-tested without the network.
pub fn health_stale(
    probed_at: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    now.signed_duration_since(probed_at) > chrono::TimeDelta::from_std(PROBE_TTL).expect("TTL fits")
}

/// Blacklist-filtered server order. Pure — unit-tested without the network.
///
/// - Entries older than [`BLACKLIST_TTL`] count as unbanned (lazy expiry).
/// - If every server in `sorted` is banned, the full `sorted` order is
///   returned unchanged: a full blacklist must delay connections (bad
///   servers first) but can never lock them out.
pub fn effective_order(
    sorted: &[usize],
    blacklist: &HashMap<usize, Instant>,
    now: Instant,
) -> Vec<usize> {
    let banned = |idx: &usize| -> bool {
        blacklist
            .get(idx)
            .map(|t| now.duration_since(*t) < BLACKLIST_TTL)
            .unwrap_or(false)
    };
    let filtered: Vec<usize> = sorted.iter().copied().filter(|i| !banned(i)).collect();
    if filtered.is_empty() {
        sorted.to_vec()
    } else {
        filtered
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::new_shared;
    use std::time::Duration;

    fn utc(mins_ago: i64) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now() - chrono::TimeDelta::minutes(mins_ago)
    }

    /// TTL 边界：9 分钟新鲜 / 11 分钟过期（TTL=10min）。
    #[test]
    fn test_health_stale_ttl_boundary() {
        let now = chrono::Utc::now();
        assert!(!health_stale(utc(9), now), "9 分钟前的探测仍新鲜");
        assert!(health_stale(utc(11), now), "11 分钟前的探测已过期");
        assert!(!health_stale(now, now), "刚完成的探测永远新鲜");
    }

    /// 拉黑过滤：被禁服务器剔除、未禁的保持健康排序顺序。
    #[test]
    fn test_effective_order_filters_banned() {
        let now = Instant::now();
        let mut bl = HashMap::new();
        bl.insert(3usize, now); // 刚被禁
        let order = effective_order(&[3, 4, 1, 0, 2], &bl, now);
        assert_eq!(order, vec![4, 1, 0, 2], "3 被剔除，其余保序");
    }

    /// 解禁：超过 BLACKLIST_TTL（30min）的条目视为未禁。
    #[test]
    fn test_effective_order_unbans_after_ttl() {
        let now = Instant::now();
        let mut bl = HashMap::new();
        bl.insert(3usize, now - Duration::from_secs(1801)); // 30min+1s 前
        bl.insert(4usize, now); // 刚被禁
        let order = effective_order(&[3, 4, 1], &bl, now);
        assert_eq!(order, vec![3, 1], "3 已解禁回归，4 仍被剔");
    }

    /// 防滚满：全部被禁时回退完整有序清单（只延迟、不锁死）。
    #[test]
    fn test_effective_order_full_blacklist_falls_back() {
        let now = Instant::now();
        let bl: HashMap<usize, Instant> = [0usize, 1, 2].iter().map(|i| (*i, now)).collect();
        let order = effective_order(&[0, 1, 2], &bl, now);
        assert_eq!(order, vec![0, 1, 2], "全禁 → 原序全量重试");
    }

    /// 空黑名单 = 原序透传。
    #[test]
    fn test_effective_order_empty_blacklist_passthrough() {
        let order = effective_order(&[2, 0, 1], &HashMap::new(), Instant::now());
        assert_eq!(order, vec![2, 0, 1]);
    }

    /// Clone 共享同一内部状态（一个进程一个 factory 的前提）。
    #[test]
    fn test_factory_clone_shares_state() {
        let f1 = TdxClientFactory::new(new_shared());
        let f2 = f1.clone();
        assert!(Arc::ptr_eq(&f1.inner, &f2.inner));
        // health 访问器返回同一共享槽。
        let h1 = f1.health();
        let h2 = f2.health();
        assert!(std::sync::Arc::ptr_eq(&h1, &h2));
    }
}
