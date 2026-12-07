//! Reusable connection pool for blocking [`TdxClient`] connections.
//!
//! Replaces per-symbol `TdxClientFactory::connect_fresh()` TCP+2-packet
//! handshakes during bulk market sync (~5,200 symbols) with a bounded pool of
//! warm long-lived `TdxClient` sessions checked out across worker threads.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;

use crate::client::TdxClient;
use crate::factory::TdxClientFactory;
use crate::health::SharedHealth;

/// Thread-safe bounded pool of warm [`TdxClient`] sessions.
#[derive(Clone)]
pub struct TdxClientPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    factory: TdxClientFactory,
    max_size: usize,
    state: Mutex<PoolState>,
    available: Condvar,
}

struct PoolState {
    idle: Vec<TdxClient>,
    checked_out: usize,
}

impl TdxClientPool {
    /// Construct a pool using an existing [`TdxClientFactory`] and concurrency cap.
    pub fn new(factory: TdxClientFactory, max_size: usize) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                factory,
                max_size: max_size.max(1),
                state: Mutex::new(PoolState {
                    idle: Vec::new(),
                    checked_out: 0,
                }),
                available: Condvar::new(),
            }),
        }
    }

    /// Construct a pool from a [`SharedHealth`] registry and concurrency cap.
    pub fn with_health(health: SharedHealth, max_size: usize) -> Self {
        Self::new(TdxClientFactory::new(health), max_size)
    }

    /// Underlying [`TdxClientFactory`].
    pub fn factory(&self) -> &TdxClientFactory {
        &self.inner.factory
    }

    /// Maximum number of concurrent live connections managed by the pool.
    pub fn max_size(&self) -> usize {
        self.inner.max_size
    }

    /// Check out a connected [`TdxClient`], blocking if `max_size` sessions are
    /// currently in use. Connects a fresh session only when the idle stack is empty
    /// and capacity permits.
    pub fn checkout(&self) -> Result<PooledTdxClient> {
        // Inner block: the state lock must drop **before** `establish` runs —
        // its connect-failure branch re-locks `state` to release the slot,
        // and `std::sync::Mutex` is not reentrant (deadlock regression
        // caught by `checkout_releases_state_lock_when_connect_fresh_fails`).
        let maybe_idle = {
            let mut guard = self
                .inner
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("TDX pool lock poisoned"))?;
            loop {
                if let Some(client) = guard.idle.pop() {
                    guard.checked_out += 1;
                    break Some(client);
                }
                if guard.checked_out < self.inner.max_size {
                    guard.checked_out += 1;
                    break None;
                }
                guard = self
                    .inner
                    .available
                    .wait(guard)
                    .map_err(|_| anyhow::anyhow!("TDX pool lock poisoned"))?;
            }
        };
        self.establish(maybe_idle)
    }

    /// Check out a connected [`TdxClient`] like [`Self::checkout`], but give
    /// up after `timeout` when all slots stay busy: the error names the real
    /// reason (pool saturation) so callers can degrade/skip this fetch
    /// instead of parking forever on the pool `Condvar` — which is exactly
    /// what the unbounded [`Self::checkout`] does.
    ///
    /// The bound covers **waiting for a slot** only; establishing the
    /// underlying connection (probe + connect attempts) keeps its own
    /// factory-level timeouts.
    pub fn checkout_timeout(&self, timeout: Duration) -> Result<PooledTdxClient> {
        // A timeout past `Instant`'s range (e.g. `Duration::MAX`) means "no
        // bound": fall back to the blocking checkout instead of panicking.
        let Some(deadline) = Instant::now().checked_add(timeout) else {
            return self.checkout();
        };
        // Inner block, same reason as [`Self::checkout`]: the state lock must
        // drop before `establish` re-locks it on the connect-failure path.
        let maybe_idle = {
            let mut guard = self
                .inner
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("TDX pool lock poisoned"))?;
            loop {
                if let Some(client) = guard.idle.pop() {
                    guard.checked_out += 1;
                    break Some(client);
                }
                if guard.checked_out < self.inner.max_size {
                    guard.checked_out += 1;
                    break None;
                }
                let now = Instant::now();
                if now >= deadline {
                    return Err(anyhow::anyhow!(
                        "TDX pool checkout timed out after {timeout:?} (all {} slots in use) — \
                         degrade or skip this fetch instead of queueing",
                        self.inner.max_size
                    ));
                }
                let (waited, _) = self
                    .inner
                    .available
                    .wait_timeout(guard, deadline - now)
                    .map_err(|_| anyhow::anyhow!("TDX pool lock poisoned"))?;
                guard = waited;
            }
        };
        self.establish(maybe_idle)
    }

    /// Shared tail of [`Self::checkout`] / [`Self::checkout_timeout`]: take a
    /// popped idle client or connect a fresh one, releasing the slot on failure.
    fn establish(&self, maybe_idle: Option<TdxClient>) -> Result<PooledTdxClient> {
        let client = match maybe_idle {
            Some(c) => c,
            None => match self.inner.factory.connect_fresh() {
                Ok(c) => c,
                Err(e) => {
                    if let Ok(mut guard) = self.inner.state.lock() {
                        guard.checked_out = guard.checked_out.saturating_sub(1);
                        self.inner.available.notify_one();
                    }
                    return Err(e);
                }
            },
        };

        Ok(PooledTdxClient {
            pool: self.clone(),
            client: Some(client),
            poisoned: false,
        })
    }

    /// Execute `f` with a pooled connection; if `f` returns an error, drop the
    /// failed connection and retry once on a fresh connection.
    pub fn with_client<F, T>(&self, mut f: F) -> Result<T>
    where
        F: FnMut(&mut TdxClient) -> Result<T>,
    {
        let mut conn = self.checkout()?;
        match f(&mut conn) {
            Ok(val) => Ok(val),
            Err(first_err) => {
                conn.mark_broken();
                drop(conn);
                let mut retry = self.checkout()?;
                match f(&mut retry) {
                    Ok(val) => Ok(val),
                    Err(second_err) => {
                        retry.mark_broken();
                        Err(second_err
                            .context(format!("after pool retry (initial: {first_err:#})")))
                    }
                }
            }
        }
    }

    /// [`Self::with_client`] with a bounded checkout: both the initial
    /// checkout and the one-shot retry checkout give up after
    /// `checkout_timeout` with a pool-saturation error instead of blocking
    /// indefinitely. Intended for budgeted callers (the snapshot refresher's
    /// core-quotes fetch, the leigong anomaly reference-index fetch) whose
    /// outer wall-clock budget must never be silently exceeded by a wedged
    /// pool.
    pub fn with_client_timeout<F, T>(&self, checkout_timeout: Duration, mut f: F) -> Result<T>
    where
        F: FnMut(&mut TdxClient) -> Result<T>,
    {
        let mut conn = self.checkout_timeout(checkout_timeout)?;
        match f(&mut conn) {
            Ok(val) => Ok(val),
            Err(first_err) => {
                conn.mark_broken();
                drop(conn);
                let mut retry = self.checkout_timeout(checkout_timeout)?;
                match f(&mut retry) {
                    Ok(val) => Ok(val),
                    Err(second_err) => {
                        retry.mark_broken();
                        Err(second_err
                            .context(format!("after pool retry (initial: {first_err:#})")))
                    }
                }
            }
        }
    }

    fn return_client(&self, client: Option<TdxClient>, broken: bool) {
        if let Ok(mut guard) = self.inner.state.lock() {
            guard.checked_out = guard.checked_out.saturating_sub(1);
            if !broken
                && let Some(c) = client
                && guard.idle.len() + guard.checked_out < self.inner.max_size
            {
                guard.idle.push(c);
            }
            self.inner.available.notify_one();
        }
    }
}

/// RAII guard for a checked-out [`TdxClient`]. Returns the connection to the pool
/// on drop unless [`Self::mark_broken`] was called.
pub struct PooledTdxClient {
    pool: TdxClientPool,
    client: Option<TdxClient>,
    poisoned: bool,
}

impl PooledTdxClient {
    /// Mark this connection broken so it is discarded instead of returned to the pool.
    pub fn mark_broken(&mut self) {
        self.poisoned = true;
    }
}

impl Deref for PooledTdxClient {
    type Target = TdxClient;

    fn deref(&self) -> &Self::Target {
        self.client.as_ref().expect("pooled client already taken")
    }
}

impl DerefMut for PooledTdxClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client.as_mut().expect("pooled client already taken")
    }
}

impl Drop for PooledTdxClient {
    fn drop(&mut self) {
        let broken = self.poisoned;
        let client = self.client.take();
        self.pool.return_client(client, broken);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::{TdxServerHealth, new_shared};
    use std::net::{TcpListener, TcpStream};

    #[test]
    fn pool_clamps_max_size_at_one() {
        let pool = TdxClientPool::with_health(new_shared(), 0);
        assert_eq!(pool.max_size(), 1);
    }

    /// Regression (2026-11-25 check): `checkout` / `checkout_timeout` must
    /// release the pool state lock **before** calling `establish` — the
    /// connect-failure branch inside `establish` re-locks `state` to give
    /// the slot back, and `std::sync::Mutex` is not reentrant, so a guard
    /// still held across the call deadlocks on the first `connect_fresh`
    /// failure (and every later checkout then blocks forever on that lock).
    ///
    /// An empty registry (fresh `probed_at`, zero servers) makes
    /// `connect_fresh` fail immediately with "order len 0" — no network, no
    /// probe — so the failure branch is reached deterministically. Each
    /// call runs on a worker thread awaited through a bounded channel: a
    /// regression fails these asserts instead of hanging the test binary.
    #[test]
    fn checkout_releases_state_lock_when_connect_fresh_fails() {
        let health = new_shared();
        *health.write().expect("health slot") = Some(TdxServerHealth::from_rtts(vec![]));
        let pool = TdxClientPool::with_health(health, 2);

        let (tx, rx) = std::sync::mpsc::channel();
        let p = pool.clone();
        std::thread::spawn(move || {
            let _ = tx.send(p.checkout().map(|_| ()));
        });
        let err = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("checkout must not deadlock on connect-fresh failure")
            .expect_err("empty server order must fail the checkout");
        assert!(
            format!("{err:#}").contains("no server connected"),
            "got: {err:#}"
        );

        // The failed checkout released its slot, so the second call reaches
        // the same failure branch cleanly instead of wedging the pool.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(pool.checkout_timeout(Duration::from_secs(1)).map(|_| ()));
        });
        let err = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("checkout_timeout must not deadlock on connect-fresh failure")
            .expect_err("empty server order must fail the bounded checkout too");
        assert!(
            format!("{err:#}").contains("no server connected"),
            "got: {err:#}"
        );
    }

    /// `checkout_timeout` on a fully-busy pool must fail fast with a
    /// pool-saturation error instead of parking on the `Condvar` forever.
    /// Both slots are marked checked out directly (crate-internal state, no
    /// network I/O) to simulate the saturation deterministically.
    #[test]
    fn checkout_timeout_errors_when_all_slots_busy() {
        let pool = TdxClientPool::with_health(new_shared(), 2);
        {
            let mut guard = pool.inner.state.lock().expect("pool state lock");
            guard.checked_out = pool.inner.max_size;
        }
        let t0 = Instant::now();
        let err = pool
            .checkout_timeout(Duration::from_millis(80))
            .err()
            .expect("exhausted pool must time out");
        let elapsed = t0.elapsed();
        assert!(
            elapsed >= Duration::from_millis(70),
            "must honor the wait, took {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "must not block indefinitely, took {elapsed:?}"
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("checkout timed out") && msg.contains("all 2 slots in use"),
            "error must name the real reason, got: {msg}"
        );
    }

    /// `checkout_timeout` reuses a pre-seeded idle session without touching
    /// the network, and the RAII drop returns it to the idle stack.
    #[test]
    fn checkout_timeout_reuses_idle_session_and_returns_it() {
        // A loopback session gives us a connected TdxClient with zero TDX
        // protocol traffic (from_stream skips the handshake).
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let addr = listener.local_addr().expect("local addr");
        let stream = TcpStream::connect(addr).expect("loopback connect");

        let pool = TdxClientPool::with_health(new_shared(), 1);
        pool.inner
            .state
            .lock()
            .expect("pool state lock")
            .idle
            .push(TdxClient::from_stream(stream));

        let mut conn = pool
            .checkout_timeout(Duration::from_secs(1))
            .expect("idle session must check out immediately");
        // Deref/DerefMut work on the guard (no I/O — just the borrow path).
        conn.set_simple_mode(true);
        drop(conn);

        let guard = pool.inner.state.lock().expect("pool state lock");
        assert_eq!(
            guard.idle.len(),
            1,
            "drop must return the session to the idle stack"
        );
        assert_eq!(guard.checked_out, 0);
    }

    /// `with_client_timeout` propagates the saturation error from the first
    /// checkout as an `Err` (callers degrade/skip) — and never blocks.
    #[test]
    fn with_client_timeout_propagates_pool_saturation() {
        let pool = TdxClientPool::with_health(new_shared(), 1);
        {
            let mut guard = pool.inner.state.lock().expect("pool state lock");
            guard.checked_out = pool.inner.max_size;
        }
        let t0 = Instant::now();
        let err = pool
            .with_client_timeout(
                Duration::from_millis(60),
                |_c: &mut TdxClient| -> Result<()> {
                    panic!("fetch closure must never run without a connection")
                },
            )
            .expect_err("saturated pool must fail the call");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "must not block indefinitely"
        );
        assert!(
            format!("{err:#}").contains("checkout timed out"),
            "got: {err:#}"
        );
    }
}
