//! Reusable connection pool for blocking [`TdxClient`] connections.
//!
//! Replaces per-symbol `TdxClientFactory::connect_fresh()` TCP+2-packet
//! handshakes during bulk market sync (~5,200 symbols) with a bounded pool of
//! warm long-lived `TdxClient` sessions checked out across worker threads.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex};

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
                        Err(second_err.context(format!("after pool retry (initial: {first_err:#})")))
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
    use crate::health::new_shared;

    #[test]
    fn pool_clamps_max_size_at_one() {
        let pool = TdxClientPool::with_health(new_shared(), 0);
        assert_eq!(pool.max_size(), 1);
    }
}
