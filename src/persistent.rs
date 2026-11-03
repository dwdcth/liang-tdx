//! [`TdxPersistentClient`] — long-lived-connection quasi-realtime mode
//! (2026-11-03 双模式定稿的"长连"侧；短连批量下载见 [`crate::factory`]).
//!
//! TDX has **no server-side push**: "realtime" here means one persistent
//! TCP connection reused across requests + idle heartbeat + fast polling
//! (target 3s ticks vs the 60s short-connection refresher). The tradeoff
//! table lives in `docs/persistent-mode.md`.
//!
//! ## Layering (who owns what)
//!
//! - Connection acquisition is delegated to a [`ConnectProvider`] — in
//!   production [`FactoryConnectProvider`], which is just
//!   [`TdxClientFactory::connect_fresh`]. The persistent layer therefore
//!   **shares** the factory's health-probe cache and server blacklist
//!   instead of running its own (不另起炉灶).
//! - The inner [`TdxClient`] keeps its built-in cross-server retry; this
//!   layer adds episode-level reconnection *on top*: a failed request
//!   marks the link down, a bounded episode of re-establishments with
//!   exponential backoff follows, and an exhausted episode degrades to
//!   per-use factory connections (降级不断服) until a one-shot success is
//!   promoted back to long mode (self-healing).
//! - Requests are strictly serialized over the single connection (client
//!   mutex). injoyai-style MsgID multiplexing was evaluated and rejected —
//!   see `docs/injoyai-comparison.md` §5 (同步阻塞够用).
//!
//! ## Heartbeat
//!
//! A background thread wakes at `heartbeat_interval / 4` (min 1ms, max 1s)
//! and, only when the link is up AND idle for `heartbeat_interval`, sends a
//! lightweight `get_security_count` keepalive. A 3s polling loop never
//! idles that long — the heartbeat only covers the idle gaps.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};

use crate::client::TdxClient;
use crate::factory::TdxClientFactory;
use crate::types::{Market, Quote};

/// Knobs for [`TdxPersistentClient`]. Defaults: 30s heartbeat, 2 reconnect
/// attempts per episode, 500ms→8s exponential backoff, 60s degrade cooldown.
#[derive(Debug, Clone)]
pub struct PersistentConfig {
    /// Idle window after which the heartbeat thread sends a keepalive.
    pub heartbeat_interval: Duration,
    /// Re-establish attempts per reconnect episode (>= 1).
    pub reconnect_attempts: u32,
    /// Backoff before the first re-establish attempt; doubles per attempt.
    pub reconnect_base_backoff: Duration,
    /// Upper bound of the exponential backoff sequence.
    pub reconnect_max_backoff: Duration,
    /// How long the client stays in [`LinkState::Degraded`] (per-use
    /// factory connections only, no episode) after an exhausted episode.
    pub degrade_cooldown: Duration,
}

impl Default for PersistentConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval: Duration::from_secs(30),
            reconnect_attempts: 2,
            reconnect_base_backoff: Duration::from_millis(500),
            reconnect_max_backoff: Duration::from_secs(8),
            degrade_cooldown: Duration::from_secs(60),
        }
    }
}

/// Long-connection lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkState {
    /// The shared connection is believed alive; requests go through it.
    Connected,
    /// Connection lost; the next request runs a reconnect episode.
    Down,
    /// Episode exhausted recently — serve via per-use fresh connections
    /// (`ConnectProvider::establish` one-shot + promote on success) until
    /// the cooldown passes, then episodes resume.
    Degraded,
}

/// Observable counters (smoke / ops aid). `handshakes` counting successful
/// `establish` calls is the "connection reuse" metric: a stable persistent
/// session keeps it at exactly 1.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistentStats {
    /// `execute` calls (fast path + episode + degraded all count once).
    pub requests: u64,
    /// Episode re-establishments that installed a new long connection.
    pub reconnects: u64,
    /// Requests served through a degraded one-shot connection.
    pub degraded_fallbacks: u64,
    /// Idle keepalives sent by the heartbeat thread.
    pub heartbeats: u64,
    /// Successful `ConnectProvider::establish` calls (initial + episodes +
    /// degraded one-shots).
    pub handshakes: u64,
    /// Failed `ConnectProvider::establish` calls.
    pub establish_failures: u64,
}

/// Source of new connections for the persistent layer.
///
/// Production uses [`FactoryConnectProvider`]; tests inject a scripted
/// provider around a local fake TDX server (see the test module).
pub trait ConnectProvider: Send + Sync {
    /// Open a new connection and complete the setup handshake.
    fn establish(&self) -> Result<TdxClient>;
}

/// Production [`ConnectProvider`]: every establishment goes through
/// [`TdxClientFactory::connect_fresh`], so the persistent layer shares the
/// factory's cached health ordering and its 30-min server blacklist.
pub struct FactoryConnectProvider {
    factory: TdxClientFactory,
}

impl FactoryConnectProvider {
    /// Wrap a factory (clone is cheap — one `Arc`).
    pub fn new(factory: TdxClientFactory) -> Self {
        Self { factory }
    }
}

impl ConnectProvider for FactoryConnectProvider {
    fn establish(&self) -> Result<TdxClient> {
        self.factory.connect_fresh()
    }
}

/// Backoff before re-establish `attempt` (1-based): `base * 2^(attempt-1)`
/// capped at `cap`. Pure — unit-tested without sleeping.
pub fn backoff_before(base: Duration, cap: Duration, attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(16);
    base.saturating_mul(1u32 << shift).min(cap)
}

/// True when `now - last_activity >= interval` — the idle-heartbeat trigger.
/// Pure — unit-tested without the network.
pub fn heartbeat_due(last_activity: Instant, now: Instant, interval: Duration) -> bool {
    now.duration_since(last_activity) >= interval
}

struct Link {
    state: LinkState,
    degraded_until: Option<Instant>,
    last_activity: Instant,
}

struct Inner {
    provider: Arc<dyn ConnectProvider>,
    config: PersistentConfig,
    /// The shared long connection. Lock order: episode > client > link —
    /// never take `client` while holding `link`.
    client: Mutex<TdxClient>,
    link: Mutex<Link>,
    stats: Mutex<PersistentStats>,
    /// Serializes reconnect episodes so two failing requests don't run
    /// overlapping establish/backoff sequences. Held across episode sleeps
    /// (the client lock is NOT).
    episode: Mutex<()>,
    heartbeat_running: AtomicBool,
}

/// Long-lived TDX connection with heartbeat, reconnection and degrade
/// fallback. Clone is cheap (one `Arc`); clones share one connection.
#[derive(Clone)]
pub struct TdxPersistentClient {
    inner: Arc<Inner>,
}

fn lock_ok<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl TdxPersistentClient {
    /// Build around a [`TdxClientFactory`] (shared health cache + factory
    /// blacklist) with default config. Not connected until [`Self::connect`].
    pub fn new(factory: TdxClientFactory) -> Self {
        Self::with_connect_provider(
            Arc::new(FactoryConnectProvider::new(factory)),
            PersistentConfig::default(),
        )
    }

    /// Build with custom config around a factory.
    pub fn with_config(factory: TdxClientFactory, config: PersistentConfig) -> Self {
        Self::with_connect_provider(Arc::new(FactoryConnectProvider::new(factory)), config)
    }

    /// Build around an arbitrary [`ConnectProvider`] (mock / testing entry).
    pub fn with_connect_provider(
        provider: Arc<dyn ConnectProvider>,
        config: PersistentConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                provider,
                config,
                client: Mutex::new(TdxClient::new()),
                link: Mutex::new(Link {
                    state: LinkState::Down,
                    degraded_until: None,
                    last_activity: Instant::now(),
                }),
                stats: Mutex::new(PersistentStats::default()),
                episode: Mutex::new(()),
                heartbeat_running: AtomicBool::new(false),
            }),
        }
    }

    /// Config snapshot.
    pub fn config(&self) -> &PersistentConfig {
        &self.inner.config
    }

    /// Current link state.
    pub fn state(&self) -> LinkState {
        lock_ok(&self.inner.link).state
    }

    /// Counters snapshot.
    pub fn stats(&self) -> PersistentStats {
        lock_ok(&self.inner.stats).clone()
    }

    /// Establish the long connection and start the heartbeat thread.
    /// Idempotent-ish: calling it again replaces the connection and never
    /// spawns a second heartbeat thread.
    pub fn connect(&self) -> Result<()> {
        let fresh = self
            .inner
            .provider
            .establish()
            .map_err(|e| anyhow!("persistent TDX: initial connection failed: {e:#}"))?;
        {
            let mut stats = lock_ok(&self.inner.stats);
            stats.handshakes += 1;
        }
        self.install(fresh);
        tracing::info!(
            "persistent TDX client connected (heartbeat every {:?})",
            self.inner.config.heartbeat_interval
        );
        self.spawn_heartbeat();
        Ok(())
    }

    /// Install `client` as the new shared long connection.
    fn install(&self, client: TdxClient) {
        *lock_ok(&self.inner.client) = client;
        let mut link = lock_ok(&self.inner.link);
        link.state = LinkState::Connected;
        link.degraded_until = None;
        link.last_activity = Instant::now();
    }

    /// Mark the link down (idempotent; keeps any active degrade cooldown).
    fn mark_down(&self) {
        let mut link = lock_ok(&self.inner.link);
        if link.state == LinkState::Connected {
            link.state = LinkState::Down;
            tracing::warn!("persistent TDX: link marked down after request failure");
        }
    }

    /// Serve one request on the live long connection. Returns `None` when
    /// the link is not [`LinkState::Connected`]; `Some(Err)` additionally
    /// marks the link down so the caller starts an episode.
    fn try_serve<R, F>(&self, f: &mut F) -> Option<Result<R>>
    where
        F: FnMut(&mut TdxClient) -> Result<R>,
    {
        let mut guard = lock_ok(&self.inner.client);
        if lock_ok(&self.inner.link).state != LinkState::Connected {
            return None;
        }
        lock_ok(&self.inner.link).last_activity = Instant::now();
        let out = f(&mut guard);
        drop(guard);
        if out.is_err() {
            self.mark_down();
        }
        Some(out)
    }

    /// Run one request against the persistent connection — the single
    /// entry point through which **every** [`TdxClient`] `fetch_*` method
    /// is reachable (chosen over 25 forwarding stubs / `Deref`, which
    /// would bypass the reconnect logic).
    ///
    /// Path: serve on the live connection → on failure a reconnect episode
    /// (≤ [`PersistentConfig::reconnect_attempts`] establishments with
    /// exponential backoff, serialized across threads, each successful
    /// establishment installed as the new long connection and the request
    /// retried on it) → on exhaustion degrade to a per-use factory
    /// connection for **this** request (降级不断服) and promote it back to
    /// long mode on success. During the degrade cooldown later requests
    /// skip the episode and go straight to the one-shot path.
    pub fn execute<R, F>(&self, mut f: F) -> Result<R>
    where
        F: FnMut(&mut TdxClient) -> Result<R>,
    {
        lock_ok(&self.inner.stats).requests += 1;

        // Fast path: the live long connection.
        if let Some(Ok(v)) = self.try_serve(&mut f) {
            return Ok(v);
        }

        // Episode (serialized; client lock NOT held during backoff sleeps).
        let _episode = lock_ok(&self.inner.episode);
        // Double-check: another thread may have reconnected while we waited.
        if let Some(Ok(v)) = self.try_serve(&mut f) {
            return Ok(v);
        }

        let cfg = &self.inner.config;
        let in_cooldown = lock_ok(&self.inner.link)
            .degraded_until
            .is_some_and(|t| Instant::now() < t);

        let mut last_err: Option<anyhow::Error> = None;
        if !in_cooldown {
            let attempts = cfg.reconnect_attempts.max(1);
            for attempt in 1..=attempts {
                std::thread::sleep(backoff_before(
                    cfg.reconnect_base_backoff,
                    cfg.reconnect_max_backoff,
                    attempt,
                ));
                match self.inner.provider.establish() {
                    Ok(fresh) => {
                        lock_ok(&self.inner.stats).handshakes += 1;
                        lock_ok(&self.inner.stats).reconnects += 1;
                        self.install(fresh);
                        tracing::info!(
                            "persistent TDX: reconnected (episode attempt {attempt}/{attempts})"
                        );
                        if let Some(Ok(v)) = self.try_serve(&mut f) {
                            return Ok(v);
                        }
                        // Fresh connection also failed — next attempt.
                    }
                    Err(e) => {
                        lock_ok(&self.inner.stats).establish_failures += 1;
                        tracing::warn!(
                            "persistent TDX: re-establish {attempt}/{attempts} failed: {e:#}"
                        );
                        last_err = Some(e);
                    }
                }
            }
            // Episode exhausted → degrade with cooldown.
            let mut link = lock_ok(&self.inner.link);
            link.state = LinkState::Degraded;
            link.degraded_until = Some(Instant::now() + cfg.degrade_cooldown);
            tracing::warn!(
                "persistent TDX: reconnect episode exhausted after {attempts} attempts; \
                 degrading to per-use factory connections for {:?}",
                cfg.degrade_cooldown
            );
        }

        // Degraded one-shot: serve this request on a fresh per-use
        // connection; on success promote it back to long mode (self-heal).
        match self.inner.provider.establish() {
            Ok(mut one_shot) => {
                lock_ok(&self.inner.stats).handshakes += 1;
                match f(&mut one_shot) {
                    Ok(v) => {
                        lock_ok(&self.inner.stats).degraded_fallbacks += 1;
                        tracing::info!(
                            "persistent TDX: degraded one-shot succeeded — promoting to long mode"
                        );
                        self.install(one_shot);
                        Ok(v)
                    }
                    Err(e) => Err(anyhow!(
                        "persistent TDX: degraded one-shot request failed: {e:#}"
                    )),
                }
            }
            Err(e) => {
                lock_ok(&self.inner.stats).establish_failures += 1;
                Err(anyhow!(
                    "persistent TDX: degraded one-shot could not connect (episode: {}): {e:#}",
                    last_err
                        .map(|e| format!("{e:#}"))
                        .unwrap_or_else(|| "skipped (cooldown)".into())
                ))
            }
        }
    }

    /// Spawn the idle-heartbeat thread (once per client). Holds a
    /// [`Weak`], so dropping every clone of the client stops the thread
    /// within one poll tick.
    fn spawn_heartbeat(&self) {
        if self
            .inner
            .heartbeat_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return; // already running
        }
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        let interval = self.inner.config.heartbeat_interval;
        let poll = interval
            .min(Duration::from_secs(1))
            .max(Duration::from_millis(1));
        if let Err(e) = std::thread::Builder::new()
            .name("tdx-persistent-heartbeat".into())
            .spawn(move || Self::heartbeat_loop(weak, interval, poll))
        {
            tracing::warn!("persistent TDX: failed to spawn heartbeat thread: {e}");
        }
    }

    /// Keepalive loop: only fires when the link is up AND idle past
    /// `interval`. A failure marks the link down (the next `execute` owns
    /// reconnection); it never runs an episode itself.
    fn heartbeat_loop(weak: Weak<Inner>, interval: Duration, poll: Duration) {
        loop {
            std::thread::sleep(poll);
            let Some(inner) = weak.upgrade() else { return };
            let (state, last_activity) = {
                let link = lock_ok(&inner.link);
                (link.state, link.last_activity)
            };
            if state != LinkState::Connected {
                continue;
            }
            if !heartbeat_due(last_activity, Instant::now(), interval) {
                continue;
            }
            let res = lock_ok(&inner.client).fetch_security_count(Market::SZ);
            lock_ok(&inner.stats).heartbeats += 1;
            lock_ok(&inner.link).last_activity = Instant::now();
            match res {
                Ok(n) => tracing::debug!("persistent TDX heartbeat ok (SZ count = {n})"),
                Err(e) => {
                    tracing::warn!("persistent TDX heartbeat failed: {e:#} — marking link down");
                    let mut link = lock_ok(&inner.link);
                    if link.state == LinkState::Connected {
                        link.state = LinkState::Down;
                    }
                }
            }
        }
    }

    /// High-frequency polling watcher on a dedicated thread.
    ///
    /// Every `interval` the thread calls `poll` through [`Self::execute`]
    /// (so every tick enjoys the same reconnect/degrade semantics; ticks
    /// are strictly serial on the one connection — no multiplexing, per
    /// the MsgID rejection in `docs/injoyai-comparison.md` §5). `on_data`
    /// runs on that same thread; a failing tick is logged and skipped, the
    /// loop keeps ticking. Dropping the returned [`WatchHandle`] (or
    /// calling [`WatchHandle::stop`]) stops the thread; dropping every
    /// clone of the client stops it too.
    ///
    /// Generic so tests can watch any `fetch_*` result without synthesizing
    /// wire payloads; [`Self::watch_quotes`] is the quotes convenience.
    pub fn watch<T, P, C>(&self, name: &str, interval: Duration, poll: P, on_data: C) -> WatchHandle
    where
        T: Send + 'static,
        P: Fn(&mut TdxClient) -> Result<T> + Send + 'static,
        C: Fn(&T) + Send + 'static,
    {
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let thread_name = format!("tdx-watch-{name}");
        let log_name = thread_name.clone();
        let thread = std::thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                loop {
                    if stop_flag.load(Ordering::Relaxed) {
                        return;
                    }
                    let Some(inner) = weak.upgrade() else { return };
                    let client = TdxPersistentClient { inner };
                    let tick = client.execute(|c| poll(c));
                    drop(client);
                    match tick {
                        Ok(data) => on_data(&data),
                        Err(e) => tracing::warn!("[{log_name}] tick failed: {e:#}"),
                    }
                    // Sleep the interval in small increments so stop()
                    // joins quickly instead of waiting a full tick.
                    let deadline = Instant::now() + interval;
                    while Instant::now() < deadline {
                        if stop_flag.load(Ordering::Relaxed) {
                            return;
                        }
                        std::thread::sleep(interval.min(Duration::from_millis(25)));
                    }
                }
            });
        match thread {
            Ok(h) => WatchHandle {
                stop,
                join: Mutex::new(Some(h)),
            },
            Err(e) => {
                tracing::error!("persistent TDX: failed to spawn watch thread: {e}");
                WatchHandle {
                    stop,
                    join: Mutex::new(None),
                }
            }
        }
    }

    /// Poll level-1 quotes for `symbols` every `interval` (default target:
    /// 3s), invoking `on_quotes` with each result on the watcher thread.
    /// See [`Self::watch`] for lifecycle semantics.
    pub fn watch_quotes<C>(
        &self,
        symbols: &[(Market, &str)],
        interval: Duration,
        on_quotes: C,
    ) -> WatchHandle
    where
        C: Fn(&[Quote]) + Send + 'static,
    {
        let owned: Vec<(Market, String)> = symbols
            .iter()
            .map(|(m, code)| (*m, code.to_string()))
            .collect();
        let name = owned
            .iter()
            .map(|(_, c)| c.as_str())
            .collect::<Vec<_>>()
            .join("/");
        self.watch(
            &format!("quotes:{name}"),
            interval,
            move |c| {
                let refs: Vec<(Market, &str)> =
                    owned.iter().map(|(m, code)| (*m, code.as_str())).collect();
                c.fetch_quotes(&refs)
            },
            move |quotes: &Vec<Quote>| on_quotes(quotes.as_slice()),
        )
    }
}

/// Stop handle for a watcher thread. Dropping it stops the thread.
#[derive(Debug)]
pub struct WatchHandle {
    stop: Arc<AtomicBool>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl WatchHandle {
    /// Signal the watcher to stop and wait for its thread to exit.
    /// Idempotent; returns instantly if already stopped.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = lock_ok(&self.join).take() {
            let _ = h.join();
        }
    }

    /// Whether stop was requested (the thread may still be joining).
    pub fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }
}

impl Drop for WatchHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol;
    use std::collections::VecDeque;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::sync::atomic::AtomicU64;

    // ---------- pure helpers ----------

    #[test]
    fn backoff_doubles_then_caps() {
        let base = Duration::from_millis(500);
        let cap = Duration::from_secs(8);
        assert_eq!(backoff_before(base, cap, 1), Duration::from_millis(500));
        assert_eq!(backoff_before(base, cap, 2), Duration::from_secs(1));
        assert_eq!(backoff_before(base, cap, 3), Duration::from_secs(2));
        assert_eq!(backoff_before(base, cap, 5), Duration::from_secs(8));
        // 500ms * 2^5 = 16s → capped at 8s; and stays there.
        assert_eq!(backoff_before(base, cap, 6), Duration::from_secs(8));
        assert_eq!(backoff_before(base, cap, 40), Duration::from_secs(8));
    }

    #[test]
    fn heartbeat_due_boundary() {
        let t0 = Instant::now();
        let interval = Duration::from_secs(30);
        assert!(!heartbeat_due(t0, t0 + Duration::from_secs(29), interval));
        assert!(heartbeat_due(t0, t0 + Duration::from_secs(30), interval));
        assert!(heartbeat_due(t0, t0 + Duration::from_secs(300), interval));
    }

    // ---------- fake TDX server + scripted provider ----------

    /// Minimal in-process TDX server: completes the 2-packet setup
    /// handshake and answers every 18-byte `get_security_count` request
    /// with a fixed count. `kill_first_after` closes the FIRST accepted
    /// connection after that many served data requests (0 = right after
    /// the handshake); later connections are never killed.
    struct FakeTdxServer {
        addr: SocketAddr,
        accepted: Arc<AtomicU64>,
        data_requests: Arc<AtomicU64>,
    }

    impl FakeTdxServer {
        const COUNT_REPLY: u16 = 0x0AB1;

        fn spawn(kill_first_after: Option<u32>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake TDX server");
            let addr = listener.local_addr().unwrap();
            let accepted = Arc::new(AtomicU64::new(0));
            let data_requests = Arc::new(AtomicU64::new(0));
            let acc = accepted.clone();
            let reqs = data_requests.clone();
            std::thread::Builder::new()
                .name("fake-tdx-server".into())
                .spawn(move || {
                    for conn in listener.incoming() {
                        let Ok(mut stream) = conn else { continue };
                        let ordinal = acc.fetch_add(1, Ordering::Relaxed) + 1;
                        let reqs = reqs.clone();
                        let kill = kill_first_after.filter(|_| ordinal == 1);
                        std::thread::spawn(move || {
                            if !FakeTdxServer::serve_conn(&mut stream, kill, &reqs) {
                                let _ = stream.shutdown(std::net::Shutdown::Both);
                            }
                        });
                    }
                })
                .expect("spawn fake server thread");
            Self {
                addr,
                accepted,
                data_requests,
            }
        }

        fn accepted(&self) -> u64 {
            self.accepted.load(Ordering::Relaxed)
        }

        fn data_requests(&self) -> u64 {
            self.data_requests.load(Ordering::Relaxed)
        }

        /// Serve one connection. Returns false when the connection should
        /// be dropped (killed) so the caller can hard-close the socket.
        fn serve_conn(stream: &mut TcpStream, kill_after: Option<u32>, reqs: &AtomicU64) -> bool {
            fn read_n(stream: &mut TcpStream, n: usize) -> bool {
                let mut buf = vec![0u8; n];
                let mut got = 0;
                while got < n {
                    match stream.read(&mut buf[got..]) {
                        Ok(0) | Err(_) => return false,
                        Ok(k) => got += k,
                    }
                }
                true
            }
            // Handshake: both packets get a 16B all-zero header (body len 0
            // — send_setup only reads the length field, not the body).
            if !read_n(stream, protocol::SETUP_CMD1.len()) {
                return true;
            }
            let _ = stream.write_all(&[0u8; 16]);
            if !read_n(stream, protocol::SETUP_CMD2.len()) {
                return true;
            }
            let _ = stream.write_all(&[0u8; 16]);
            if kill_after == Some(0) {
                return false; // die right after the handshake
            }

            let mut served: u32 = 0;
            loop {
                // get_security_count request is exactly 18 bytes.
                if !read_n(stream, 18) {
                    return true;
                }
                reqs.fetch_add(1, Ordering::Relaxed);
                served += 1;
                // 16B header: RSP prefix + pad + zip=2 + unzip=2 (no
                // compression), then the 2-byte count body.
                let hdr = [0xB1, 0xCB, 0x74, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 2, 0];
                if stream.write_all(&hdr).is_err() {
                    return true;
                }
                if stream.write_all(&Self::COUNT_REPLY.to_le_bytes()).is_err() {
                    return true;
                }
                // Kill AFTER replying to request `k`: the client's next
                // request on this connection then hits EOF.
                if kill_after == Some(served) {
                    return false;
                }
            }
        }
    }

    /// Establish provider against [`FakeTdxServer`] with a scripted
    /// success/failure sequence (empty script = always succeed). Every
    /// established client is in simple mode so transport errors propagate
    /// immediately (no inner cross-server retry against the fake).
    struct ScriptedProvider {
        addr: SocketAddr,
        script: Mutex<VecDeque<bool>>,
        calls: AtomicU64,
    }

    impl ScriptedProvider {
        fn new(addr: SocketAddr) -> Arc<Self> {
            Arc::new(Self {
                addr,
                script: Mutex::new(VecDeque::new()),
                calls: AtomicU64::new(0),
            })
        }

        /// Script the next `n` establish results.
        fn next(&self, results: &[bool]) {
            self.script.lock().unwrap().extend(results.iter().copied());
        }

        fn calls(&self) -> u64 {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl ConnectProvider for ScriptedProvider {
        fn establish(&self) -> Result<TdxClient> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let ok = self.script.lock().unwrap().pop_front().unwrap_or(true);
            if !ok {
                return Err(anyhow!("scripted establish failure"));
            }
            let mut stream = TcpStream::connect(self.addr)?;
            stream.set_nodelay(true)?;
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            stream.set_write_timeout(Some(Duration::from_secs(2)))?;
            protocol::send_setup(&mut stream)?;
            let mut client = TdxClient::from_stream(stream);
            client.set_simple_mode(true);
            Ok(client)
        }
    }

    fn test_config() -> PersistentConfig {
        PersistentConfig {
            heartbeat_interval: Duration::from_secs(3600), // heartbeat off by default in tests
            reconnect_attempts: 2,
            reconnect_base_backoff: Duration::from_millis(1),
            reconnect_max_backoff: Duration::from_millis(4),
            degrade_cooldown: Duration::from_secs(60),
        }
    }

    fn count_of(client: &TdxPersistentClient) -> u16 {
        client
            .execute(|c| c.fetch_security_count(Market::SZ))
            .expect("fetch_security_count")
    }

    // ---------- state machine ----------

    #[test]
    fn initial_state_is_down_and_execute_reuses_one_connection() {
        let server = FakeTdxServer::spawn(None);
        let provider = ScriptedProvider::new(server.addr);
        let client = TdxPersistentClient::with_connect_provider(provider, test_config());
        assert_eq!(client.state(), LinkState::Down);
        client.connect().expect("connect");
        assert_eq!(client.state(), LinkState::Connected);

        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY);
        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY);
        // Connection reuse: exactly ONE accept, ONE handshake, 2 requests.
        assert_eq!(server.accepted(), 1);
        assert_eq!(server.data_requests(), 2);
        let stats = client.stats();
        assert_eq!(stats.handshakes, 1);
        assert_eq!(stats.requests, 2);
        assert_eq!(stats.reconnects, 0);
        assert_eq!(stats.degraded_fallbacks, 0);
        assert_eq!(client.state(), LinkState::Connected);
    }

    #[test]
    fn transport_failure_triggers_reconnect_episode() {
        // First connection serves exactly 1 request, then dies.
        let server = FakeTdxServer::spawn(Some(1));
        let provider = ScriptedProvider::new(server.addr);
        let client = TdxPersistentClient::with_connect_provider(provider, test_config());
        client.connect().expect("connect");

        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY); // kills conn 1
        // Next request: fails on the dead conn → episode establishes conn 2
        // → served on it.
        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY);
        assert_eq!(server.accepted(), 2);
        let stats = client.stats();
        assert_eq!(stats.handshakes, 2, "initial + episode re-establish");
        assert_eq!(stats.reconnects, 1);
        assert_eq!(
            stats.degraded_fallbacks, 0,
            "episode succeeded — no degrade"
        );
        assert_eq!(client.state(), LinkState::Connected);
    }

    #[test]
    fn exhausted_episode_degrades_then_self_heals() {
        // First connection dies right after the handshake; the episode's 2
        // establishes are scripted to fail; the degraded one-shot succeeds
        // and must be PROMOTED back to long mode.
        let server = FakeTdxServer::spawn(Some(0));
        let provider = ScriptedProvider::new(server.addr);
        let client = TdxPersistentClient::with_connect_provider(provider.clone(), test_config());
        client.connect().expect("connect");
        provider.next(&[false, false]); // episode attempts 1..2 fail

        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY);
        let stats = client.stats();
        assert_eq!(stats.reconnects, 0, "no episode establishment succeeded");
        assert_eq!(stats.degraded_fallbacks, 1);
        assert_eq!(stats.establish_failures, 2);
        assert_eq!(client.state(), LinkState::Connected, "one-shot promoted");

        // The promoted connection now serves on the fast path — no new
        // fallbacks, no new handshakes.
        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY);
        let stats = client.stats();
        assert_eq!(stats.degraded_fallbacks, 1, "fast path — no new fallback");
        assert_eq!(stats.handshakes, 2, "initial + one-shot only");
        assert_eq!(client.state(), LinkState::Connected);
        // Initial + one-shot = 2 accepted connections, 0 from episodes.
        assert_eq!(server.accepted(), 2);
    }

    #[test]
    fn total_outage_errors_then_cooldown_serves_via_one_shot() {
        let server = FakeTdxServer::spawn(Some(0));
        let provider = ScriptedProvider::new(server.addr);
        let client = TdxPersistentClient::with_connect_provider(provider.clone(), test_config());
        client.connect().expect("connect");
        provider.next(&[false, false, false]); // episode ×2 + one-shot all fail

        let err = client
            .execute(|c| c.fetch_security_count(Market::SZ))
            .expect_err("everything fails");
        assert!(err.to_string().contains("degraded"), "got: {err:#}");
        assert_eq!(client.state(), LinkState::Degraded);
        let stats = client.stats();
        assert_eq!(stats.establish_failures, 3);
        assert_eq!(stats.degraded_fallbacks, 0, "one-shot never succeeded");

        // Cooldown active → the next request skips the episode entirely
        // (no new establish failures) and is served by a one-shot, which
        // succeeds against the now-recovered provider and promotes.
        assert_eq!(count_of(&client), FakeTdxServer::COUNT_REPLY);
        let stats = client.stats();
        assert_eq!(stats.establish_failures, 3, "cooldown skipped the episode");
        assert_eq!(stats.reconnects, 0);
        assert_eq!(stats.degraded_fallbacks, 1);
        assert_eq!(client.state(), LinkState::Connected);
        // initial + episode ×2 + failed one-shot + recovered one-shot.
        assert_eq!(provider.calls(), 5);
    }

    // ---------- heartbeat ----------

    #[test]
    fn heartbeat_fires_when_idle_and_keeps_single_connection() {
        let server = FakeTdxServer::spawn(None);
        let provider = ScriptedProvider::new(server.addr);
        let mut cfg = test_config();
        cfg.heartbeat_interval = Duration::from_millis(80);
        let client = TdxPersistentClient::with_connect_provider(provider, cfg);
        client.connect().expect("connect");

        std::thread::sleep(Duration::from_millis(500));
        let stats = client.stats();
        assert!(
            stats.heartbeats >= 2,
            "idle heartbeat must fire repeatedly: {stats:?}"
        );
        assert_eq!(stats.handshakes, 1, "heartbeat must NOT reconnect");
        assert_eq!(server.accepted(), 1);
        assert!(server.data_requests() >= 2);
        assert_eq!(client.state(), LinkState::Connected);
    }

    // ---------- watch ----------

    #[test]
    fn watch_ticks_repeatedly_and_stops_cleanly() {
        let server = FakeTdxServer::spawn(None);
        let provider = ScriptedProvider::new(server.addr);
        let client = TdxPersistentClient::with_connect_provider(provider, test_config());
        client.connect().expect("connect");

        let ticks = Arc::new(AtomicU64::new(0));
        let ticks_cb = ticks.clone();
        let handle = client.watch(
            "count",
            Duration::from_millis(30),
            |c| c.fetch_security_count(Market::SZ),
            move |n| {
                assert_eq!(*n, FakeTdxServer::COUNT_REPLY);
                ticks_cb.fetch_add(1, Ordering::Relaxed);
            },
        );
        std::thread::sleep(Duration::from_millis(250));
        let observed = ticks.load(Ordering::Relaxed);
        assert!(observed >= 3, "watch must tick repeatedly: {observed}");
        handle.stop();
        assert!(handle.is_stopped());
        let settled = ticks.load(Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            ticks.load(Ordering::Relaxed),
            settled,
            "no ticks after stop()"
        );

        // Dropping every client clone stops the watcher too (Weak upgrade).
        let ticks2 = Arc::new(AtomicU64::new(0));
        let ticks2_cb = ticks2.clone();
        let weak_client: TdxPersistentClient = client.clone();
        let handle2 = weak_client.watch(
            "count2",
            Duration::from_millis(20),
            |c| c.fetch_security_count(Market::SZ),
            move |_| {
                ticks2_cb.fetch_add(1, Ordering::Relaxed);
            },
        );
        drop(client);
        drop(weak_client);
        std::thread::sleep(Duration::from_millis(150));
        let after_drop = ticks2.load(Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            ticks2.load(Ordering::Relaxed),
            after_drop,
            "watcher exits once the client is fully dropped"
        );
        handle2.stop(); // idempotent no-op; also Drop-safe
    }

    #[test]
    fn clones_share_state() {
        let server = FakeTdxServer::spawn(None);
        let provider = ScriptedProvider::new(server.addr);
        let client = TdxPersistentClient::with_connect_provider(provider, test_config());
        let clone = client.clone();
        client.connect().expect("connect");
        assert_eq!(clone.state(), LinkState::Connected);
        assert_eq!(count_of(&clone), FakeTdxServer::COUNT_REPLY);
        assert_eq!(client.stats().requests, 1);
    }
}
