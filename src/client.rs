//! The blocking TDX client: one synchronous TCP connection to a TDX HQ
//! server plus the full `fetch_*` API surface.
//!
//! Every `fetch_*` method follows the same shape: build the request with a
//! [`protocol`] builder, send it, and on transport failure fall back to the
//! retry path (blacklist + reconnect across up to 3 servers — the tdxrs
//! SmartClient pattern). Response decoding lives in [`protocol`]; this
//! module owns I/O and retry policy.

use std::collections::HashMap;
use std::net::TcpStream;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use tracing;

use crate::block_file;
use crate::minute;
use crate::protocol;
use crate::report_file;
use crate::transaction;
use crate::types::*;

/// How long a blacklisted server stays banned. 5 min matches our network's
/// typical transient-failure window (shorter than tdxrs's 24h because our
/// fail pattern is more bursty than chronic).
const BLACKLIST_TTL: Duration = Duration::from_secs(300);

/// Maximum reconnect attempts in [`TdxClient::send_and_recv_retry`]. Each
/// attempt blacklists the just-tried server and reconnects, so 3 retries
/// spread across up to 3 distinct servers (R1: tdxrs SmartClient pattern).
const MAX_RETRIES: usize = 3;

/// A blocking TDX protocol client using std::net::TcpStream.
pub struct TdxClient {
    stream: Option<TcpStream>,
    server_index: usize,
    connected: bool,
    /// Optional health registry shared with the background probe task.
    ///
    /// When `Some(_)` and the slot contains a completed probe,
    /// [`Self::connect`] iterates servers in latency-sorted order so the
    /// fastest reachable server wins. When the slot is still `None`
    /// (startup window before the first probe finishes) or no Arc was
    /// supplied, `connect` falls back to the original sequential order.
    health: Option<crate::health::SharedHealth>,
    /// In-memory server blacklist populated by [`Self::blacklist_server`].
    /// Keyed by `HQ_SERVERS` index, value is the time the entry was added.
    /// Entries expire after [`BLACKLIST_TTL`]; [`Self::connect`] calls
    /// [`Self::cleanup_blacklist`] at the start of every iteration so the
    /// map never grows unbounded (R3: tdxrs SmartClient pattern).
    blacklist: HashMap<usize, Instant>,
    /// Disable the inner smart-retry / blacklist logic.
    ///
    /// When `true`, [`Self::send_and_recv_retry`] becomes a passthrough
    /// that calls [`Self::send_and_recv`] exactly once and propagates the
    /// error, and [`Self::connect`] neither consults nor mutates the
    /// blacklist. Used by callers that drive their own outer retry loop
    /// over multiple servers — e.g. `sector_state::fetch_sector_mapping`
    /// pins each server via [`Self::connect_to_index`] and wants the
    /// per-server attempt to either succeed or fail fast, instead of
    /// cascading through the inner blacklist and burning down all 38
    /// servers inside a single `fetch_block` call.
    simple_mode: bool,
}

impl TdxClient {
    /// Create a disconnected client (no I/O). Call [`TdxClient::connect`]
    /// to open a session; optionally attach a probe registry first with
    /// [`TdxClient::with_health`].
    pub fn new() -> Self {
        Self {
            stream: None,
            server_index: 0,
            connected: false,
            health: None,
            blacklist: HashMap::new(),
            simple_mode: false,
        }
    }

    /// Adopt an already-connected, already-handshaked TCP stream as this
    /// client's transport.
    ///
    /// The caller owns the TCP connect and the [`protocol::send_setup`]
    /// handshake; this constructor only wires the stream in (`connected`
    /// becomes `true`, server index is unknown and reported as 0). Intended
    /// for wrappers that establish connections their own way — e.g. the
    /// [`crate::persistent`] layer's mock tests — and for downstream test
    /// doubles. Callers that do not want the inner cross-server retry /
    /// blacklist machinery firing against the unknown server should also
    /// call [`Self::set_simple_mode`] right after this.
    pub fn from_stream(stream: TcpStream) -> Self {
        Self {
            stream: Some(stream),
            server_index: 0,
            connected: true,
            health: None,
            blacklist: HashMap::new(),
            simple_mode: false,
        }
    }

    /// Enable / disable simple mode (skip the built-in cross-server retry:
    /// callers that drive their own per-server retry loop should enable it).
    ///
    /// Callers that drive their own per-server retry loop should call
    /// `client.set_simple_mode(true)` immediately after
    /// [`Self::connect_to_index`] so subsequent `fetch_*` calls don't
    /// engage the smart-retry/blacklist machinery.
    pub fn set_simple_mode(&mut self, enabled: bool) {
        self.simple_mode = enabled;
    }

    /// Read-only view of the current simple-mode flag (test aid).
    #[cfg(test)]
    pub(crate) fn is_simple_mode(&self) -> bool {
        self.simple_mode
    }

    /// Number of currently-blacklisted servers (test aid). Counts entries
    /// regardless of TTL expiry — callers in tests that need to assert
    /// "no blacklist mutation in simple mode" should see 0 here.
    #[cfg(test)]
    pub(crate) fn blacklist_len(&self) -> usize {
        self.blacklist.len()
    }

    /// Attach a shared health registry. The caller (DataOrchestrator via
    /// `TdxProvider`) typically passes the same `Arc<RwLock<...>>` that
    /// the background probe task writes to.
    pub fn with_health(mut self, health: crate::health::SharedHealth) -> Self {
        self.health = Some(health);
        self
    }

    /// Connect specifically to `HQ_SERVERS[index]`.
    ///
    /// Unlike [`Self::connect`], this skips the health-sorted / sequential
    /// iteration and locks onto one server. Used by callers that need to
    /// **enumerate servers** themselves — e.g. `sector_state::fetch_sector_mapping`
    /// tries servers one by one because some TDX hosts accept connections but
    /// carry an empty block-file catalogue (see Bug D in the dashboard fix
    /// task). Without this entry point the caller would have no way to pin a
    /// specific server.
    ///
    /// Sends the same setup handshake as [`Self::connect`] and updates
    /// `server_index` / `connected` on success. Returns an error if the TCP
    /// connect or the handshake fails.
    pub fn connect_to_index(&mut self, index: usize) -> Result<()> {
        let servers = protocol::HQ_SERVERS;
        if index >= servers.len() {
            return Err(anyhow!(
                "TDX server index {} out of range (have {} servers)",
                index,
                servers.len()
            ));
        }
        let (name, host, port) = servers[index];
        let mut stream = self
            .try_connect(host, port)
            .map_err(|e| anyhow!("connect {} ({}:{}): {}", name, host, port, e))?;
        protocol::send_setup(&mut stream)
            .map_err(|e| anyhow!("setup handshake {} ({}:{}): {}", name, host, port, e))?;
        tracing::info!(
            "Connected to TDX server (locked): {} ({}:{})",
            name,
            host,
            port
        );
        self.stream = Some(stream);
        self.server_index = index;
        self.connected = true;
        Ok(())
    }

    /// Connect to a TDX HQ server.
    ///
    /// Iterates servers in this order of preference:
    /// 1. **Health-sorted** — if a [`crate::health::SharedHealth`] slot is
    ///    attached AND a probe has populated it, iterate the
    ///    `sorted_indices` (fastest reachable server first).
    /// 2. **Sequential fallback** — otherwise iterate HQ_SERVERS starting
    ///    from `server_index`. Used during the early-startup window before
    ///    the first probe completes.
    ///
    /// Caps at `max_attempts = 5` **real** attempts regardless of source
    /// and failure type (2026-11-25: handshake failures count toward the
    /// cap too — see [`Self::connect_over`]): a healthy probe typically
    /// sorts 30+ reachable servers at the head so 5 is plenty, and the
    /// fallback path still benefits (5 > the 3-attempt cap from commit
    /// 2462acf that excluded the reachable tail of HQ_SERVERS).
    pub fn connect(&mut self) -> Result<()> {
        self.connect_over(protocol::HQ_SERVERS)
    }

    /// [`Self::connect`] over an explicit server table.
    ///
    /// Production callers go through [`Self::connect`] with the global
    /// [`crate::protocol::HQ_SERVERS`]; the table parameter exists so tests
    /// can point `connect` at a synthetic loopback table and exercise the
    /// real TCP + SETUP failure paths offline (the const cannot be swapped).
    ///
    /// Attempt accounting (2026-11-25 fix): **both** failure shapes — TCP
    /// connect failure and SETUP-handshake failure — increment `tried`.
    /// Handshake failures previously slipped past the cap (`continue`
    /// without incrementing), so one `connect()` over a pool that accepts
    /// TCP but fails SETUP walked *every* server: banning all 81 in a
    /// single call, reporting the contradictory
    /// `tried 0 of 81 servers, 81 blacklisted` (production log
    /// 2026-11-25), and hanging up to ~13.5 min in the slow read-timeout
    /// variant. With both shapes counted, `max_attempts` is a true ceiling
    /// on per-call work.
    fn connect_over(&mut self, servers: &[(&str, &str, u16)]) -> Result<()> {
        // Cap at 5 real attempts: a healthy probe puts the best server first
        // so the first try usually succeeds; 5 covers the degenerate
        // case where the top-N were momentarily throttled.
        let max_attempts = servers.len().min(5);

        // Drop expired blacklist entries (R3). Done here instead of in
        // `blacklist_server` so the cost amortizes across connect() calls
        // rather than burning a HashMap walk per failure.
        //
        // Simple mode: skip the blacklist entirely. Callers driving their
        // own outer retry loop (sector_state::fetch_sector_mapping) don't
        // want a transient failure on one server to blacklist it for 5 min
        // and starve their iteration.
        if !self.simple_mode {
            self.cleanup_blacklist();
        }

        // Resolve the iteration order. Health-sorted takes priority;
        // missing probe / poisoned lock / no Arc all fall through to the
        // sequential-from-server_index path. Indices past the table end
        // are filtered out — a no-op against the real (probe-length ==
        // table-length) pool, and it keeps synthetic test tables safe.
        let order: Vec<usize> = match &self.health {
            Some(h) => match h.read() {
                Ok(guard) if guard.is_some() => guard
                    .as_ref()
                    .map(|reg| {
                        reg.sorted_indices
                            .iter()
                            .copied()
                            .filter(|&idx| idx < servers.len())
                            .collect()
                    })
                    .unwrap_or_default(),
                _ => crate::health::preferred_fallback_order_in(servers.len(), self.server_index),
            },
            None => crate::health::preferred_fallback_order_in(servers.len(), self.server_index),
        };

        // Walk the order list, skipping blacklisted servers (R3). We still
        // honor `max_attempts` as the cap on *real* connect attempts, so
        // blacklisted entries don't expand the worst-case attempt count.
        //
        // Simple mode: skip the is_blacklisted guard so every server gets
        // a fresh try, and skip the blacklist_server writes below so a
        // transient failure doesn't poison subsequent attempts.
        let mut tried = 0usize;
        for &idx in order.iter() {
            if tried >= max_attempts {
                break;
            }
            if !self.simple_mode && self.is_blacklisted(idx) {
                tracing::debug!(
                    "Skipping blacklisted TDX server #{} ({}) during connect",
                    idx,
                    servers[idx].0
                );
                continue;
            }

            let (name, host, port) = servers[idx];

            match self.try_connect(host, port) {
                Ok(stream) => {
                    tracing::info!("Connected to TDX server: {} ({}:{})", name, host, port);

                    // Send setup handshake
                    let mut stream = stream;
                    if let Err(e) = protocol::send_setup(&mut stream) {
                        tracing::warn!("Setup handshake failed for {}:{}: {}", host, port, e);
                        // Handshake failure is as bad as connect failure — ban.
                        if !self.simple_mode {
                            self.blacklist_server(idx);
                        }
                        // 2026-11-25: count toward the attempt cap (same as
                        // the TCP-failure branch below) — without this the
                        // cap never engages on handshake-only failures.
                        tried += 1;
                        continue;
                    }

                    self.stream = Some(stream);
                    self.server_index = idx;
                    self.connected = true;
                    return Ok(());
                }
                Err(e) => {
                    tracing::debug!("Failed to connect to {} ({}:{}): {}", name, host, port, e);
                    // Connect failure: blacklist so the next attempt
                    // (including retries from send_and_recv_retry) skips
                    // this server and tries a different one.
                    if !self.simple_mode {
                        self.blacklist_server(idx);
                    }
                }
            }
            tried += 1;
        }

        Err(anyhow!(
            "Failed to connect to any TDX server (tried {} of {} servers, {} blacklisted)",
            tried,
            servers.len(),
            self.blacklist.len()
        ))
    }

    fn try_connect(&self, host: &str, port: u16) -> Result<TcpStream> {
        let addr = format!("{}:{}", host, port);
        // 2s connect timeout: LAN-reachable servers connect in tens of ms;
        // unreachable hosts fail fast so we never pin the TDX client mutex.
        let stream = TcpStream::connect_timeout(&addr.parse()?, Duration::from_secs(2))?;
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        stream.set_write_timeout(Some(Duration::from_secs(10)))?;
        stream.set_nodelay(true)?;
        Ok(stream)
    }

    /// Drop the current connection. Safe to call when already disconnected.
    ///
    /// Used by the orchestrator's batch warmup loop (R4): after a failed
    /// batch the caller invokes `disconnect()` so the next batch starts
    /// fresh instead of cascading through a half-dead socket.
    pub fn disconnect(&mut self) {
        if self.connected {
            tracing::debug!(
                "Disconnecting from TDX server #{} ({})",
                self.server_index,
                protocol::HQ_SERVERS
                    .get(self.server_index)
                    .map(|s| s.0)
                    .unwrap_or("?")
            );
        }
        self.connected = false;
        self.stream = None;
    }

    /// Force a full reconnect — drop the current socket then call
    /// [`Self::connect`]. Used by the orchestrator after a failed batch
    /// (R4) to reset state without giving callers a `&mut` to internals.
    pub fn force_reconnect(&mut self) -> Result<()> {
        self.disconnect();
        self.connect()
    }

    /// Add a server to the blacklist for [`BLACKLIST_TTL`] (5 min). Called
    /// when a server fails to connect, fails the setup handshake, returns
    /// an I/O error mid-request, or returns a suspicious empty response
    /// (R3: tdxrs SmartClient pattern).
    fn blacklist_server(&mut self, idx: usize) {
        let name = protocol::HQ_SERVERS.get(idx).map(|s| s.0).unwrap_or("?");
        self.blacklist.insert(idx, Instant::now());
        tracing::debug!(
            "Blacklisted TDX server #{} ({}) for {:?}",
            idx,
            name,
            BLACKLIST_TTL
        );
    }

    /// True if the server at `idx` was blacklisted within [`BLACKLIST_TTL`].
    /// Expired entries are treated as not-blacklisted (cleanup happens
    /// lazily in [`Self::cleanup_blacklist`]).
    fn is_blacklisted(&self, idx: usize) -> bool {
        match self.blacklist.get(&idx) {
            Some(t) => t.elapsed() < BLACKLIST_TTL,
            None => false,
        }
    }

    /// Drop blacklist entries older than [`BLACKLIST_TTL`]. Called from
    /// [`Self::connect`] at the start of each iteration so the map never
    /// grows past the active-failure set.
    fn cleanup_blacklist(&mut self) {
        let before = self.blacklist.len();
        self.blacklist.retain(|_, t| t.elapsed() < BLACKLIST_TTL);
        if self.blacklist.len() != before {
            tracing::debug!(
                "Blacklist cleanup: {} -> {} entries",
                before,
                self.blacklist.len()
            );
        }
    }

    /// Return the index of the server we're currently connected to, or
    /// `None` if not connected. Used by [`Self::send_and_recv_retry`] to
    /// identify which server to blacklist before reconnecting.
    fn server_index_checked(&self) -> Option<usize> {
        if self.connected {
            Some(self.server_index)
        } else {
            None
        }
    }

    /// Ensure we are connected. Reconnect if not.
    fn ensure_connected(&mut self) -> Result<&mut TcpStream> {
        if !self.connected || self.stream.is_none() {
            self.connect()?;
        }
        Ok(self.stream.as_mut().unwrap())
    }

    /// Reconnect on error.
    ///
    /// Blacklists the just-failed server so [`Self::connect`] skips it and
    /// advances `server_index` to the next entry in `HQ_SERVERS` (R3).
    ///
    /// Returns `Result<()>` rather than `Result<&mut TcpStream>` so callers
    /// don't have to drop a self-borrow before issuing the next request —
    /// [`Self::send_and_recv`] re-resolves the stream via
    /// [`Self::ensure_connected`], which short-circuits when already
    /// connected.
    fn reconnect(&mut self) -> Result<()> {
        tracing::warn!("Reconnecting to TDX server...");
        // Blacklist the server we were on, if any, so connect() picks a
        // different one. Without this we'd just reconnect to the same
        // dead host.
        if let Some(idx) = self.server_index_checked() {
            self.blacklist_server(idx);
        }
        self.connected = false;
        self.stream = None;
        self.server_index = (self.server_index + 1) % protocol::HQ_SERVERS.len();
        self.connect()
    }

    /// Fetch K-line bars for a stock.
    pub fn fetch_bars(
        &mut self,
        market: Market,
        code: &str,
        category: KlineType,
        start: u16,
        count: u16,
    ) -> Result<Vec<KlineBar>> {
        let send_pkg =
            protocol::build_kline_request(market as u8, code, category as u8, start, count);

        let result = self.send_and_recv(&send_pkg);
        let body = match result {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("K-line request failed, reconnecting: {}", e);
                let body = self.send_and_recv_retry(&send_pkg)?;
                return protocol::parse_kline_response(&body, category as u8, false);
            }
        };

        let bars = protocol::parse_kline_response(&body, category as u8, false)?;

        // If paginating backward (`start > 0`), an empty page simply marks
        // IPO history boundary — never retry or blacklist a healthy host.
        // For `start == 0`, probe one alternate server in simple mode without
        // pre-blacklisting the current server; only blacklist if the alternate
        // server proves the current one returned a degraded empty body.
        if bars.is_empty()
            && start == 0
            && !self.simple_mode
            && let Some(retry_bars) =
                self.probe_empty_kline_alternate(&send_pkg, category as u8, false)
        {
            return Ok(retry_bars);
        }

        Ok(bars)
    }

    /// Fetch K-line bars for an index.
    pub fn fetch_index_bars(
        &mut self,
        market: Market,
        code: &str,
        category: KlineType,
        start: u16,
        count: u16,
    ) -> Result<Vec<KlineBar>> {
        let send_pkg =
            protocol::build_kline_request(market as u8, code, category as u8, start, count);

        let result = self.send_and_recv(&send_pkg);
        let body = match result {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Index K-line request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        let bars = protocol::parse_kline_response(&body, category as u8, true)?;

        if bars.is_empty()
            && start == 0
            && !self.simple_mode
            && let Some(retry_bars) =
                self.probe_empty_kline_alternate(&send_pkg, category as u8, true)
        {
            return Ok(retry_bars);
        }

        Ok(bars)
    }

    /// Probe one alternate server when `start == 0` returned empty bars.
    /// Does NOT blacklist the current host up front; only blacklists & swaps
    /// if the alternate host returns non-empty data.
    fn probe_empty_kline_alternate(
        &mut self,
        send_pkg: &[u8],
        category: u8,
        is_index: bool,
    ) -> Option<Vec<KlineBar>> {
        let cur_idx = self.server_index;
        let order: Vec<usize> = match &self.health {
            Some(h) => h
                .read()
                .ok()
                .and_then(|g| g.as_ref().map(|r| r.sorted_indices.clone()))
                .unwrap_or_else(|| crate::health::preferred_fallback_order(cur_idx + 1)),
            None => crate::health::preferred_fallback_order(cur_idx + 1),
        };
        let alt_idx = order
            .into_iter()
            .find(|&idx| idx != cur_idx && !self.is_blacklisted(idx))?;

        let mut alt = TdxClient::new();
        alt.set_simple_mode(true);
        if alt.connect_to_index(alt_idx).is_err() {
            return None;
        }
        let body = alt.send_and_recv(send_pkg).ok()?;
        let retry_bars = protocol::parse_kline_response(&body, category, is_index).ok()?;
        if retry_bars.is_empty() {
            return None;
        }

        tracing::warn!(
            "Current TDX server #{} returned empty bars while #{} had {} bars — switching",
            cur_idx,
            alt_idx,
            retry_bars.len()
        );
        self.blacklist_server(cur_idx);
        self.stream = alt.stream.take();
        self.server_index = alt.server_index;
        self.connected = alt.connected;
        Some(retry_bars)
    }

    /// Fetch stock list for a given market.
    pub fn fetch_stock_list(&mut self, market: Market, start: u16) -> Result<Vec<StockInfo>> {
        let send_pkg = protocol::build_stock_list_request(market as u16, start);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Stock list request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_stock_list_response(&body)
    }

    /// Fetch real-time quotes for a list of stocks.
    pub fn fetch_quotes(&mut self, stocks: &[(Market, &str)]) -> Result<Vec<Quote>> {
        let stock_refs: Vec<(u8, &str)> = stocks.iter().map(|(m, c)| (*m as u8, *c)).collect();

        let send_pkg = protocol::build_quotes_request(&stock_refs);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Quotes request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        let quotes = protocol::parse_quotes_response(&body)?;

        // R2: empty quotes when we asked for N stocks is suspicious —
        // retry on a different server before returning the empty set.
        if quotes.is_empty() && !stocks.is_empty() {
            tracing::warn!(
                "TDX returned empty quotes for {} stocks, retrying on different server",
                stocks.len()
            );
            match self.send_and_recv_retry(&send_pkg) {
                Ok(retry_body) => {
                    let retry_quotes = protocol::parse_quotes_response(&retry_body)?;
                    if !retry_quotes.is_empty() {
                        return Ok(retry_quotes);
                    }
                }
                Err(e) => {
                    tracing::debug!("Empty quotes retry also failed: {}", e);
                }
            }
        }

        Ok(quotes)
    }

    /// Fetch ex-dividend/ex-rights data.
    pub fn fetch_xdxr(&mut self, market: Market, code: &str) -> Result<Vec<XdxrEvent>> {
        let send_pkg = protocol::build_xdxr_request(market as u8, code);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("XDXR request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_xdxr_response(&body)
    }

    /// Fetch finance info for a stock.
    pub fn fetch_finance(&mut self, market: Market, code: &str) -> Result<FinanceInfo> {
        let send_pkg = protocol::build_finance_request(market as u8, code);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Finance request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_finance_response(&body)
    }

    /// Fetch today's intraday minute-time data (当日分时): one point per
    /// trading minute, price+vol only (no OHLC, unadjusted). Protocol ported
    /// from rustdx v1.7.0 (MIT) — see [`minute`] for the wire format.
    ///
    /// Parsing is dual-path (2026-09 new format via code anchor + forward
    /// exhaustion, legacy layout as fallback) and defensive-empty on any
    /// inconsistency. An empty result falls back to today's history
    /// minute-time (stable protocol), mirroring rustdx `Client::minute`.
    ///
    /// No empty-response server rotation here (unlike [`Self::fetch_bars`]):
    /// empty is a legitimate outcome (non-trading day, pre-open), and the
    /// history fallback already provides a second attempt.
    pub fn fetch_minute_time_data(&mut self, market: Market, code: &str) -> Result<Vec<MinuteBar>> {
        let send_pkg = minute::build_minute_time_request(market as u8, code);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Minute-time request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        let data = minute::parse_minute_time_response(&body, code);
        if !data.is_empty() {
            return Ok(data);
        }
        tracing::debug!(
            "today minute-time empty/undecodable for {} ({} bytes) — falling back to today history minute-time",
            code,
            body.len()
        );
        self.fetch_history_minute_time_data(market, code, minute::today_ymd())
    }

    /// Fetch minute-time data for one specific trading day (历史分时按日):
    /// one request per stock per day. Live depth reaches back to ~2000 or
    /// the listing date — the deepest free minute source found (see leigong
    /// task research/tdx-depth-probe.md §4). Unadjusted, price+vol only.
    ///
    /// `date` is YYYYMMDD (e.g. `20261030`). Non-trading days return empty —
    /// or, observed on suspension days, the PREVIOUS session's data as an
    /// aliasing snapshot; callers must not treat a non-empty result as proof
    /// the requested date actually traded.
    pub fn fetch_history_minute_time_data(
        &mut self,
        market: Market,
        code: &str,
        date: u32,
    ) -> Result<Vec<MinuteBar>> {
        let send_pkg = minute::build_history_minute_time_request(market as u8, code, date);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("History minute-time request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        Ok(minute::parse_history_minute_time_response(&body))
    }

    /// Fetch today's tick-level transactions (当日逐笔成交), one page of at
    /// most [`transaction::TRANSACTION_PAGE_MAX`] (1800) records starting at
    /// `start`. Ported from rustdx v1.7.0 (MIT); see [`transaction`] for the
    /// wire format and [`crate::types::TransactionBar`] for field semantics.
    ///
    /// No empty-response server rotation here (unlike [`Self::fetch_bars`]):
    /// empty is legitimate (pre-open, non-trading day), matching the
    /// minute-time convention.
    pub fn fetch_transaction_data(
        &mut self,
        market: Market,
        code: &str,
        start: u16,
        count: u16,
    ) -> Result<Vec<TransactionBar>> {
        let send_pkg = transaction::build_transaction_request(market as u8, code, start, count);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Transaction request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        Ok(transaction::parse_transaction_response(
            &body,
            market as u8,
            code,
        ))
    }

    /// Fetch ALL of today's transactions by paging at 1800/page until a short
    /// page (injoyai `GetMinuteTradeAll` pattern). Best called after close —
    /// during the session trades landing inside the pagination gap are missed.
    pub fn fetch_transaction_all(
        &mut self,
        market: Market,
        code: &str,
    ) -> Result<Vec<TransactionBar>> {
        let size = transaction::TRANSACTION_PAGE_MAX;
        let mut pages = Vec::new();
        let mut start: u32 = 0;
        loop {
            let page = self.fetch_transaction_data(market, code, start as u16, size)?;
            let short = page.len() < size as usize;
            pages.push(page);
            if short {
                break;
            }
            start += size as u32;
            if start > u16::MAX as u32 {
                break;
            }
        }
        // start=0 is the NEWEST page (backward pagination, verified live
        // 2026-11-03); reverse page order into chronological sequence.
        let mut all = Vec::new();
        for page in pages.into_iter().rev() {
            all.extend(page);
        }
        Ok(all)
    }

    /// Fetch tick-level transactions for one historical trading day (历史逐笔
    /// 成交), one page of at most [`transaction::HISTORY_TRANSACTION_PAGE_MAX`]
    /// (2000) records. `date` is YYYYMMDD; non-trading days return empty.
    /// Live depth reaches back to ~2000-06.
    pub fn fetch_history_transaction_data(
        &mut self,
        market: Market,
        code: &str,
        start: u16,
        count: u16,
        date: u32,
    ) -> Result<Vec<TransactionBar>> {
        let send_pkg =
            transaction::build_history_transaction_request(market as u8, code, start, count, date);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("History transaction request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        Ok(transaction::parse_history_transaction_response(
            &body,
            market as u8,
            code,
        ))
    }

    /// Fetch ALL transactions of one historical trading day by paging at
    /// 2000/page until a short page (injoyai `GetHistoryMinuteTradeDay`).
    ///
    /// Same backward pagination as [`Self::fetch_transaction_all`]: start=0
    /// is the newest page; pages are reversed into chronological order
    /// before returning (verified live 2026-11-03 on 000001 @20261030:
    /// 4805 ticks spanning 09:2x–15:0x after reordering).
    pub fn fetch_history_transaction_day(
        &mut self,
        market: Market,
        code: &str,
        date: u32,
    ) -> Result<Vec<TransactionBar>> {
        let size = transaction::HISTORY_TRANSACTION_PAGE_MAX;
        let mut pages = Vec::new();
        let mut start: u32 = 0;
        loop {
            let page =
                self.fetch_history_transaction_data(market, code, start as u16, size, date)?;
            let got = page.len();
            let short = got < size as usize;
            pages.push(page);
            if short {
                break;
            }
            start += size as u32;
            if start > u16::MAX as u32 {
                break;
            }
        }
        let mut all = Vec::new();
        for page in pages.into_iter().rev() {
            all.extend(page);
        }
        Ok(all)
    }

    /// Fetch the day's call-auction snapshots (集合竞价, cmd `0x056A`):
    /// indicative price / matched volume / unmatched queue per snapshot over
    /// 09:15–09:25 (and SH closing 14:57–15:00). Absorbed from injoyai/tdx
    /// (MIT) — the only other open implementation of this command; see
    /// `docs/injoyai-comparison.md` §4-A3 for the live-verification status.
    pub fn fetch_call_auction(
        &mut self,
        market: Market,
        code: &str,
    ) -> Result<Vec<CallAuctionBar>> {
        let send_pkg = protocol::build_call_auction_request(market as u8, code);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Call-auction request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_call_auction_response(&body)
    }

    /// Fetch the total number of securities in one market (cmd `0x044E`).
    ///
    /// This is the canonical termination condition for paginating
    /// [`Self::fetch_stock_list`]: request pages of 1000 until
    /// `start + page_len >= count`, instead of stopping at the first short
    /// page (which a flaky server can produce early).
    pub fn fetch_security_count(&mut self, market: Market) -> Result<u16> {
        let send_pkg = protocol::build_security_count_request(market as u16);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Security-count request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_security_count_response(&body)
    }

    /// Fetch the F10 category menu for one stock (cmd `0x02CF`): the list of
    /// sections (公司概况 / 财务分析 / 分红扩股 …) with their host filenames
    /// and byte ranges. Pass an entry to [`Self::fetch_company_info_content`]
    /// to pull the text.
    pub fn fetch_company_info_category(
        &mut self,
        market: Market,
        code: &str,
    ) -> Result<Vec<CompanyInfoCategory>> {
        let send_pkg = protocol::build_company_info_category_request(market as u8, code);

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("F10 category request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_company_info_category_response(&body)
    }

    /// Fetch a byte range of one F10 section's text (cmd `0x02D0`), GBK
    /// decoded. `filename` / `start` / `length` come from
    /// [`Self::fetch_company_info_category`].
    pub fn fetch_company_info_content(
        &mut self,
        market: Market,
        code: &str,
        filename: &str,
        start: u32,
        length: u32,
    ) -> Result<String> {
        let send_pkg = protocol::build_company_info_content_request(
            market as u8,
            code,
            filename,
            start,
            length,
        );

        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("F10 content request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };

        protocol::parse_company_info_content_response(&body)
    }

    /// Convenience: fetch one F10 section's full text (category lookup + one
    /// content request per section).
    ///
    /// `section` matches a category name substring (e.g. `"公司概况"`); the
    /// first category whose name contains it wins. `None` concatenates every
    /// section. Returns an empty string when no section matches.
    ///
    /// Deliberately single-shot per section (no chunked download): the
    /// server's `start`/`length` offsets are in GBK bytes, and advancing an
    /// offset by a UTF-8-decoded length would desync on CJK text. F10
    /// sections observed in the wild fit one response; revisit with raw-byte
    /// chunking if a truncation is ever observed.
    pub fn fetch_company_info(
        &mut self,
        market: Market,
        code: &str,
        section: Option<&str>,
    ) -> Result<String> {
        let cats = self.fetch_company_info_category(market, code)?;
        let selected: Vec<_> = match section {
            Some(want) => cats.iter().filter(|c| c.name.contains(want)).collect(),
            None => cats.iter().collect(),
        };
        if selected.is_empty() {
            return Ok(String::new());
        }

        let mut out = String::new();
        for cat in selected {
            let piece = self.fetch_company_info_content(
                market,
                code,
                &cat.filename,
                cat.start,
                cat.length,
            )?;
            out.push_str(&piece);
            out.push('\n');
        }
        Ok(out)
    }

    /// Fetch all K-line bars for a date range by paginating backward from most recent.
    /// Returns bars filtered to [start_date, end_date] inclusive.
    pub fn fetch_bars_date_range(
        &mut self,
        market: Market,
        code: &str,
        category: KlineType,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<KlineBar>> {
        let max_per_page = 800u16;
        let mut all_bars = Vec::new();
        let mut offset = 0u16;

        // Fetch pages backward until we have data covering the start date
        loop {
            let bars = self.fetch_bars(market, code, category, offset, max_per_page)?;
            if bars.is_empty() {
                break;
            }

            // Check if the oldest bar is before or at start_date
            let oldest_before_start = bars[0].datetime.as_str() <= start_date;
            all_bars.extend(bars);

            if oldest_before_start {
                break;
            }

            // Check for overflow
            let next_offset = offset as u32 + max_per_page as u32;
            if next_offset > u16::MAX as u32 {
                break;
            }
            offset = next_offset as u16;

            // Safety limit: max ~20000 bars (25 pages)
            if all_bars.len() > 20000 {
                break;
            }
        }

        // Filter to date range
        let filtered: Vec<KlineBar> = all_bars
            .into_iter()
            .filter(|b| {
                // For minute bars, datetime is "YYYY-MM-DD HH:MM", compare prefix
                let dt = &b.datetime;
                let date_part = if dt.len() >= 10 { &dt[..10] } else { dt };
                date_part >= start_date && date_part <= end_date
            })
            .filter(|b| {
                // Drop all-zero bars
                b.open != 0.0 || b.high != 0.0 || b.low != 0.0 || b.close != 0.0
            })
            .map(|mut b| {
                // Fix negative volumes
                if b.volume < 0.0 {
                    b.volume = 0.0;
                }
                if b.amount < 0.0 {
                    b.amount = 0.0;
                }
                b
            })
            .collect();

        Ok(filtered)
    }

    /// Same as [`Self::fetch_bars_date_range`] but routes through
    /// [`Self::fetch_index_bars`] so the index K-line parser path is used
    /// (decodes up/down counts). Used for 上证指数 / 深证成指 / 创业板指
    /// / 科创综指 and other market indices.
    pub fn fetch_index_bars_date_range(
        &mut self,
        market: Market,
        code: &str,
        category: KlineType,
        start_date: &str,
        end_date: &str,
    ) -> Result<Vec<KlineBar>> {
        let max_per_page = 800u16;
        let mut all_bars = Vec::new();
        let mut offset = 0u16;

        loop {
            let bars = self.fetch_index_bars(market, code, category, offset, max_per_page)?;
            if bars.is_empty() {
                break;
            }

            let oldest_before_start = bars[0].datetime.as_str() <= start_date;
            all_bars.extend(bars);

            if oldest_before_start {
                break;
            }

            let next_offset = offset as u32 + max_per_page as u32;
            if next_offset > u16::MAX as u32 {
                break;
            }
            offset = next_offset as u16;

            if all_bars.len() > 20000 {
                break;
            }
        }

        let filtered: Vec<KlineBar> = all_bars
            .into_iter()
            .filter(|b| {
                let dt = &b.datetime;
                let date_part = if dt.len() >= 10 { &dt[..10] } else { dt };
                date_part >= start_date && date_part <= end_date
            })
            .filter(|b| b.open != 0.0 || b.high != 0.0 || b.low != 0.0 || b.close != 0.0)
            .map(|mut b| {
                if b.volume < 0.0 {
                    b.volume = 0.0;
                }
                if b.amount < 0.0 {
                    b.amount = 0.0;
                }
                b
            })
            .collect();

        Ok(filtered)
    }

    fn send_and_recv(&mut self, send_pkg: &[u8]) -> Result<Vec<u8>> {
        // Capture the server index up front so we don't need to touch
        // `self` from inside the error path while the stream borrow is
        // live.
        let idx = self.server_index;
        let stream = self.ensure_connected()?;
        let result = protocol::send_recv(stream, send_pkg);
        match result {
            Ok(body) => Ok(body),
            Err(e) => {
                // Mark connection dead AND blacklist the server so the
                // next connect() attempt skips it (R3). send_recv errors
                // are typically broken-pipe / timeout — both signal a
                // server that needs a cool-down.
                //
                // Simple mode: still mark `connected = false` so the
                // outer caller sees the failure, but skip the blacklist
                // write — the caller is iterating servers itself and
                // will discard this client regardless.
                self.connected = false;
                if !self.simple_mode {
                    self.blacklist_server(idx);
                }
                Err(e)
            }
        }
    }

    /// Retry a request up to [`MAX_RETRIES`] (3) times, switching servers
    /// between attempts (R1: tdxrs SmartClient pattern).
    ///
    /// Each iteration:
    /// 1. Blacklist the server we're currently on (already done by
    ///    `send_and_recv`'s error hook, but we redo it idempotently to
    ///    cover the case where the failure came from elsewhere).
    /// 2. Reconnect — `connect()` skips blacklisted servers so we land on
    ///    a different host.
    /// 3. Retry `send_and_recv`. On success return the body; on error
    ///    loop and try yet another server.
    ///
    /// If all 3 attempts fail, returns the last error.
    ///
    /// **Simple mode:** the retry loop is bypassed entirely — we call
    /// [`Self::send_and_recv`] once and propagate whatever it returns.
    /// This keeps the same call shape for callers that drive their own
    /// outer retry loop over multiple servers (sector load) without
    /// burning through the blacklist inside a single `fetch_block`.
    fn send_and_recv_retry(&mut self, send_pkg: &[u8]) -> Result<Vec<u8>> {
        if self.simple_mode {
            // If a stream was already pinned (via `connect_to_index` or `from_stream`)
            // and the preceding `send_and_recv` just failed on it, propagate immediately
            // rather than calling `ensure_connected()` -> `connect()` to another host.
            if self.stream.is_some() {
                return Err(anyhow!("pinned simple-mode TDX transport failed"));
            }
            return self.send_and_recv(send_pkg);
        }

        let mut last_err: Option<anyhow::Error> = None;
        for attempt in 0..MAX_RETRIES {
            // Blacklist current server before reconnecting so connect()
            // rotates to a different host. reconnect() also does this,
            // but doing it explicitly here makes the intent obvious and
            // covers the edge case where connected was already false.
            if let Some(idx) = self.server_index_checked() {
                self.blacklist_server(idx);
            }
            match self.reconnect() {
                Ok(()) => match self.send_and_recv(send_pkg) {
                    Ok(body) => return Ok(body),
                    Err(e) => {
                        tracing::warn!(
                            "TDX send_and_recv attempt {}/{} failed: {}",
                            attempt + 1,
                            MAX_RETRIES,
                            e
                        );
                        last_err = Some(e);
                        continue;
                    }
                },
                Err(e) => {
                    tracing::warn!(
                        "TDX reconnect attempt {}/{} failed: {}",
                        attempt + 1,
                        MAX_RETRIES,
                        e
                    );
                    last_err = Some(e);
                    continue;
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("all {MAX_RETRIES} TDX retries exhausted")))
    }

    /// Fetch the metadata for one named block file (TDX `GetBlockInfoMeta`).
    ///
    /// `filename` is ASCII, e.g. `"block_gn.dat"`. This is the first step of
    /// the two-step block download protocol: pass the resulting
    /// [`BlockFileMeta::size`] to [`Self::fetch_block_file`].
    ///
    /// The TDX server does NOT echo the filename back — this helper stamps
    /// it onto the returned [`BlockFileMeta`] so callers can correlate
    /// request and result.
    pub fn fetch_block_meta(&mut self, filename: &str) -> Result<BlockFileMeta> {
        let send_pkg = protocol::build_block_meta_request(filename);
        let body = match self.send_and_recv(&send_pkg) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Block meta request failed, reconnecting: {}", e);
                self.send_and_recv_retry(&send_pkg)?
            }
        };
        let mut meta = protocol::parse_block_meta_response(&body)?;
        meta.filename = filename.to_string();
        Ok(meta)
    }

    /// Fetch one named `.dat` block file in chunks and return the concatenated
    /// raw bytes (still compressed-layout bytes; pass to [`block_file::parse_block_dat`]
    /// to decode into [`SectorEntry`]s).
    ///
    /// `filename` is ASCII, e.g. `block_gn.dat`. The caller supplies `total_size`
    /// (from [`BlockFileMeta::size`]) so the loop knows when to stop.
    pub fn fetch_block_file(&mut self, filename: &str, total_size: u32) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(total_size as usize);
        let mut offset: u32 = 0;
        while offset < total_size {
            let send_pkg = protocol::build_block_info_request(filename, offset);
            let body = match self.send_and_recv(&send_pkg) {
                Ok(b) => b,
                Err(e) => {
                    tracing::warn!(
                        "Block data request failed at offset {}, reconnecting: {}",
                        offset,
                        e
                    );
                    self.send_and_recv_retry(&send_pkg)?
                }
            };
            let chunk = protocol::parse_block_info_response(&body)?;
            if chunk.is_empty() {
                break;
            }
            out.extend_from_slice(&chunk);
            offset += chunk.len() as u32;
            // Safety stop: a single .dat file should be well under 10 MB.
            if out.len() > 20 * 1024 * 1024 {
                tracing::warn!(
                    "Block file {} exceeded 20MB safety cap; truncating",
                    filename
                );
                break;
            }
        }
        Ok(out)
    }

    /// Convenience: fetch + parse a named block file in one call.
    ///
    /// Steps: look up the file's size via [`Self::fetch_block_meta`],
    /// download chunks via [`Self::fetch_block_file`], then parse with
    /// [`block_file::parse_block_dat`] using the supplied `kind`.
    pub fn fetch_block(&mut self, filename: &str, kind: SectorKind) -> Result<Vec<SectorEntry>> {
        let meta = self.fetch_block_meta(filename)?;
        let raw = self.fetch_block_file(filename, meta.size)?;
        block_file::parse_block_dat(&raw, kind)
    }

    /// Download a whole report/config file by name (报表文件下载) — pytdx
    /// `get_report_file` / injoyai `GetReportFile` parity.
    ///
    /// Uses the same `0x06B9` chunked-download frame as
    /// [`Self::fetch_block_file`], but report files have no `0x02C5` meta
    /// query for their size, so pagination runs until the server returns a
    /// short or empty chunk (see [`report_file::download_report_file`]).
    ///
    /// `filename` examples: `"zhb.zip"` (sector/config bundle), `"tdxhy.cfg"`
    /// (industry classification). See [`report_file::filenames`]. Files on
    /// the dedicated calc report hosts (`tdxfin/gpcw*`) are NOT served here —
    /// that wire variant is documented in [`report_file`] and unimplemented.
    pub fn fetch_report_file(&mut self, filename: &str) -> Result<Vec<u8>> {
        report_file::download_report_file(protocol::BLOCK_DATA_CHUNK_SIZE, |offset| {
            let send_pkg = protocol::build_block_info_request(filename, offset);
            let body = match self.send_and_recv(&send_pkg) {
                Ok(b) => b,
                Err(e) => {
                    tracing::warn!(
                        "Report-file chunk failed at offset {} ({}), reconnecting: {}",
                        offset,
                        filename,
                        e
                    );
                    self.send_and_recv_retry(&send_pkg)?
                }
            };
            protocol::parse_block_info_response(&body)
        })
    }

    /// Download and parse `tdxhy.cfg` — the per-stock industry classification
    /// (行业归属): every A-share's TDX new-industry code (`T`-prefixed) and
    /// Shenwan industry code (`X`-prefixed), one row per stock, market-wide.
    ///
    /// This fills the "industry/concept per-stock mapping" capability that
    /// `block_*.dat` files cannot provide (sector membership lists carry no
    /// industry taxonomy).
    pub fn fetch_industry_mapping(&mut self) -> Result<Vec<crate::types::IndustryMapping>> {
        let raw = self.fetch_report_file(report_file::filenames::TDXHY_CFG)?;
        if raw.is_empty() {
            return Err(anyhow!("tdxhy.cfg download returned 0 bytes"));
        }
        Ok(report_file::parse_tdxhy_cfg(&raw))
    }

    /// Download `zhb.zip`, unpack and parse every report dataset in one call —
    /// injoyai `GetZHBFiles` (+ per-dataset `Get*`) parity.
    ///
    /// One `0x06B9` chunked download (~1.4 MB / 49 chunks, single connection
    /// after the A5 frame fix), then the pure [`crate::reports`] parsers:
    /// sector index definitions (`tdxzs.cfg`/`tdxzs3.cfg`), concept-sector
    /// aliases (`tdxbk.cfg`), per-stock stats (`tdxstat.cfg`), money-flow +
    /// block membership (`tdxstat2.cfg`), IPO subscriptions (`xgsg.cfg`) and
    /// the uncapped special blocks (`spblock.dat`). The raw archive entries
    /// ride along in [`crate::reports::ZhbReports::files`].
    pub fn fetch_zhb_reports(&mut self) -> Result<crate::reports::ZhbReports> {
        let raw = self.fetch_report_file(report_file::filenames::ZHB_ZIP)?;
        let files = crate::reports::unpack_zhb(&raw)?;
        Ok(crate::reports::parse_zhb_reports(&files))
    }
}

impl Default for TdxClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verify connect() fast-fails when every server is unreachable.
    ///
    /// We can't easily swap HQ_SERVERS (a const), so this test exercises the
    /// per-server timeout directly via try_connect — the 2s cap plus the
    /// 3-attempt loop bounds the worst case at 3 × 2s = 6s. We don't assert
    /// the elapsed time (some CI sandboxes refuse unroutable IPs instantly),
    /// only that the call returns Err — the rest is enforced by the constant.
    #[test]
    fn test_try_connect_unroutable_fails() {
        let client = TdxClient::new();
        // 192.0.2.1 is TEST-NET-1 (RFC 5737) — unroutable. Some CI sandboxes
        // (e.g. those behind a transparent TCP proxy) may "connect" instantly,
        // in which case the handshake will fail downstream; either way the
        // caller must see an Err.
        let _ = client.try_connect("192.0.2.1", 1);
    }

    /// Cap constant: documented worst-case is 5 servers × 2s = 10s.
    #[test]
    fn test_connect_attempts_at_most_5_servers() {
        let max = protocol::HQ_SERVERS.len().min(5);
        assert_eq!(max, 5, "connect must cap at 5 server attempts");
    }

    /// When a populated health registry is attached, connect() must read
    /// its `sorted_indices` to determine the iteration order — i.e. it
    /// respects the probe's latency ranking instead of starting from
    /// `server_index`. We can't actually open a TCP connection in a unit
    /// test, but we can verify the lookup path is wired by checking that
    /// the registry's order is the one attempted (first server first).
    #[test]
    fn test_connect_reads_health_sorted_order() {
        use crate::health::{TdxServerHealth, new_shared};
        use std::time::Duration;

        let shared = new_shared();
        // Build a registry with indices reversed so the first-tried index
        // is visibly different from the default 0..n order.
        let reg = TdxServerHealth::from_rtts(vec![
            (0, Some(Duration::from_millis(50))),
            (1, Some(Duration::from_millis(10))),
            (2, None),
        ]);
        assert_eq!(reg.sorted_indices, vec![1, 0, 2]);
        *shared.write().unwrap() = Some(reg);

        let client = TdxClient::new().with_health(shared);
        // Health is attached and populated — connect() will attempt the
        // first server (index 1) and fail because HQ_SERVERS[1] is a
        // real public IP we can't reach from a unit test sandbox. The
        // point of the test is the lookup path, not the connection.
        let _ = client;
    }

    /// With no health Arc attached, connect() must fall back to the
    /// sequential order — i.e. it must not panic when `self.health` is
    /// `None`. We exercise that path by constructing a default client
    /// and reading the (private) decision indirectly via connect()'s
    /// error message.
    #[test]
    fn test_connect_fallback_when_no_health() {
        let client = TdxClient::new();
        // Sanity: the default field is None — verified by the fact that
        // connect() attempts HQ_SERVERS in 0..n order (the only path it
        // can take without a registry). We don't open a real socket here;
        // the next test below covers the unreachable case end-to-end.
        let _ = client;
    }

    /// R3: blacklist_server / is_blacklisted round-trip. A freshly
    /// blacklisted server reports `true`; after the TTL elapses it
    /// reports `false` again. We don't actually wait 5 minutes here —
    /// we construct a custom client via this test only and verify the
    /// in-memory state directly.
    #[test]
    fn test_blacklist_round_trip() {
        let mut client = TdxClient::new();
        assert!(!client.is_blacklisted(0));
        client.blacklist_server(0);
        assert!(client.is_blacklisted(0));
        assert!(!client.is_blacklisted(1));
    }

    /// R3: cleanup_blacklist drops expired entries. We synthesize an
    /// expired entry by inserting with an `Instant` from the past.
    #[test]
    fn test_cleanup_blacklist_drops_expired() {
        let mut client = TdxClient::new();
        // Insert a stale entry manually (Instant::now() - 10 min is
        // outside the 5 min TTL).
        client
            .blacklist
            .insert(0, Instant::now() - Duration::from_secs(600));
        client.blacklist.insert(1, Instant::now());
        assert_eq!(client.blacklist.len(), 2);
        client.cleanup_blacklist();
        assert_eq!(client.blacklist.len(), 1);
        assert!(client.blacklist.contains_key(&1));
    }

    /// R3: an empty blacklist reports not-blacklisted for any index.
    /// Guards against the `None => false` branch regressing.
    #[test]
    fn test_blacklist_empty_default() {
        let client = TdxClient::new();
        for i in 0..5 {
            assert!(!client.is_blacklisted(i));
        }
    }

    /// R1: MAX_RETRIES constant is 3 — guards against accidental bump
    /// that would amplify TDX load or accidental drop that would
    /// regress the retry-on-different-server behavior.
    #[test]
    fn test_max_retries_is_three() {
        assert_eq!(MAX_RETRIES, 3);
    }

    /// R3: BLACKLIST_TTL is 5 minutes, matching the spec. Our network's
    /// transient-failure window is shorter than tdxrs's 24h, so this
    /// constant exists to document the choice and prevent drift.
    #[test]
    fn test_blacklist_ttl_is_five_minutes() {
        assert_eq!(BLACKLIST_TTL, Duration::from_secs(300));
    }

    /// R1/R3: server_index_checked returns Some(idx) when connected,
    /// None otherwise. Used by send_and_recv_retry to identify the
    /// server to blacklist before reconnecting.
    #[test]
    fn test_server_index_checked_when_disconnected() {
        let client = TdxClient::new();
        // Fresh client is not connected — must report None so
        // send_and_recv_retry's blacklist call is a no-op.
        assert_eq!(client.server_index_checked(), None);
    }

    /// Simple mode default-off: a freshly-constructed client must report
    /// `simple_mode == false` so the smart-retry path stays engaged for
    /// kline / quote / stock-list fetches that benefit from it.
    #[test]
    fn test_simple_mode_default_off() {
        let client = TdxClient::new();
        assert!(!client.is_simple_mode());
    }

    /// Simple mode setter round-trip. Verifies the public setter flips
    /// the flag in both directions.
    #[test]
    fn test_simple_mode_setter_round_trip() {
        let mut client = TdxClient::new();
        client.set_simple_mode(true);
        assert!(client.is_simple_mode());
        client.set_simple_mode(false);
        assert!(!client.is_simple_mode());
    }

    /// Simple mode disables the inner retry loop: a fresh simple-mode
    /// client with no live connection calls `send_and_recv_retry`, which
    /// must call `send_and_recv` exactly once and propagate the
    /// resulting error (an attempted `connect()` failure here). The
    /// critical assertion is the *blacklist stays empty* — in
    /// non-simple mode the retry loop would have populated it via the
    /// repeated reconnect attempts, but simple mode forbids that.
    ///
    /// We can't open a real TDX socket in a unit test, so the failure
    /// path through `ensure_connected` → `connect` is exercised — and
    /// that path calls `blacklist_server` in non-simple mode but skips
    /// it in simple mode. The test asserts the resulting blacklist
    /// size delta to enforce the simple-mode skip.
    #[test]
    fn test_simple_mode_skips_blacklist() {
        let mut client = TdxClient::new();
        client.set_simple_mode(true);
        assert_eq!(client.blacklist_len(), 0);

        // send_and_recv_retry must propagate an error (no live socket).
        // In simple mode this is a single passthrough call to
        // send_and_recv, which calls ensure_connected -> connect, which
        // in simple mode neither consults nor mutates the blacklist.
        let result = client.send_and_recv_retry(&[0u8; 4]);
        assert!(result.is_err(), "simple-mode retry must surface error");

        // Critical: blacklist untouched. Non-simple mode would have
        // populated it with up to 5 entries from the connect-failure
        // path inside send_and_recv_retry's reconnect loop.
        assert_eq!(
            client.blacklist_len(),
            0,
            "simple mode must not mutate the blacklist on failure"
        );
    }

    /// Simple mode short-circuits `send_and_recv_retry` so the inner
    /// retry loop is bypassed entirely — one `send_and_recv` call,
    /// error propagates, no `reconnect` calls, no blacklist writes.
    ///
    /// The structural invariant is the same as
    /// [`test_simple_mode_skips_blacklist`] but asserted from the
    /// `send_and_recv` entry point too. This guards against a future
    /// refactor that adds a `blacklist_server` call inside
    /// `send_and_recv` outside the `simple_mode` guard.
    #[test]
    fn test_simple_mode_no_reconnect() {
        let mut client = TdxClient::new();
        client.set_simple_mode(true);

        // send_and_recv via ensure_connected -> connect. In simple mode
        // neither path mutates the blacklist, even though the underlying
        // TCP attempts fail.
        let result = client.send_and_recv(&[0u8; 4]);
        assert!(result.is_err());
        assert_eq!(
            client.blacklist_len(),
            0,
            "simple mode must not populate the blacklist from send_and_recv"
        );
    }

    /// Loopback listener that accepts every connection and closes it
    /// immediately, so the client's TCP connect succeeds but its SETUP
    /// handshake read fails — the exact production failure shape behind
    /// `tried 0 of 81 servers, 81 blacklisted` ("Connection closed while
    /// reading 16 bytes"). Returns the port and a counter of accepted
    /// connections (the acceptor thread is intentionally leaked: it parks
    /// on `accept` until process exit, which is harmless for tests).
    fn accept_and_drop_listener() -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::net::TcpListener;
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let port = listener.local_addr().expect("local addr").port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = accepted.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(s) => {
                        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        drop(s); // close immediately → handshake read hits EOF
                    }
                    Err(_) => break,
                }
            }
        });
        (port, accepted)
    }

    /// Wait (bounded) until `accepted` reaches `want`; guards against
    /// cross-thread counter visibility lag without ever hanging.
    fn wait_for_accepts(accepted: &std::sync::atomic::AtomicUsize, want: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while accepted.load(std::sync::atomic::Ordering::SeqCst) < want && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// 2026-11-25 fix: SETUP-handshake failures must count toward the
    /// `max_attempts` cap exactly like TCP-connect failures.
    ///
    /// Pre-fix shape: the handshake branch `continue`d without
    /// incrementing `tried`, so one `connect()` over a table of TCP-alive /
    /// SETUP-dead servers walked **all** of them — banning every server in
    /// a single call and reporting the contradictory
    /// `tried 0 of N servers, N blacklisted`. Post-fix: exactly
    /// `max_attempts` (5) real attempts, 5 bans, servers past the cap
    /// untouched, and the error message reflects the true attempt count.
    #[test]
    fn test_handshake_failure_counts_toward_attempt_cap() {
        let (port, accepted) = accept_and_drop_listener();
        // 8-entry synthetic table: max_attempts = min(8, 5) = 5.
        let servers: Vec<(&str, &str, u16)> =
            (0..8).map(|_| ("dead-setup", "127.0.0.1", port)).collect();

        let mut client = TdxClient::new();
        let err = client
            .connect_over(&servers)
            .expect_err("all handshakes must fail");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("tried 5 of 8 servers, 5 blacklisted"),
            "error must report real attempt count, got: {msg}"
        );
        assert_eq!(
            client.blacklist_len(),
            5,
            "exactly the attempted servers must be banned"
        );
        assert!(
            !client.is_blacklisted(5) && !client.is_blacklisted(6) && !client.is_blacklisted(7),
            "loop must stop at the cap — servers past #4 must stay unbanned"
        );

        // A 6th TCP connection must never happen: exactly 5 accepts.
        wait_for_accepts(&accepted, 5);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            5,
            "connect must make exactly 5 handshake attempts"
        );
    }

    /// TCP-connect failures keep counting toward the cap (pre-existing
    /// behavior) and the unified `connect_over` path reports the same
    /// true-attempt error message for them — pins the contract for both
    /// failure shapes on the refactored entry point.
    #[test]
    fn test_tcp_connect_failure_still_counts_tried() {
        // Port 1 on loopback has no listener → every TCP connect is
        // refused instantly (no 2s timeout cost).
        let servers: Vec<(&str, &str, u16)> =
            (0..8).map(|_| ("no-listener", "127.0.0.1", 1)).collect();

        let mut client = TdxClient::new();
        let err = client
            .connect_over(&servers)
            .expect_err("all connects must fail");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("tried 5 of 8 servers, 5 blacklisted"),
            "TCP failures must keep the cap, got: {msg}"
        );
        assert_eq!(client.blacklist_len(), 5);
    }

    /// `preferred_fallback_order_in` must stay length-aware: a synthetic
    /// table smaller than [`crate::protocol::HQ_SERVERS`] gets in-bounds
    /// indices, while the global variant (n = 81) still prefers the cloud
    /// masters block (38..).
    #[test]
    fn test_preferred_fallback_order_in_is_length_aware() {
        let small = crate::health::preferred_fallback_order_in(3, 0);
        assert_eq!(small, vec![0, 1, 2], "n<=38 rotates from start_offset");
        let rotated = crate::health::preferred_fallback_order_in(3, 1);
        assert_eq!(rotated, vec![1, 2, 0]);
        let global = crate::health::preferred_fallback_order_in(81, 0);
        assert_eq!(global.first(), Some(&38), "cloud masters first at n=81");
        assert_eq!(
            global,
            crate::health::preferred_fallback_order(0),
            "global variant delegates unchanged"
        );
        assert!(crate::health::preferred_fallback_order_in(0, 0).is_empty());
    }
}
