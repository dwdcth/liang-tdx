//! liang-tdx — a Rust client for the TDX (通达信) HQ market-data protocol.
//!
//! The only open-source Rust implementation that still works against TDX
//! servers after the 2026-09-10 handshake change (see the README protocol
//! timeline): the legacy 3-packet tdxpy handshake gets its connections
//! degraded to empty bodies, while this crate's 2-packet `0c02` + `0c03`
//! (`tdxlevel`) setup is verified in production.
//!
//! # Feature coverage
//!
//! All 16 core pytdx standard-HQ commands are implemented at client level
//! (see `docs/` comparison notes): K-lines (stock/index, 0-11 categories),
//! batch level-1 quotes, security count/list, minute-time (current-day in
//! the 2026-09 format + history), transactions (current-day/history), F10
//! company info (category/content), XDXR (除权除息), finance snapshot,
//! sector block files (meta + chunked data), and report-file download.
//! Extras beyond the pytdx matrix: call-auction snapshots (`0x056A`), the
//! online qfq (前复权) pipeline in [`backfill`], market-wide industry
//! classification via [`client::TdxClient::fetch_industry_mapping`], and the
//! zhb.zip report family via [`client::TdxClient::fetch_zhb_reports`] /
//! [`reports`].
//!
//! # Architecture
//!
//! - [`protocol`] — pure wire codec: request builders / response parsers,
//!   the server pool, and the handshake packets. No I/O beyond the
//!   handshake helpers.
//! - [`client`] — [`client::TdxClient`]: one synchronous connection with
//!   retry/reconnect semantics and the `fetch_*` API surface.
//! - [`factory`] — [`factory::TdxClientFactory`]: per-use fresh connections,
//!   probe cache and a two-layer server blacklist.
//! - [`persistent`] — [`persistent::TdxPersistentClient`]: long-lived
//!   connection mode with idle heartbeat, reconnect episodes, degrade
//!   fallback and high-frequency polling watchers.
//! - [`health`] — parallel all-pool handshake probing with RTT ranking.
//! - [`backfill`] — full-window backfill orchestration incl. qfq.
//! - [`minute`], [`transaction`] — wire codecs for the two varint families.
//! - [`block_file`], [`report_file`] — sector-file and report-file payloads.
//! - [`reports`] — zhb.zip report-bundle datasets (sector index defs,
//!   per-stock stats/money-flow, IPO list, special blocks).
//!
//! # Quick start
//!
//! ```no_run
//! use liang_tdx::{TdxClient, Market};
//!
//! # fn main() -> anyhow::Result<()> {
//! let mut client = TdxClient::new();
//! client.connect()?;
//! let bars = client.fetch_bars(Market::SH, "600519", liang_tdx::types::KlineType::Daily, 0, 10)?;
//! println!("got {} daily bars for 600519", bars.len());
//! # Ok(())
//! # }
//! ```

#![deny(missing_docs)]

pub mod backfill;
pub mod block_file;
pub mod client;
pub mod factory;
pub mod health;
pub mod minute;
pub mod persistent;
pub mod pool;
pub mod protocol;
pub mod report_file;
pub mod reports;
pub mod transaction;
pub mod types;
pub use client::TdxClient;
pub use factory::TdxClientFactory;
pub use health::{SharedHealth, TdxServerHealth, new_shared};
pub use persistent::{
    ConnectProvider, FactoryConnectProvider, PersistentConfig, PersistentStats,
    TdxPersistentClient, WatchHandle,
};
pub use pool::{PooledTdxClient, TdxClientPool};
pub use types::{
    BlockFileMeta, CallAuctionBar, CompanyInfoCategory, FinanceInfo, IndustryMapping, KlineBar,
    KlineType, Market, MinuteBar, Quote, SectorEntry, SectorKind, StockInfo, TransactionBar,
    XdxrEvent, detect_market, parse_symbol,
};
