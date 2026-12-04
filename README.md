# liang-tdx

**A Rust client for the TDX (TongDaXin / 通达信) HQ market-data protocol for China A-shares.**

> The only open-source **Rust** implementation that speaks the TDX server
> protocol as changed on **2026-09-10**. rustdx / tdxrs / pytdx / mootdx are
> all stuck on the legacy 3-packet handshake and receive 2-byte empty bodies
> from current-generation servers. (The Go-side
> [injoyai/tdx](https://github.com/injoyai/tdx) is also alive — its
> single-packet handshake still works, see `docs/injoyai-comparison.md`;
> the "only" claim is scoped to the Rust ecosystem.)

[![CI](https://github.com/dwdcth/liang-tdx/actions/workflows/ci.yml/badge.svg)](https://github.com/dwdcth/liang-tdx/actions/workflows/ci.yml)

## Why this exists (protocol timeline)

| When | What happened |
|---|---|
| 2026-05 | This crate replaced Python mootdx/tdxpy with a pure-Rust client (legacy handshake era) |
| 2026-09-10 | **TDX servers changed the connection handshake**: the old 3-packet tdxpy setup (`0c021893…`/`0c021894…02`/`0c03…GBK`) got degraded to "2-byte empty body" replies — K-lines/quotes dead across the board. Simultaneously the k-line request marker changed (`0x01016408` → `0x01007b18`) and vol/amount encoding switched from `u32 + log-decode` to **raw f32 LE** |
| 2026-09~10 | rustdx stalled days after its release; mootdx #157 ("all nodes return empty data") confirmed by many; pytdx unmaintained. The only other completed reverse-engineering: [ShanNing-YU/a-share-tdxdata](https://github.com/ShanNing-YU/a-share-tdxdata) (MIT, Python) |
| 2026-11-02 | This crate completed the adaptation, verified by a **wire-level matrix experiment** (one fresh connection per cell, ruling out rate limiting): the sole switch is the setup handshake. With the new 2-packet setup (`0c02` 13B init + `0c03` 42B tdxlevel auth) the whole legacy command family serves again. Legacy IPs accept the new handshake too — it's a protocol generation split, not a server-generation split |
| 2026-11-03 | Handshake-family probe (`handshake_probe`) refined the mechanism: a **single `0x000D` connect packet (the injoyai/tdx style) is sufficient** — what kills a connection is the LAST TWO packets of the old tdxpy 3-packet setup, not the missing tdxlevel auth; the k-line "version marker" is actually the MsgID field and servers don't validate it. This crate keeps the 2-packet setup (matches the current official client, production-proven). Evidence: `docs/injoyai-comparison.md` §2 |

Full evidence chain (raw-packet dumps, fix diffs, post-fix depth re-test) lives in the
origin repo's `.trellis/tasks/11-02-leigong-trading-system/research/tdx-depth-probe.md`
(to be distilled into docs/ at open-sourcing).

## Features

- **2026 protocol**: 2-packet handshake (`0c02` + `0c03`), k-line marker `0x01007b18`, vol/amount f32 LE decoding, zlib streaming for large responses
- **All 16 core pytdx standard-HQ commands** at client level — K-lines (stock + index, categories 0–11 incl. 1m/quarterly/yearly), batch 5-level quotes, security list + **security count** (`0x044E`, the canonical pagination terminator), finance snapshot, XDXR, current-day + history minute-time, current-day + history transactions, F10 category/content, sector block files, and **report-file download** (`0x06B9` chunked, pytdx `get_report_file` parity)
- **Call auctions** (`0x056A`, ported from injoyai/tdx): opening 09:15–09:25 + SH closing auction snapshots with indicative price / matched / unmatched queue (incl. the >32767-lot sign-flip fix)
- **Market-wide industry mapping** (`fetch_industry_mapping`): `tdxhy.cfg` → TDX-industry (`T`-prefixed) + Shenwan-industry (`X`-prefixed) code per stock — one download covers every listed name
- **zhb.zip report family** (`fetch_zhb_reports` / `reports`): download TDX's post-close config/statistics bundle (~1.4 MB, 47 entries) and parse all seven SH/SZ datasets — sector index definitions `tdxzs.cfg`/`tdxzs3.cfg` (name → 880xxx/881xxx block-index id, the bridge `block_*.dat` lacks), concept aliases `tdxbk.cfg`, per-stock stats `tdxstat.cfg` (PE-TTM/static, dividend yield, 5/10/20/60-day + YTD change, …), money-flow + block membership `tdxstat2.cfg` (turnover, IPO price, 52-week range, owning block id), IPO subscriptions `xgsg.cfg`, and the uncapped special blocks `spblock.dat` (中证2000 / 国证2000 / 融资融券 constituents — no binary-format 400-member limit). Live 2026-11-03 capture: 604+1071 index defs, 8107 stat rows, 36 special blocks / 35362 members; whole pipeline ≈2 s
- **Transactions** (`0x0FC5` current-day / `0x0FB5` history, ported from rustdx v1.7.0, cross-checked against pytdx + injoyai): price/volume/side per tick, auto-paging 1800/2000 per page, history back to ≈2000-06
- **Minute-time dual format** (ported from rustdx v1.7.0, MIT): current-day auto-detects the 2026-09 format (pytdx still mis-parses it — first price 0.01) with legacy fallback; history minute-time per day, **measured depth ≈ year 2000 or listing date** — the deepest free historical minutes anywhere
- **Lunch-break artifact fix**: TDX stamps the 11:30 morning-close bar with "13:00" (confirmed on 300063); the protocol layer unconditionally rewrites it to 11:30 — 13:00 is never a valid bar close on A-share minute series (injoyai has had a conditional variant since 2025-05; ours is order-independent and idempotent)
- **81 servers** (38 legacy + 43×2026-gen, `HQ_SERVERS` ground truth) + all-pool parallel handshake probing, RTT-sorted registry, blacklist with self-healing
- `TdxClientFactory`: fresh connection per use + probe cache (10min TTL) + independent expiring blacklist (30min) — a timed-out blocking task only strands its own connection
- **`TdxPersistentClient` (v0.4.0, long-connection realtime mode)**: one reused TCP connection + idle `get_security_count` heartbeat (30s) + bounded reconnect episodes with exponential backoff + degrade-to-factory fallback that self-heals back to long mode; `watch_quotes` polls level-1 quotes on a dedicated thread (3s target). Connection acquisition delegates to the factory — shared probe cache + blacklist. Tradeoff table: `docs/persistent-mode.md`
- `backfill` module: full-window single-symbol fetch + **xdxr forward adjustment (qfq)** (`r = (prev_close - fh/10 + pg/10*pgj) / (prev_close * (1 + sz/10 + pg/10))` chained, anchored to the latest price, aligned with baostock adjustflag=2, rounded to 0.01 元, volume unadjusted)
- **Live-captured hex regression fixtures** (`tests/live_fixtures.rs`): kline/quotes/xdxr/finance/report-chunk bodies from 2026-gen servers — the first line of defense against the next encoding switch

## Server-side data depth (measured 2026-11, 6 symbols × 6 granularities)

| Granularity | Depth | Earliest bar |
|---|---|---|
| 1m / 1mEx | ~90–100 trading days | ~2026-06 |
| 5m / 15m / 30m / 60m | **~500 trading days (≈2 years)** | 2024-10 |
| Daily | paginates without depth issues | — |
| History minute-time (1m/day) | **≈year 2000 or listing date** | 2000-01 |
| History transactions (0x0FB5/day) | back to ≈2000-06 (rustdx figure) | 2000-06 |
| Call auction (0x056A) | current day | — |
| Report files (tdxhy.cfg / zhb.zip …) | config snapshots | — |

Units: k-line vol = shares, amount = 元 (f32, ~256-元 quantization on large values); quote vol = lots; transaction vol = lots. Mind unit conversions when cross-checking sources (injoyai additionally divides minute-k volume by 100).

## Quick start

```toml
[dependencies]
liang-tdx = "0.4"   # until published, use the git dependency:
                    # liang-tdx = { git = "https://github.com/dwdcth/liang-tdx" }
```

```rust
use liang_tdx::{TdxClient, TdxServerHealth, KlineType, Market};

fn main() -> anyhow::Result<()> {
    // Probe-sorted connect: the first servers in default order may be
    // unreachable from your network.
    let health = TdxServerHealth::probe_all();
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;

    // 15m bars (unadjusted; for qfq see backfill::fetch_symbol_bars)
    let bars = client.fetch_bars(Market::SH, "600519", KlineType::Min15, 0, 800)?;
    println!("got {} bars, first close {}", bars.len(), bars[0].close);

    // History minute-time: 1m price/vol for one day, back to year 2000
    let minute = client.fetch_history_minute_time_data(Market::SH, "600519", 20260101)?;
    println!("{} minute points", minute.len());

    // Full-day ticks for a trading day (price/vol/side), back to 2000-06
    let ticks = client.fetch_history_transaction_day(Market::SZ, "000001", 20261030)?;
    println!("{} ticks", ticks.len());

    // Market-wide industry classification (tdxhy.cfg, ~5300 rows)
    let hy = client.fetch_industry_mapping()?;
    println!("{} industry rows", hy.len());

    // zhb.zip report bundle: sector index defs + per-stock stats/money-flow
    // + IPO list + uncapped special blocks (中证2000 etc.)
    let zhb = client.fetch_zhb_reports()?;
    println!(
        "{} sector indices, {} stat rows, {} special blocks",
        zhb.sector_indices.len(),
        zhb.stock_stats.len(),
        zhb.special_blocks.len()
    );
    Ok(())
}
```

### Examples

```bash
cargo run --example smoke_test          # end-to-end: kline/quotes/list/xdxr/finance/index
cargo run --example new_features_smoke  # transactions/call-auction/count/F10
cargo run --example report_file_smoke   # report files + industry mapping + zhb.zip
cargo run --example zhb_reports_smoke   # zhb.zip datasets: stats/money-flow/IPO/special blocks
cargo run --example persistent_smoke   # long-connection mode: 60s x 3s quote watch + reuse stats
cargo run --example depth_probe         # real pagination depth (36-combo matrix)
cargo run --example minute_smoke        # minute dual-format + history depth
cargo run --example lunch_probe         # lunch-break artifact reproduction
cargo run --example protocol_probe      # wire-level handshake matrix (forensics)
cargo run --example handshake_probe     # handshake-family comparison probe
cargo run --example fixture_dump        # capture live response hex for fixtures
```

### Backfill example (optional `duckdb` feature)

`tdx_backfill` (800-symbol full-window qfq persistence + audit) needs DuckDB;
it sits behind a feature so the library stays **zero-C-dependency** by default:

```bash
# Prereq: prebuilt libduckdb shared library (or switch to the bundled feature)
export DUCKDB_LIB_DIR=/path/to/duckdb        # with libduckdb.so
export DUCKDB_INCLUDE_DIR=/path/to/duckdb    # with duckdb.h

cargo run --features duckdb --example tdx_backfill -- --help
```

DuckDB is linked dynamically (static channel retired in the liang repo,
2026-12-04); `libduckdb.so` must be resolvable at runtime (rpath or
`LD_LIBRARY_PATH`).

## Module layout

| Module | Responsibility |
|---|---|
| `protocol` | Wire codec, handshake, server list (single source of truth) |
| `client` | `TdxClient`: connect / retry / blacklist / every fetch entry point |
| `factory` | `TdxClientFactory`: per-use fresh connections + health cache |
| `persistent` | `TdxPersistentClient`: long connection + heartbeat + reconnect/degrade + `watch_quotes` polling |
| `health` | 81-server parallel probe + RTT-sorted registry |
| `minute` | Minute-time dual-format codec (rustdx port, 2 live hex fixtures) |
| `transaction` | Transactions current-day/history (rustdx port + injoyai semantics, 2 live fixtures) |
| `backfill` | Full-window fetch + xdxr qfq (no persistence — caller's job) |
| `block_file` | Sector `.dat` parsing (concept/industry/region/style) |
| `report_file` | Report-file download + tdxhy.cfg industry mapping |
| `reports` | zhb.zip report-bundle datasets (sector index defs, per-stock stats, money-flow, IPO, special blocks) |
| `types` | `KlineBar` / `Quote` / `XdxrEvent` / `MinuteBar` / `TransactionBar` / `CallAuctionBar` / `IndustryMapping` / market detection |

## Usage guidelines

- TDX public servers have no SLA and no auth: bring your own politeness rate limit (the backfill paths self-limit to ~10 req/s)
- For long jobs use per-use fresh connections (`TdxClientFactory`) and trade up to a new client on failure instead of retrying a dead one
- For intraday quasi-realtime polling use `TdxPersistentClient` (`watch_quotes`, 3s target) — one reused connection + heartbeat; see `docs/persistent-mode.md` for the long-vs-short tradeoff table
- Early-warning for the next protocol change: run a daily canary with one minimal request per handshake family; the empty-body signature (`20 03`) is the alarm

## Roadmap

- **Phase 1 (private polishing)**: ✅ rustdoc English + `deny(missing_docs)`; ✅ CI (fmt/clippy/test/doc); ✅ live hex fixtures (kline/quotes/xdxr/finance/report chunks); ⬜ expand fixtures to minute/quote edge cases
- **Phase 2 (open-source release)**: distill docs/ forensics, publish to crates.io, community-maintained server pool
- Explicitly not absorbed: tdx-api dockerization, tdxrs PR#14 v2 frames (kept as a channel-B archive), exhq extended quotes (futures/HK — out of scope), Beijing Stock Exchange, the calc-server report variant (`tdxfin/gpcw*` archives; served by baostock in the liang stack). See `docs/injoyai-comparison.md` §3/§5

## Acknowledgements

- [rustdx](https://github.com/jackluo2012/rustdx) (MIT, v1.7.0) — source of the minute-time and transaction ports
- [injoyai/tdx](https://github.com/injoyai/tdx) (MIT) — source of the call-auction port; cross-check reference for transaction paging semantics, F10 request layout, and the report-file frame length rule
- [pytdx](https://github.com/rainx/pytdx) — the de-facto community documentation of the TDX protocol
- [mootdx](https://github.com/mootdx/mootdx) — server list and cloud mirrors
- [ShanNing-YU/a-share-tdxdata](https://github.com/ShanNing-YU/a-share-tdxdata) (MIT) — the 2026-09 protocol reverse-engineering and the 43 new-gen servers

## License

MIT OR Apache-2.0, at your option. Data rights belong to the respective sources; research use only, comply with local regulations.

---

# 中文版

**A 股通达信（TDX）行情协议的 Rust 客户端。**

> 当前唯一支持 **2026-09-10 之后 TDX 服务端协议** 的开源 **Rust** 实现。
> rustdx / tdxrs / pytdx / mootdx 主干均停留在旧三包握手，对新代服务器的
> K 线端点只能收到 2 字节空体。（Go 侧 [injoyai/tdx](https://github.com/injoyai/tdx)
> 亦活跃——实测其单包握手仍可用，见 `docs/injoyai-comparison.md`；"唯一"限定于 Rust 生态。）

## 协议变更年表

| 时间 | 事件 |
|---|---|
| 2026-05 | 本 crate 以纯 Rust 重写替代 Python mootdx/tdxpy（旧三包握手时代） |
| 2026-09-10 | **TDX 服务端更换连接握手协议**：老 3 包 tdxpy setup 被降级为"只回 2 字节空体"——K 线 / quotes 全线拿不到数；K 线版本标识换代（`0x01016408` → `0x01007b18`），vol/amount 从 `u32 对数解码` 变为**裸 f32 LE** |
| 2026-09~10 | rustdx 发版次日即停更；mootdx #157 多人复现"所有节点空数据"；pytdx 无修复。唯一完成新协议逆向的另有 [ShanNing-YU/a-share-tdxdata](https://github.com/ShanNing-YU/a-share-tdxdata)（MIT，Python） |
| 2026-11-02 | 本 crate 完成适配并经**线级矩阵实验**定案：唯一开关是 setup 握手；换新 2 包握手（`0c02` 13B init + `0c03` 42B tdxlevel 认证）后老命令族原样恢复供数；老代 IP 同样接受新握手——是**协议代**之分，不是服务器新旧之分 |
| 2026-11-03 | 握手族对照探针细化机理：**单一 `0x000D` 连接包即可供数**——打废连接的是旧 tdxpy 3 包握手的后续两包；K 线"版本标识"实为 MsgID 字段，服务器不校验。本 crate 维持 2 包握手（与官方客户端一致、已生产验证） |

完整取证链见原仓库 `tdx-depth-probe.md`（开源时随 Phase 2 整理进 docs/）。

## 特性

- **2026 新协议**：2 包握手、K 线标识 `0x01007b18`、vol/amount f32 LE、zlib 流式大响应
- **pytdx 标准 16 命令全数客户端级覆盖**（K 线 / 五档 quotes / 列表 + 证券总数 / 财务 / xdxr / 分时当日 + 历史 / 逐笔当日 + 历史 / F10 目录 + 正文 / 板块文件 / **报表文件下载** `0x06B9`）
- **集合竞价**（`0x056A`，injoyai 移植）：开盘 + 沪市收盘竞价逐快照（含 >32767 手方向翻转修复）
- **全市场行业映射**（`fetch_industry_mapping`）：`tdxhy.cfg` 一次下载 ≈5300 行，每只股票的通达信行业（T 前缀）+ 申万行业（X 前缀）代码
- **zhb.zip 报表族**（`fetch_zhb_reports` / `reports` 模块）：盘后配置统计总包一次下载（≈1.4MB / 47 条目）全解析——板块指数定义 `tdxzs.cfg`/`tdxzs3.cfg`（名称→880xxx/881xxx 板块指数 id，`block_*.dat` 缺的桥）、概念简称↔全称 `tdxbk.cfg`、个股统计 `tdxstat.cfg`（PE-TTM/静态、股息率、5/10/20/60 日与年初至今涨跌幅…）、资金流向+板块归属 `tdxstat2.cfg`（成交额、IPO 发行价、52 周高低、所属板块 id）、新股申购 `xgsg.cfg`、无上限专业板块 `spblock.dat`（中证2000 / 国证2000 / 融资融券成分——绕开二进制板块 400 成分帽）。2026-11-03 实测：604+1071 指数定义、8107 统计行、36 板块 / 35362 成分，全程 ≈2s
- **逐笔成交**（rustdx v1.7.0 移植 + pytdx/injoyai 三方交叉校验）：当日 1800/页、历史 2000/页自动拼接，历史深度 ≈2000-06
- **分时双格式**（rustdx 移植）：当日分时自动识别 2026-09 新格式（pytdx 至今误解析）+ 老格式回退；历史分时**实测深度 ≈2000 年或上市日**
- **午休边界伪影修正**：当日 11:30 收盘 bar 被 TDX 盖 "13:00" 戳，协议层无条件改写为 11:30（幂等、时序无关）
- **81 条服务器** + 全池并行握手探测、RTT 排序、双层黑名单与自愈
- `TdxClientFactory`：per-use 新鲜连接 + 健康缓存（10min）+ 独立黑名单（30min）
- **`TdxPersistentClient`（v0.4.0 长连实时模式）**：一条复用 TCP 连接 + 空闲心跳（30s，`get_security_count`）+ 有界指数退避重连 episode + 耗尽降级短连（自愈晋升回长连）；`watch_quotes` 专用线程高频轮询（目标 3s）。连接获取委托 Factory，共享探测缓存与黑名单；取舍表见 `docs/persistent-mode.md`
- `backfill`：全窗口取数 + **xdxr 前复权**（锚定最新价，对齐 baostock adjustflag=2，四舍五入到分，量不复权）
- **实抓 hex 回归资产**（`tests/live_fixtures.rs`）：K 线 / quotes / xdxr / 财务 / 报表块 5 组 2026 新代实盘样本

## 服务器端深度（2026-11 实测）

1m ~90-100 交易日；5m-60m **≈500 交易日（2 年）**；日线翻页无上限；历史分时与历史逐笔 ≈2000 年起；集合竞价当日；报表文件为配置快照。单位：K 线量=股、quotes/逐笔量=手，跨源对比注意换算。

## 快速开始 / Examples / Backfill / 模块结构 / 使用守则 / Roadmap / 致谢 / 许可

与英文版一一对应（代码与命令以英文版为准）：依赖 `liang-tdx = "0.4"`；examples 含 `persistent_smoke`（长连 60s×3s 观察冒烟）；可选 `duckdb` feature 走 `tdx_backfill`；模块表多 `persistent`（长连 + 心跳 + 重连/降级 + `watch_quotes` 轮询）；Roadmap Phase 1 的 rustdoc/CI/fixture 已完成；不吸收清单与致谢名单以英文版为准。MIT OR Apache-2.0 双许可，数据版权归各数据源，仅供研究。
