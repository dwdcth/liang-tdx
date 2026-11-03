//! TDX 分钟线主数据回补工具（雷公 PR0 数据集定版第一步，任务 11-02）。
//!
//! 数据集定版结论（research/data-validation-report-v2.md §5）：两年窗口
//! （2024-11~2026-11）改用 TDX 作主数据，baostock 降级为深段补足 + 交叉
//! 验证基准。本工具对 phase_a_symbols.txt 的 800 只成分股拉取 15m/60m
//! 全保留窗（2024-10 起，翻页到底），本地前复权后落 parquet，再由
//! liang-data 的 `minute_ingest batch` 覆盖摄取进 `min15m_<code>` /
//! `min1h_<code>` key 空间（同一 key，TDX 行取代 baostock 行成为主数据）。
//!
//! 放在 liang-tdx examples（而非 liang-data）：回补关键路径不依赖
//! liang-core/liang-data 的编译状态，只需 liang-tdx + duckdb。
//!
//! 前复权口径（锚定最新价，与 baostock adjustflag=2 对齐）：
//! - TDX 抓不复权价。除权因子来自 TDX xdxr 事件（category=1 除权除息，
//!   fenhong/songzhuangu/peigu 均按每 10 股）+ TDX 日线前收盘：
//!   `r = (prev_close - fh/10 + pg/10*pgj) / (prev_close * (1 + sz/10 + pg/10))`
//!   bar 日期 < ex_date 的价格 × 其后所有事件 r 的连乘积；ex-date 当天起
//!   用新价（不乘）。输出四舍五入到分（baostock qfq 同为 2 位小数）。
//! - duckdb `stock_dividend` 表（liang-data cache.rs migration v6）只有
//!   现金分红 `dividend_per_10`，缺送转/配股字段 → 用作 qa 子命令的交叉
//!   核对，不作因子主源（送转股用它会得到错误因子，002594 型尤甚）。
//! - volume 保持 TDX 原值（股，与 bars 表既有量纲一致；qfq 不缩放量，
//!   v2 已证 baostock 量纲同股且 99.4% 一致）。
//!
//! 运行（liang-server 目录下）：
//! ```bash
//! # 回补（逐股断点续传，状态在 scripts/tdx_backfill/state.json）
//! cargo run -q -p liang-tdx --example tdx_backfill -- backfill \
//!   --symbols scripts/baostock_backfill/phase_a_symbols.txt \
//!   --out scripts/tdx_backfill/parquet --state scripts/tdx_backfill/state.json
//! # 选项: --only 600519,000001  --refresh（忽略 done 强制重拉）
//!
//! # 日线深回补（--daily-only：只拉 xdxr+日线页 ≈3.3 年并前复权，
//! # 落 <code>_1d.parquet；状态用独立 state_daily.json，不碰分钟回补状态）
//! cargo run -q -p liang-tdx --example tdx_backfill -- backfill --daily-only \
//!   --symbols scripts/baostock_backfill/phase_a_symbols.txt \
//!   --out scripts/tdx_backfill/parquet --state scripts/tdx_backfill/state_daily.json
//!
//! # 质检（parquet vs 库内 baostock qfq 基准 + 002475=47.29 判决）
//! cargo run -q -p liang-tdx --example tdx_backfill -- qa \
//!   --db data/cache.duckdb --parquet-dir scripts/tdx_backfill/parquet \
//!   --state scripts/tdx_backfill/state.json
//!
//! # 覆盖核查（<code>+daily 行数分布 / 抽样首末 / 600519 1d↔15m 末根一致）
//! cargo run -q -p liang-tdx --example tdx_backfill -- audit \
//!   --db data/cache.duckdb --symbols scripts/baostock_backfill/phase_a_symbols.txt
//! ```
//! 全流程编排（fetch → qa → 等 Phase A 管道退出 → 覆盖摄取 → 报告）见
//! `scripts/tdx_backfill/run_backfill.sh`。
//!
//! 取数/因子核心已提炼到 `liang_tdx::backfill`（2026-11 按需下载增量，
//! liang-api 扫描管线共用同一事实源）；本 example 只保留批处理编排
//! （断点状态 / parquet 落盘 / qa / 摄取）。行为差异：核心函数改为总是
//! 拉日线（原版仅窗口内有候选除权事件才拉）——每标的多 1 次请求，
//! parquet 与 state 产出不变。

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context, Result, anyhow};

use liang_tdx::backfill::{FactorEvent, QfqBar, WINDOW_START, fetch_symbol_bars};
use liang_tdx::client::TdxClient;
use liang_tdx::health::TdxServerHealth;
use liang_tdx::types::KlineType;

/// 连续失败熔断阈值：TDX 系统性故障时不空烧 800 只。
const ABORT_AFTER_CONSEC_FAILS: usize = 15;
/// (parquet slug, TDX 周期)。slug 兼容 minute_ingest batch 的
/// `<code>_<slug>.parquet` 命名；60m 的 key/frequency 是 `1h`。
const FREQS: [(&str, KlineType); 2] = [("15m", KlineType::Min15), ("1h", KlineType::Hour1)];

/// qa 默认抽查股：600519（v2 C 级 21.4%，因子台阶样板）、000001（v2 A 级
/// 1.27%）、300308（v2 最差 C 级 67.1%）、002475（47.29 四源判决 bar）。
const QA_SYMBOLS: [&str; 4] = ["600519", "000001", "300308", "002475"];
/// 002475 2026-10-22 14:00 15m close 的 v2 终审判决值（baostock 47.31 为错）。
const QA_002475_JUDGMENT: (&str, f64) = ("2026-10-22 14:00", 47.29);
/// v2 报告 §1 茅台 4 次分红段累计因子台阶（最旧段 → 最新段）。
const QA_600519_STEPS: [f64; 5] = [0.9276, 0.9421, 0.9605, 0.9769, 1.0000];

// ── 数据类型 ─────────────────────────────────────────────────────────────────

/// 一次 (symbol × freq) 的回补状态。
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct FreqState {
    /// "done" | "failed"。
    status: String,
    error: Option<String>,
    bars: usize,
    first: Option<String>,
    last: Option<String>,
    /// 翻页页界重叠去重掉的 bar 数。
    dup: usize,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct SymbolState {
    /// key = "15m" / "1h"。
    freqs: BTreeMap<String, FreqState>,
    factors: Vec<FactorEvent>,
    warnings: Vec<String>,
}

/// 断点状态（逐 symbol 持久化，崩溃/中断后续跑跳过 done）。
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct RunState {
    window_start: String,
    window_end: String,
    updated_at: String,
    symbols: BTreeMap<String, SymbolState>,
}

// ── 除权因子与去重：见 lib `liang_tdx::backfill`（单一事实源） ────────────

// ── parquet 落盘（in-memory duckdb → COPY TO，无主库锁竞争） ────────────────

/// 写 parquet。schema 兼容 `DuckdbCache::ingest_minute_parquet`（datetime +
/// open/high/low/close/volume 必需；amount/source 为溯源附加列，摄取时
/// 忽略——bar 来源标记 = "tdx"）。
fn write_parquet(bars: &[QfqBar], path: &Path) -> Result<()> {
    let conn = duckdb::Connection::open_in_memory()?;
    conn.execute_batch(
        "CREATE TABLE t(datetime VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, \
         close DOUBLE, volume DOUBLE, amount DOUBLE, source VARCHAR)",
    )?;
    {
        let mut app = conn.appender("t")?;
        for b in bars {
            app.append_row((
                b.dt.as_str(),
                b.open,
                b.high,
                b.low,
                b.close,
                b.volume,
                b.amount,
                "tdx",
            ))?;
        }
        app.flush()?;
    }
    let p = path.to_string_lossy().replace('\'', "''");
    conn.execute_batch(&format!(
        "COPY (SELECT datetime, open, high, low, close, volume, amount, source FROM t) \
         TO '{p}' (FORMAT PARQUET)"
    ))?;
    Ok(())
}

/// 读回 parquet（qa 用），按 datetime 升序。
fn read_parquet_bars(path: &Path) -> Result<Vec<QfqBar>> {
    let conn = duckdb::Connection::open_in_memory()?;
    let p = path.to_string_lossy().replace('\'', "''");
    let mut stmt = conn.prepare(&format!(
        "SELECT datetime, open, high, low, close, volume, amount \
         FROM read_parquet('{p}') ORDER BY datetime"
    ))?;
    let rows = stmt.query_map([], |row| {
        Ok(QfqBar {
            dt: row.get(0)?,
            open: row.get(1)?,
            high: row.get(2)?,
            low: row.get(3)?,
            close: row.get(4)?,
            volume: row.get(5)?,
            amount: row.get(6)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

// ── 小工具 ───────────────────────────────────────────────────────────────────

fn now_str() -> String {
    chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

/// 符号清单：每行一个 6 位代码，`#` 后为注释。
fn load_symbols(path: &str) -> Result<Vec<String>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read symbols {path}"))?;
    let out: Vec<String> = text
        .lines()
        .map(|l| l.split('#').next().unwrap_or("").trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    if out.is_empty() {
        return Err(anyhow!("no symbols loaded from {path}"));
    }
    Ok(out)
}

fn arg_value(args: &[String], name: &str) -> String {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| {
            eprintln!("missing required argument {name}");
            std::process::exit(2);
        })
}

fn csv_arg(args: &[String], name: &str) -> Option<Vec<String>> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(|s| {
            s.split(',')
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect()
        })
}

/// 状态原子写（tmp + rename）：逐 symbol 落盘，崩溃不损坏。
fn save_state(state: &RunState, path: &Path) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    let mut f = File::create(&tmp)?;
    f.write_all(serde_json::to_string_pretty(state)?.as_bytes())?;
    f.sync_all().ok();
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// duckdb 打开带锁重试（Phase A 摄取 / liang-server 持锁时排队，不抢锁）。
/// qa 只读不迁移（不走 DuckdbCache），打开即查即释放。
fn open_db_retry(path: &str) -> Result<duckdb::Connection> {
    let mut last = anyhow!("unreachable");
    for i in 0..12 {
        match duckdb::Connection::open(path) {
            Ok(c) => return Ok(c),
            Err(e) => {
                last = anyhow!("{e}");
                eprintln!("[duckdb] open locked/busy ({}/12) — sleep 5s", i + 1);
                std::thread::sleep(std::time::Duration::from_secs(5));
            }
        }
    }
    Err(last.context("duckdb open failed after 12 retries"))
}

// ── 回补 ─────────────────────────────────────────────────────────────────────

struct FetchOut {
    freqs: BTreeMap<String, FreqState>,
    factors: Vec<FactorEvent>,
    warnings: Vec<String>,
}

/// 拉取单 symbol 的全部 pending 周期（核心取数走 lib
/// `liang_tdx::backfill::fetch_symbol_bars`，本函数只做 parquet 落盘与
/// 断点状态映射）。pending 之外的周期数据已拉回但不落盘（断点续传时
/// 其 parquet 已存在）。
///
/// `daily_only`：走 `fetch_symbol_daily`（仅 xdxr + 日线页 2 请求，无分钟
/// 翻页），pending 恒为 `[("1d", Daily)]`——日线深回补模式（1d FSM 暖机）。
fn fetch_symbol(
    health: &liang_tdx::health::SharedHealth,
    client: &mut TdxClient,
    code: &str,
    pending: &[(&'static str, KlineType)],
    out_dir: &Path,
    today: &str,
    daily_only: bool,
) -> Result<FetchOut> {
    let out = if daily_only {
        liang_tdx::backfill::fetch_symbol_daily(health, client, code, today, |_| {})?
    } else {
        fetch_symbol_bars(health, client, code, WINDOW_START, today, |_| {})?
    };
    if !out.factors.is_empty() {
        eprintln!(
            "{code} 因子: {}",
            out.factors
                .iter()
                .map(|f| format!("{}×{:.6}", f.ex_date, f.r))
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
    let mut freqs = BTreeMap::new();
    for (slug, bars, dup) in [
        ("15m", &out.bars_15m, out.dup_15m),
        ("1h", &out.bars_1h, out.dup_1h),
        ("1d", &out.bars_1d, 0),
    ] {
        if !pending.iter().any(|(s, _)| *s == slug) {
            continue;
        }
        let path = out_dir.join(format!("{code}_{slug}.parquet"));
        if bars.is_empty() {
            freqs.insert(
                slug.to_string(),
                FreqState {
                    status: "done".into(),
                    error: Some("0 bars（长期停牌/未上市？）".into()),
                    dup,
                    ..Default::default()
                },
            );
            continue;
        }
        write_parquet(bars, &path)?;
        freqs.insert(
            slug.to_string(),
            FreqState {
                status: "done".into(),
                error: None,
                bars: bars.len(),
                first: bars.first().map(|b| b.dt.clone()),
                last: bars.last().map(|b| b.dt.clone()),
                dup,
            },
        );
    }
    Ok(FetchOut {
        freqs,
        factors: out.factors,
        warnings: out.warnings,
    })
}

fn cmd_backfill(args: &[String]) -> Result<()> {
    let symbols_path = arg_value(args, "--symbols");
    let out_dir = PathBuf::from(arg_value(args, "--out"));
    let state_path = PathBuf::from(arg_value(args, "--state"));
    let only = csv_arg(args, "--only");
    let refresh = args.iter().any(|a| a == "--refresh");
    let daily_only = args.iter().any(|a| a == "--daily-only");
    std::fs::create_dir_all(&out_dir)?;

    let mut symbols = load_symbols(&symbols_path)?;
    if let Some(o) = &only {
        symbols.retain(|s| o.contains(s));
    }
    let today = chrono::Local::now().format("%Y-%m-%d").to_string();

    let mut state: RunState = if state_path.exists() {
        serde_json::from_reader(File::open(&state_path)?)
            .with_context(|| format!("parse state {}", state_path.display()))?
    } else {
        RunState {
            window_start: if daily_only {
                "daily-page(800/page ≈3.3y)".into()
            } else {
                WINDOW_START.into()
            },
            ..Default::default()
        }
    };
    state.window_end = today.clone();
    println!(
        "=== TDX 回补 ==={} symbols={} out={} state={} window=[{}..{today}] refresh={refresh} ===",
        if daily_only {
            "（日线深回补 --daily-only）"
        } else {
            "（分钟线主数据）"
        },
        symbols.len(),
        out_dir.display(),
        state_path.display(),
        if daily_only {
            "daily-page"
        } else {
            WINDOW_START
        },
    );

    // 健康排序连接（smoke_test / validate_minute 同款：先 probe 全表，最快可达服务器优先）。
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health.clone());
    client.connect()?;

    let t0 = Instant::now();
    let (mut done, mut failed, mut skipped) = (0usize, 0usize, 0usize);
    let mut total_bars = 0usize;
    let mut consec = 0usize;
    for code in &symbols {
        let pending: Vec<(&'static str, KlineType)> = if daily_only {
            vec![("1d", KlineType::Daily)]
        } else {
            FREQS.to_vec()
        }
        .into_iter()
        .filter(|(slug, _)| {
            refresh
                || state
                    .symbols
                    .get(code)
                    .and_then(|s| s.freqs.get(*slug))
                    .is_none_or(|f| f.status != "done")
        })
        .collect();
        if pending.is_empty() {
            skipped += 1;
            continue;
        }
        match fetch_symbol(
            &health,
            &mut client,
            code,
            &pending,
            &out_dir,
            &today,
            daily_only,
        ) {
            Ok(out) => {
                done += 1;
                consec = 0;
                for (slug, fs) in &out.freqs {
                    println!(
                        "{code} {slug}: {} bars [{} .. {}] dup={} factors={} -> {}",
                        fs.bars,
                        fs.first.as_deref().unwrap_or("-"),
                        fs.last.as_deref().unwrap_or("-"),
                        fs.dup,
                        out.factors.len(),
                        out_dir.join(format!("{code}_{slug}.parquet")).display()
                    );
                    if let Some(e) = &fs.error {
                        println!("{code} {slug}: NOTE {e}");
                    }
                }
                total_bars += out.freqs.values().map(|f| f.bars).sum::<usize>();
                let st = state.symbols.entry(code.clone()).or_default();
                for (slug, fs) in out.freqs {
                    st.freqs.insert(slug, fs);
                }
                st.factors = out.factors;
                st.warnings = out.warnings;
            }
            Err(e) => {
                failed += 1;
                consec += 1;
                eprintln!("{code}: FAILED ({e:#}) — 标记 failed，重跑本命令可断点重试");
                let st = state.symbols.entry(code.clone()).or_default();
                for (slug, _) in &pending {
                    st.freqs.insert(
                        slug.to_string(),
                        FreqState {
                            status: "failed".into(),
                            error: Some(format!("{e:#}")),
                            ..Default::default()
                        },
                    );
                }
                if consec >= ABORT_AFTER_CONSEC_FAILS {
                    state.updated_at = now_str();
                    save_state(&state, &state_path)?;
                    return Err(anyhow!(
                        "连续 {consec} 只失败 — TDX 系统性故障，熔断退出（已拉取数据保留）"
                    ));
                }
            }
        }
        state.updated_at = now_str();
        save_state(&state, &state_path)?;
    }
    println!(
        "=== 回补结束 done={done} failed={failed} skipped(done)={skipped} bars={total_bars} elapsed={}s ===",
        t0.elapsed().as_secs()
    );
    if failed > 0 {
        eprintln!("!!! {failed} 只失败：重跑本命令将只重试 failed/缺失（断点续传）");
    }
    Ok(())
}

// ── 质检（qa）───────────────────────────────────────────────────────────────

struct QaCmp {
    strict_n: usize,
    strict_ok: usize,
    adj_n: usize,
    adj_ok: usize,
    miss_bs: usize,
    miss_mine: usize,
    max_dev: f64,
}

/// 我的 parquet（tdx qfq）vs 库内 baostock qfq 基准，逐 bar OHLC 对比。
/// 严格段（最后一个除权日之后，双方都不复权）容差 0.011；复权段容差
/// 0.012 + 0.02%·价（v2 报告口径）。只比两窗口重叠部分。
fn qa_compare(mine: &[QfqBar], bs: &[QfqBar], last_ex: Option<&str>) -> QaCmp {
    let mut c = QaCmp {
        strict_n: 0,
        strict_ok: 0,
        adj_n: 0,
        adj_ok: 0,
        miss_bs: 0,
        miss_mine: 0,
        max_dev: 0.0,
    };
    let mut bs_map: BTreeMap<&str, &QfqBar> = BTreeMap::new();
    for b in bs {
        bs_map.insert(b.dt.as_str(), b);
    }
    let (Some(f), Some(l)) = (bs.first(), bs.last()) else {
        return c;
    };
    let (lo, hi) = (&f.dt[..10], &l.dt[..10]);
    let mut used: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    for b in mine {
        let day = &b.dt[..10];
        if day < lo || day > hi {
            continue; // tdx 窗比 baostock 基准宽（2024-10 前段 + 最新尾巴）
        }
        let Some(x) = bs_map.get(b.dt.as_str()) else {
            c.miss_bs += 1;
            continue;
        };
        used.insert(x.dt.as_str());
        let strict = last_ex.is_none_or(|d| day >= d);
        let devs = [
            (b.open - x.open).abs(),
            (b.high - x.high).abs(),
            (b.low - x.low).abs(),
            (b.close - x.close).abs(),
        ];
        let maxd = devs.iter().cloned().fold(0.0_f64, f64::max);
        let tol = if strict {
            0.011
        } else {
            0.012 + 0.0002 * b.close.max(b.open)
        };
        let ok = devs.iter().all(|d| *d <= tol);
        if strict {
            c.strict_n += 1;
            if ok {
                c.strict_ok += 1;
            }
        } else {
            c.adj_n += 1;
            if ok {
                c.adj_ok += 1;
            }
        }
        c.max_dev = c.max_dev.max(maxd);
    }
    for dt in bs_map.keys() {
        if !used.contains(dt) && &dt[..10] >= lo && &dt[..10] <= hi {
            c.miss_mine += 1;
        }
    }
    c
}

/// 库内 baostock 基准行（key=min15m_<code>，volume 不参与价格对比）。
fn load_bs_baseline(conn: &duckdb::Connection, key: &str) -> Result<Vec<QfqBar>> {
    let mut stmt = conn.prepare(
        "SELECT datetime, open, high, low, close FROM bars \
         WHERE symbol = ? AND frequency = '15m' ORDER BY datetime",
    )?;
    let rows = stmt.query_map([key], |row| {
        Ok(QfqBar {
            dt: row.get(0)?,
            open: row.get(1)?,
            high: row.get(2)?,
            low: row.get(3)?,
            close: row.get(4)?,
            volume: 0.0,
            amount: 0.0,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// stock_dividend 表行（ex_date, dividend_per_10, progress）——qa 交叉核对。
fn load_stock_dividend(conn: &duckdb::Connection, code: &str) -> Vec<(String, f64, String)> {
    let sql = format!(
        "SELECT ex_date, dividend_per_10, progress FROM stock_dividend \
         WHERE code = '{code}' AND ex_date IS NOT NULL AND ex_date >= '{WINDOW_START}' \
         ORDER BY ex_date"
    );
    let Ok(mut stmt) = conn.prepare(&sql) else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, f64>(1)?,
            row.get::<_, String>(2)?,
        ))
    }) else {
        return Vec::new();
    };
    rows.filter_map(|r| r.ok()).collect()
}

/// 单股质检打印：因子表 + （600519）v2 台阶互证 + （002475）判决 bar +
/// baostock 基准对比 + stock_dividend 交叉核对。
fn qa_symbol(conn: &duckdb::Connection, code: &str, pq_dir: &Path, state: &RunState) {
    println!("\n── {code} ──");
    let pq15 = pq_dir.join(format!("{code}_15m.parquet"));
    let Ok(mine) = read_parquet_bars(&pq15) else {
        println!("  无 parquet（未回补？）");
        return;
    };
    let factors = state
        .symbols
        .get(code)
        .map(|s| s.factors.clone())
        .unwrap_or_default();
    let last_ex = factors.last().map(|f| f.ex_date.clone());
    println!(
        "  tdx-qfq: {} bars [{} .. {}] factors={}",
        mine.len(),
        mine.first().map(|b| b.dt.as_str()).unwrap_or("-"),
        mine.last().map(|b| b.dt.as_str()).unwrap_or("-"),
        factors.len()
    );
    for f in &factors {
        println!(
            "    {} r={:.6} prev_close={:.2} fh={} sz={} pg={}",
            f.ex_date, f.r, f.prev_close, f.fenhong_per_10, f.songzhuangu_per_10, f.peigu_per_10
        );
    }
    // 600519：累计台阶 vs v2 报告 §1 的四次分红台阶。
    if code == "600519" && !factors.is_empty() {
        let n = factors.len();
        let suffix: Vec<f64> = (0..=n)
            .map(|i| factors[i..].iter().map(|f| f.r).product::<f64>())
            .collect();
        if suffix.len() == QA_600519_STEPS.len() {
            let maxd = suffix
                .iter()
                .zip(&QA_600519_STEPS)
                .map(|(a, b)| (a - b).abs())
                .fold(0.0, f64::max);
            println!(
                "    累计台阶 [{}] vs v2 {:?} → max|Δ|={maxd:.5} {}",
                suffix
                    .iter()
                    .map(|v| format!("{v:.4}"))
                    .collect::<Vec<_>>()
                    .join(" "),
                QA_600519_STEPS,
                if maxd <= 0.001 { "✅" } else { "❌" }
            );
        } else {
            println!(
                "    累计台阶 {:?}（事件数 {n} 与 v2 的 4 不同——窗口边界差，人工核对）",
                suffix
            );
        }
    }
    // 002475：v2 终审判决 bar。
    if code == "002475" {
        match mine.iter().find(|b| b.dt == QA_002475_JUDGMENT.0) {
            Some(b) => {
                let ok = (b.close - QA_002475_JUDGMENT.1).abs() <= 0.005;
                println!(
                    "    判决 bar {} 15m close={} vs {} → {}",
                    QA_002475_JUDGMENT.0,
                    b.close,
                    QA_002475_JUDGMENT.1,
                    if ok { "✅ PASS" } else { "❌ FAIL" }
                );
            }
            None => println!("    判决 bar {} 不在数据中 ❌", QA_002475_JUDGMENT.0),
        }
    }
    // baostock 基准对比（30 只样本仍在库内时有效；被覆盖后 100% 自比无意义）。
    let key = format!("min15m_{code}");
    let bs = load_bs_baseline(conn, &key).unwrap_or_default();
    if bs.is_empty() {
        println!("  库内无 baostock 基准（key={key}）— 跳过对比");
    } else {
        let c = qa_compare(&mine, &bs, last_ex.as_deref());
        let pct = |n: usize, d: usize| {
            if d > 0 {
                format!("{:.2}%", n as f64 / d as f64 * 100.0)
            } else {
                "-".into()
            }
        };
        println!(
            "  vs baostock(库内 {} bars): 严格段 ok={}/{} ({}) 复权段 ok={}/{} ({}) maxdev={:.3} 缺bs={} 缺tdx={}",
            bs.len(),
            c.strict_ok,
            c.strict_n,
            pct(c.strict_ok, c.strict_n),
            c.adj_ok,
            c.adj_n,
            pct(c.adj_ok, c.adj_n),
            c.max_dev,
            c.miss_bs,
            c.miss_mine
        );
        let expect = match code {
            "000001" => "v2 A 级 噪声1.27% → 预期总一致率 ≥97%",
            "600519" => "v2 C 级 噪声21.4% → 预期总一致率 ~78%",
            "300308" => "v2 C 级 噪声67.1% → 预期总一致率 ~33%",
            "002475" => "v2 C 级 噪声32.3% → 预期总一致率 ~68%",
            _ => "-",
        };
        println!("    参考: {expect}");
    }
    // stock_dividend 交叉核对（现金分红金额；表滞后属已知，002475 型）。
    let rows = load_stock_dividend(conn, code);
    for f in factors.iter().filter(|f| f.fenhong_per_10 > 0.0) {
        match rows.iter().find(|(d, _, _)| d.starts_with(&f.ex_date)) {
            Some((d, d10, _)) => {
                let m = (*d10 - f.fenhong_per_10 as f64).abs() <= 0.01;
                println!(
                    "    stock_dividend {d}: dividend_per_10={d10} vs tdx fh={} → {}",
                    f.fenhong_per_10,
                    if m { "一致" } else { "❌不一致" }
                );
            }
            None => println!(
                "    stock_dividend {} 缺该事件（表滞后，v2 §2.3 已知型）",
                f.ex_date
            ),
        }
    }
    let my_ex: Vec<&str> = factors.iter().map(|f| f.ex_date.as_str()).collect();
    for (d, d10, prog) in &rows {
        if d.len() >= 10 && !my_ex.contains(&&d[..10]) {
            println!(
                "    stock_dividend {d} fh={d10} ({prog}) 无 tdx 因子事件（金额为 0 的登记事件或 tdx 缺）"
            );
        }
    }
}

fn cmd_qa(args: &[String]) -> Result<()> {
    let db = arg_value(args, "--db");
    let pq_dir = PathBuf::from(arg_value(args, "--parquet-dir"));
    let state_path = PathBuf::from(arg_value(args, "--state"));
    let syms: Vec<String> = csv_arg(args, "--symbols")
        .unwrap_or_else(|| QA_SYMBOLS.iter().map(|s| s.to_string()).collect());
    let conn = open_db_retry(&db)?;
    let state: RunState = if state_path.exists() {
        serde_json::from_reader(File::open(&state_path)?)?
    } else {
        RunState::default()
    };
    println!("=== TDX 回补质检（parquet vs 库内 baostock qfq 基准）== db={db}");
    for code in &syms {
        qa_symbol(&conn, code, &pq_dir, &state);
    }
    println!("=== 质检结束（严格段容差 0.011；复权段 0.012+0.02%·价——v2 口径）===");
    Ok(())
}

// ── 摄取（独立实现，镜像 DuckdbCache::ingest_minute_parquet 的 SQL） ───────

/// (parquet slug, cache key 前缀, frequency 列值)。15m/1h 走 `min<slug>_`
/// 前缀（镜像 liang-data `ingest_minute_parquet`）；**1d 走裸 `<code>` +
/// `daily`**（liang-engine `leigong::data::load_from_duckdb` 的日线读取
/// key 约定；qfq 口径与 liang-api `leigong::backfill::upsert_bars` 一致）。
const INGEST_FREQS: [(&str, &str, &str); 3] = [
    ("15m", "min15m_", "15m"),
    ("1h", "min1h_", "1h"),
    ("1d", "", "daily"),
];

/// 与 liang-data `DuckdbCache::ingest_minute_parquet` **同一 SQL**（逐字
/// 镜像：幂等 INSERT OR REPLACE，datetime 截断 16 字符——日线 10 字符行
/// 短于截断长度天然不动；NULL/零 close 行跳过）。独立实现的原因：回补
/// 全链路（含摄取）不依赖 liang-core 的编译状态；两处 SQL 若一方变更须
/// 同步另一方。
fn ingest_parquet(
    conn: &duckdb::Connection,
    parquet_path: &str,
    cache_key: &str,
    freq_str: &str,
) -> Result<u64> {
    if cache_key.is_empty() || cache_key.contains('\'') {
        return Err(anyhow!("invalid cache key: {cache_key:?}"));
    }
    let escaped_path = parquet_path.replace('\'', "''");
    let sql = format!(
        "INSERT OR REPLACE INTO bars (symbol, frequency, datetime, open, high, low, close, volume) \
         SELECT '{cache_key}', '{freq_str}', \
                left(CAST(datetime AS VARCHAR), 16), \
                CAST(open AS DOUBLE), CAST(high AS DOUBLE), CAST(low AS DOUBLE), \
                CAST(close AS DOUBLE), CAST(volume AS DOUBLE) \
         FROM read_parquet('{escaped_path}') \
         WHERE datetime IS NOT NULL AND close IS NOT NULL AND close <> 0"
    );
    Ok(conn.execute(&sql, [])? as u64)
}

/// 覆盖摄取：`<code>_<15m|1h|1d>.parquet` → 对应 key 空间（15m/1h 覆盖
/// baostock 行成主数据；1d 深窗写裸 code+daily），锁重试打开，逐文件幂等。
/// `--symbols-csv 600519,000001` 只摄取部分标的；`--freq 15m,1d` 只摄取
/// 部分周期（日线补跑用 `--freq 1d`，避免整批重写分钟行）。
fn cmd_ingest(args: &[String]) -> Result<()> {
    let db = arg_value(args, "--db");
    let pq_dir = PathBuf::from(arg_value(args, "--parquet-dir"));
    let symbols = load_symbols(&arg_value(args, "--symbols"))?;
    let only = csv_arg(args, "--symbols-csv");
    let symbols: Vec<String> = match only {
        Some(o) => symbols.into_iter().filter(|s| o.contains(s)).collect(),
        None => symbols,
    };
    let freqs = csv_arg(args, "--freq");
    let conn = open_db_retry(&db)?;
    println!(
        "=== TDX 覆盖摄取 === db={db} dir={} symbols={}{}",
        pq_dir.display(),
        symbols.len(),
        freqs
            .as_ref()
            .map(|f| format!(" freqs={}", f.join(",")))
            .unwrap_or_default()
    );
    for (slug, key_prefix, freq) in INGEST_FREQS
        .iter()
        .filter(|(slug, _, _)| freqs.as_ref().is_none_or(|f| f.iter().any(|x| x == slug)))
    {
        let mut ok = 0usize;
        let mut rows = 0u64;
        for code in &symbols {
            let path = pq_dir.join(format!("{code}_{slug}.parquet"));
            if !path.exists() {
                println!("{code} {slug}: SKIP（无 parquet）");
                continue;
            }
            let key = format!("{key_prefix}{code}");
            match ingest_parquet(&conn, path.to_string_lossy().as_ref(), &key, freq) {
                Ok(n) => {
                    println!("{code} {slug}: {n} rows → {key} ({freq})");
                    ok += 1;
                    rows += n;
                }
                Err(e) => eprintln!("{code} {slug}: FAILED: {e:#}"),
            }
        }
        println!("ingest {slug}: {ok} files, {rows} rows");
    }
    // 摘要（按本次摄取的实际 key 集合；详表可用 minute_ingest report）。
    println!("| freq | rows | keys | first | last |");
    println!("|---|---:|---:|---|---|");
    for (_, key_prefix, freq) in INGEST_FREQS
        .iter()
        .filter(|(slug, _, _)| freqs.as_ref().is_none_or(|f| f.iter().any(|x| x == slug)))
    {
        let keys: Vec<String> = symbols
            .iter()
            .map(|s| format!("'{}{}'", key_prefix, s.replace('\'', "''")))
            .collect();
        let mut stmt = conn.prepare(&format!(
            "SELECT COUNT(*), COUNT(DISTINCT symbol), \
                    COALESCE(MIN(datetime), '-'), COALESCE(MAX(datetime), '-') \
             FROM bars WHERE frequency = '{freq}' AND symbol IN ({})",
            keys.join(",")
        ))?;
        let (n, k, lo, hi): (i64, i64, String, String) =
            stmt.query_row([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        println!("| {freq} | {n} | {k} | {lo} | {hi} |");
    }
    Ok(())
}

// ── 覆盖核查（audit）────────────────────────────────────────────────────────

/// 覆盖核查：`<code>`+daily 行数分布（1d FSM 暖机口径：SMA120 需 ≥120 根，
/// 理想 ≥250）+ 抽样首末日期 + 600519 日线与 15m 末根同日收盘一致性
/// （qfq 同锚定下逐分相等是口径正确性的行为锁）。
///
/// 补齐前后各跑一次，对比分布即回补效果报告（research/daily-backfill-run.md）。
fn cmd_audit(args: &[String]) -> Result<()> {
    let db = arg_value(args, "--db");
    let symbols = load_symbols(&arg_value(args, "--symbols"))?;
    let conn = open_db_retry(&db)?;
    let today = chrono::Local::now().format("%Y-%m-%d").to_string();
    println!(
        "=== daily 覆盖核查 === db={db} symbols={} today={today}",
        symbols.len()
    );

    // 一次批查：每标的 daily 行数 + 首末日期。
    let quoted: Vec<String> = symbols
        .iter()
        .map(|s| format!("'{}'", s.replace('\'', "''")))
        .collect();
    let mut stmt = conn.prepare(&format!(
        "SELECT symbol, COUNT(*), COALESCE(MIN(datetime), '-'), COALESCE(MAX(datetime), '-') \
         FROM bars WHERE frequency = 'daily' AND symbol IN ({}) GROUP BY symbol",
        quoted.join(",")
    ))?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let mut counts: BTreeMap<String, (i64, String, String)> = BTreeMap::new();
    for r in rows {
        let (sym, n, lo, hi) = r?;
        counts.insert(sym, (n, lo, hi));
    }

    // 分布桶（0 = 无日线；<120 = 1d FSM 暖机不足；120-249 = 达标下限；>=250 = 理想）。
    let (mut b0, mut b1, mut b2, mut b3) = (0usize, 0usize, 0usize, 0usize);
    for code in &symbols {
        match counts.get(code).map(|(n, _, _)| *n) {
            None | Some(0) => b0 += 1,
            Some(n) if n < 120 => b1 += 1,
            Some(n) if n < 250 => b2 += 1,
            Some(_) => b3 += 1,
        }
    }
    println!(
        "\n## 日线行数分布（{}/{} 有行）",
        counts.len(),
        symbols.len()
    );
    println!("| 桶 | 只数 | 含义 |");
    println!("|---|---:|---|");
    println!("| 0 根 | {b0} | 无日线缓存 |");
    println!("| 1-119 根 | {b1} | 1d FSM 暖机不足（SMA120 填不满） |");
    println!("| 120-249 根 | {b2} | 达标（SMA120 可算） |");
    println!("| >=250 根 | {b3} | 理想（SMA120+ 暖机富余） |");
    let total: i64 = counts.values().map(|(n, _, _)| n).sum();
    if !counts.is_empty() {
        println!(
            "合计 {} rows，均值 {:.0} 根/只",
            total,
            total as f64 / counts.len() as f64
        );
    }

    // 抽样 3 只首末日期（QA_SYMBOLS 前 3：600519/000001/300308）。
    println!("\n## 抽样（首末日期）");
    println!("| code | rows | first | last |");
    println!("|---|---:|---|---|");
    for code in QA_SYMBOLS.iter().take(3) {
        match counts.get(*code) {
            Some((n, lo, hi)) => println!("| {code} | {n} | {lo} | {hi} |"),
            None => println!("| {code} | 0 | - | - |"),
        }
    }

    // 600519：daily 末根收盘 vs 同日 15m 末根收盘（qfq 同锚定 → 逐分相等）。
    println!("\n## 600519 1d ↔ 15m 末根一致性");
    let (d_last, d_close): (String, f64) = {
        let mut s = conn.prepare(
            "SELECT datetime, close FROM bars WHERE symbol = '600519' AND frequency = 'daily' \
             ORDER BY datetime DESC LIMIT 1",
        )?;
        s.query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?
    };
    let m15: Option<(String, f64)> = {
        let mut s = conn.prepare(
            "SELECT datetime, close FROM bars WHERE symbol = 'min15m_600519' AND frequency = '15m' \
             AND datetime LIKE ? ORDER BY datetime DESC LIMIT 1",
        )?;
        let mut rows = s.query_map([format!("{d_last}%")], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
        })?;
        rows.next().and_then(|r| r.ok())
    };
    let m15_has = m15
        .as_ref()
        .is_some_and(|(m_dt, _)| m_dt.ends_with(" 15:00"));
    match &m15 {
        Some((m_dt, m_close)) if m15_has => {
            let ok = (d_close - m_close).abs() <= 0.005;
            println!(
                "daily {d_last} close={d_close:.2} vs 15m {m_dt} close={m_close:.2} → {}",
                if ok {
                    "✅ 一致（同日收盘逐分相等）"
                } else {
                    "❌ 不一致（口径漂移？）"
                }
            );
        }
        Some((m_dt, m_close)) => println!(
            "daily 末根 {d_last} close={d_close:.2}；同日 15m 末根 {m_dt} close={m_close:.2} \
             非 15:00（当日分钟未刷新完整，不构成一致性证据）— 用上一完整交易日比对："
        ),
        None => println!(
            "daily 末根 {d_last} close={d_close:.2}，同日无 15m 行（当日分钟由 15:35 调度刷新）— 用上一交易日比对："
        ),
    }
    // 上一交易日兜底比对（daily 末根日期在库内无完整 15m 时）。
    if !m15_has {
        let d_prev: String = {
            // 注意字符串序陷阱：`"2026-11-03" < "2026-11-03 00:00"` 为真
            // （前缀更短），排当日必须用裸日期作上界（daily 行本身即 10 字符）。
            let mut s = conn.prepare(
                "SELECT COALESCE(MAX(datetime), '') FROM bars \
                 WHERE symbol = '600519' AND frequency = 'daily' AND datetime < ?",
            )?;
            s.query_row([&d_last], |r| r.get(0))?
        };
        if d_prev.is_empty() {
            println!("（无更早日线，兜底比对跳过）");
            println!("=== 核查结束 ===");
            return Ok(());
        }
        let mut s = conn.prepare(
            "SELECT datetime, close FROM bars \
             WHERE symbol = 'min15m_600519' AND frequency = '15m' AND datetime < ? \
             ORDER BY datetime DESC LIMIT 1",
        )?;
        let mut rows = s.query_map([format!("{d_prev} 24:00")], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
        })?;
        if let Some(Ok((m_dt, m_close))) = rows.next() {
            let mut s2 = conn.prepare(
                "SELECT close FROM bars WHERE symbol = '600519' AND frequency = 'daily' AND datetime = ?",
            )?;
            let d2: f64 = s2.query_row([&m_dt[..10]], |r| r.get(0))?;
            let ok = (d2 - m_close).abs() <= 0.005;
            println!(
                "daily {} close={d2:.2} vs 15m {m_dt} close={m_close:.2} → {}",
                &m_dt[..10],
                if ok { "✅ 一致" } else { "❌ 不一致" }
            );
        }
    }
    println!("=== 核查结束 ===");
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let r = match args.first().map(String::as_str) {
        Some("backfill") => cmd_backfill(&args[1..]),
        Some("qa") => cmd_qa(&args[1..]),
        Some("ingest") => cmd_ingest(&args[1..]),
        Some("audit") => cmd_audit(&args[1..]),
        _ => Err(anyhow!(
            "usage: tdx_backfill backfill --symbols <file> --out <dir> --state <file> [--only csv] [--refresh] [--daily-only]\n\
             \x20      tdx_backfill qa --db <duckdb> --parquet-dir <dir> --state <file> [--symbols csv]\n\
             \x20      tdx_backfill ingest --db <duckdb> --parquet-dir <dir> --symbols <file> [--symbols-csv csv]\n\
             \x20      tdx_backfill audit --db <duckdb> --symbols <file>"
        )),
    };
    if let Err(e) = r {
        eprintln!("FATAL: {e:#}");
        std::process::exit(1);
    }
}
