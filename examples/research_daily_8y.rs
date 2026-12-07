//! research_daily_8y — wf1-honest-baseline R3：800 池 8 年前复权日线研究库
//! （2026-12-02，task `.trellis/tasks/12-02-wf1-honest-baseline/`）。
//!
//! **纯研究工具**：写独立研究库（默认 `/mnt/s790/cache/engine-align/cache-8y.duckdb`），
//! 绝不触碰生产 `data/`。生产 TDX 池避让：**17:30 后再跑 `fetch`**（16:10 管线
//! 与盘后下载器在用 TDX 服务器）；`coverage` / `verify` 只读库，随时可跑。
//!
//! ## 数据口径（与生产同源，spec leigong-system §3.5 同纪律）
//!
//! - 取数核心复用 `liang_tdx::backfill` 公开因子函数（`compute_factors` +
//!   `apply_qfq`，与 `fetch_symbol_bars` / `fetch_symbol_daily` 同一事实源）；
//!   区别仅在窗口深度：日线走 `fetch_bars_date_range` **多页翻页**
//!   （800 根/页，2018-01~今日 ≈ 3 页），而非单页 800 根。
//! - 前复权锚定最新价（qfq）：bar 日期 < ex_date 的价格 × 其后所有事件
//!   r 连乘积；volume 不调整（bars 表量纲 = 股）。与生产 `<code>`+`daily`
//!   key 空间同口径 → 与 `cache.duckdb` 重叠段（2023+）应逐位一致（verify
//!   子命令自动对拍 + 人工抽查分红因子）。
//! - 指数基准走 `fetch_index_bars_date_range`（index 解析通道）：上证指数 /
//!   沪深300 / 中证500 / 中证1000，key = `idx_XXXXXX.SH`（与生产 regime
//!   `idx_000001.SH` 命名一致，与股票 namespace 隔离）。指数无除权事件，
//!   不过 qfq 管线。
//!
//! ## 幸存者偏差（显式上界注记，写进库 meta 与报告）
//!
//! 800 清单是 **2026-11 快照**（生产 config `[leigong] symbols`，Phase A
//! 沪深300+中证500 成分股 + 扩充）：0 只退市股。2018 年以来退市/借壳重组
//! 出池的标的不在库内 → 8 年窗的池收益存在**幸存者上偏**；本库只服务
//! wf1 归因体检与 wf2/3 的相对基准研究，不构成全市场无偏样本。
//!
//! ## 用法（liang-tdx 仓库目录下）
//!
//! ```bash
//! # 拉取（断点续传：fetch_log done 即跳过；--refresh 强制重拉）
//! cargo run -q --release --features duckdb --example research_daily_8y -- fetch \
//!   --db /mnt/s790/cache/engine-align/cache-8y.duckdb \
//!   --symbols <800清单.txt> [--start 2018-01-01] [--end YYYY-MM-DD] \
//!   [--only 600519,000001] [--refresh] [--skip-indices]
//!
//! # 覆盖率矩阵（年×标的 vs 指数交易日历；只读）
//! cargo run -q --release --features duckdb --example research_daily_8y -- coverage \
//!   --db /mnt/s790/cache/engine-align/cache-8y.duckdb --out <coverage.md>
//!
//! # 复权正确性（因子事件 + 除权边界连续性 + 与生产副本重叠段对拍；只读）
//! cargo run -q --release --features duckdb --example research_daily_8y -- verify \
//!   --db /mnt/s790/cache/engine-align/cache-8y.duckdb \
//!   --ref /mnt/s790/cache/engine-align/cache.duckdb \
//!   [--symbols 600519,000001,002475] [--all-overlap]
//! ```
//!
//! ## 研究库 schema
//!
//! - `bars (symbol, frequency, datetime, open, high, low, close, volume)` —
//!   与生产 bars 同列同语义；股票 = 裸 6 位码 + `daily`，指数 = `idx_*.SH`。
//! - `xdxr_factors (symbol, ex_date, r, prev_close, fenhong_per_10, …)` —
//!   本库使用的除权因子审计轨迹（可复算 apply_qfq）。
//! - `fetch_log (symbol, status, n_bars, first, last, n_factors, warnings,
//!   fetched_at)` — 断点续传状态 + 溯源。
//! - `meta (k, v)` — 窗口/清单/幸存者注记等溯源键值。

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context, Result, anyhow};

use liang_tdx::backfill::{QfqBar, TDX_DELAY, apply_qfq, compute_factors, with_retry};
use liang_tdx::client::TdxClient;
use liang_tdx::health::TdxServerHealth;
use liang_tdx::types::{KlineType, Market, detect_market};

/// 研究库默认路径（独立文件，绝不写生产 data/）。
const DEFAULT_DB: &str = "/mnt/s790/cache/engine-align/cache-8y.duckdb";
/// 回补窗口起点（PRD R3：2018-01~2026-11）。
const DEFAULT_START: &str = "2018-01-01";
/// 连续失败熔断阈值（TDX 系统性故障不空烧 800 只）。
const ABORT_AFTER_CONSEC_FAILS: usize = 15;
/// 拉取失败重试轮之间的退避（除 with_retry 内建的 15/30/45s 换服重连外，
/// 整标的失败后按已失败计数线性退避，避免雪崩时连打）。
const FAIL_BACKOFF_SECS: u64 = 20;

/// 指数基准（key，TDX 码）。全 SH 市场——中证系列指数在 TDX 挂 SH 板块，
/// `detect_market("000300")` 会误判 SZ，必须显式 Market::SH。
const INDICES: [(&str, &str); 4] = [
    ("idx_000001.SH", "000001"), // 上证指数（regime 诊断 / 大盘对照）
    ("idx_000300.SH", "000300"), // 沪深300
    ("idx_000905.SH", "000905"), // 中证500
    ("idx_000852.SH", "000852"), // 中证1000
];

/// 日线历（覆盖矩阵的期望分母）。
const CALENDAR_KEY: &str = "idx_000300.SH";

// ── 小工具 ───────────────────────────────────────────────────────────────────

fn arg_value(args: &[String], name: &str) -> String {
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
        .unwrap_or_default()
}

fn csv_arg(args: &[String], name: &str) -> Option<Vec<String>> {
    let v = arg_value(args, name);
    if v.is_empty() {
        None
    } else {
        Some(v.split(',').map(|s| s.trim().to_string()).collect())
    }
}

fn now_str() -> String {
    chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

/// 800 清单文件：每行一个 6 位码（# 注释 / 空行跳过）。
fn load_symbols(path: &str) -> Result<Vec<String>> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("read symbols file {path}"))?;
    let mut out = Vec::new();
    for line in text.lines() {
        let l = line.split('#').next().unwrap_or("").trim();
        if !l.is_empty() {
            out.push(l.to_string());
        }
    }
    out.dedup();
    Ok(out)
}

fn open_db(path: &str) -> Result<duckdb::Connection> {
    let conn =
        duckdb::Connection::open(path).with_context(|| format!("open research db {path}"))?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS bars (\
            symbol VARCHAR NOT NULL, frequency VARCHAR NOT NULL, datetime VARCHAR NOT NULL,\
            open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE,\
            PRIMARY KEY (symbol, frequency, datetime));\
         CREATE TABLE IF NOT EXISTS xdxr_factors (\
            symbol VARCHAR NOT NULL, ex_date VARCHAR NOT NULL,\
            r DOUBLE NOT NULL, prev_close DOUBLE NOT NULL,\
            fenhong_per_10 REAL NOT NULL, songzhuangu_per_10 REAL NOT NULL,\
            peigu_per_10 REAL NOT NULL, peigujia REAL NOT NULL, updated_at VARCHAR NOT NULL,\
            PRIMARY KEY (symbol, ex_date));\
         CREATE TABLE IF NOT EXISTS fetch_log (\
            symbol VARCHAR NOT NULL PRIMARY KEY, status VARCHAR NOT NULL,\
            n_bars INTEGER NOT NULL, first VARCHAR, last VARCHAR,\
            n_factors INTEGER NOT NULL, warnings VARCHAR, fetched_at VARCHAR NOT NULL);\
         CREATE TABLE IF NOT EXISTS meta (k VARCHAR NOT NULL PRIMARY KEY, v VARCHAR NOT NULL);",
    )
    .context("create schema")?;
    Ok(conn)
}

/// 幂等 upsert bars（镜像 liang-api `upsert_bars`：事务 + 预处理语句 +
/// 批内 dt 去重保末次）。
fn upsert_bars(
    conn: &mut duckdb::Connection,
    key: &str,
    freq: &str,
    bars: &[QfqBar],
) -> Result<usize> {
    if bars.is_empty() {
        return Ok(0);
    }
    let mut uniq: BTreeMap<&str, &QfqBar> = BTreeMap::new();
    for b in bars {
        uniq.insert(b.dt.as_str(), b);
    }
    let tx = conn.transaction().context("tx bars upsert")?;
    let mut n = 0usize;
    {
        let mut stmt = tx.prepare(
            "INSERT OR REPLACE INTO bars \
             (symbol, frequency, datetime, open, high, low, close, volume) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )?;
        for b in uniq.values() {
            n += stmt.execute(duckdb::params![
                key, freq, b.dt, b.open, b.high, b.low, b.close, b.volume
            ])?;
        }
    }
    tx.commit().context("commit bars upsert")?;
    Ok(n)
}

// ── fetch 子命令 ─────────────────────────────────────────────────────────────

/// 深窗日线单标的取数（xdxr + 多页日线 → compute_factors → apply_qfq）。
///
/// 与 lib `fetch_symbol_daily` 的差异仅在**翻页深度**（单页 800 根 →
/// `fetch_bars_date_range` 2018 起全窗 ≈3 页）；因子与复权函数逐字同源。
fn fetch_deep_daily(
    health: &liang_tdx::health::SharedHealth,
    client: &mut TdxClient,
    code: &str,
    start: &str,
    end: &str,
) -> Result<(
    Vec<QfqBar>,
    Vec<liang_tdx::backfill::FactorEvent>,
    Vec<String>,
)> {
    let market = detect_market(code);
    let mut warnings: Vec<String> = Vec::new();

    let events = with_retry(health, client, |c| c.fetch_xdxr(market, code))?;
    std::thread::sleep(TDX_DELAY);

    let daily_raw = with_retry(health, client, |c| {
        c.fetch_bars_date_range(market, code, KlineType::Daily, start, end)
    })?;
    std::thread::sleep(TDX_DELAY);

    // 因子底价：页内日线收盘（BTreeMap 升序；compute_factors 用 range 查
    // ex-date 前最后收盘）。注意用**原始价**（复权前）。
    let mut daily_close: BTreeMap<String, f64> = BTreeMap::new();
    for b in &daily_raw {
        if b.close > 0.0 && b.datetime.len() >= 10 {
            daily_close.insert(b.datetime[..10].to_string(), b.close);
        }
    }
    let factors = compute_factors(&events, &daily_close, start, end, &mut warnings);

    // dt 截 10 字符 + 页界去重（保末次），再统一 qfq。
    let mut uniq: BTreeMap<String, QfqBar> = BTreeMap::new();
    for b in daily_raw {
        if b.datetime.len() < 10 || b.close <= 0.0 {
            continue;
        }
        let dt = b.datetime[..10].to_string();
        uniq.insert(
            dt.clone(),
            QfqBar {
                dt,
                open: b.open,
                high: b.high,
                low: b.low,
                close: b.close,
                volume: b.volume.max(0.0),
                amount: b.amount.max(0.0),
            },
        );
    }
    let mut bars: Vec<QfqBar> = uniq.into_values().collect();
    apply_qfq(&mut bars, &factors);
    Ok((bars, factors, warnings))
}

fn upsert_factors(
    conn: &mut duckdb::Connection,
    code: &str,
    factors: &[liang_tdx::backfill::FactorEvent],
) -> Result<()> {
    let tx = conn.transaction().context("tx factors upsert")?;
    tx.execute("DELETE FROM xdxr_factors WHERE symbol = ?1", [code])?;
    {
        let mut stmt = tx.prepare(
            "INSERT INTO xdxr_factors \
             (symbol, ex_date, r, prev_close, fenhong_per_10, songzhuangu_per_10, \
              peigu_per_10, peigujia, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )?;
        for f in factors {
            stmt.execute(duckdb::params![
                code,
                f.ex_date,
                f.r,
                f.prev_close,
                f.fenhong_per_10,
                f.songzhuangu_per_10,
                f.peigu_per_10,
                f.peigujia,
                now_str()
            ])?;
        }
    }
    tx.commit().context("commit factors upsert")?;
    Ok(())
}

fn upsert_fetch_log(
    conn: &duckdb::Connection,
    symbol: &str,
    status: &str,
    n_bars: usize,
    first: Option<&str>,
    last: Option<&str>,
    n_factors: usize,
    warnings: &[String],
) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO fetch_log \
         (symbol, status, n_bars, first, last, n_factors, warnings, fetched_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        duckdb::params![
            symbol,
            status,
            n_bars as i64,
            first,
            last,
            n_factors as i64,
            if warnings.is_empty() {
                None
            } else {
                Some(warnings.join("; "))
            },
            now_str()
        ],
    )
    .context("upsert fetch_log")?;
    Ok(())
}

fn cmd_fetch(args: &[String]) -> Result<()> {
    let db = {
        let v = arg_value(args, "--db");
        if v.is_empty() {
            DEFAULT_DB.to_string()
        } else {
            v
        }
    };
    let symbols_path = arg_value(args, "--symbols");
    if symbols_path.is_empty() {
        return Err(anyhow!("--symbols <清单文件> 必填（800 池，每行一码）"));
    }
    let start = {
        let v = arg_value(args, "--start");
        if v.is_empty() {
            DEFAULT_START.to_string()
        } else {
            v
        }
    };
    let end = {
        let v = arg_value(args, "--end");
        if v.is_empty() {
            chrono::Local::now().format("%Y-%m-%d").to_string()
        } else {
            v
        }
    };
    let only = csv_arg(args, "--only");
    let refresh = args.iter().any(|a| a == "--refresh");
    let skip_indices = args.iter().any(|a| a == "--skip-indices");

    let mut symbols = load_symbols(&symbols_path)?;
    if let Some(o) = &only {
        symbols.retain(|s| o.contains(s));
    }

    // 17:30 纪律自检：拉取窗口避让生产 TDX 池（16:10 管线 + 盘后下载器）。
    // 仅指数（--only 传指数码）或 --skip-indices 时无此约束；周末豁免。
    let now = chrono::Local::now();
    let weekday = now.format("%u").to_string();
    let hm = now.format("%H%M").to_string();
    let after_1730 = hm.as_str() >= "1730";
    let is_stock_fetch = symbols.iter().any(|s| !s.starts_with("idx_"));
    if is_stock_fetch && weekday != "6" && weekday != "7" && !after_1730 {
        return Err(anyhow!(
            "纪律拦截：当前 {} 未到 17:30（工作日生产 TDX 池避让——16:10 管线\
             与盘后下载器在用）。探查/建库可跑，任何 TDX 拉取（含指数）\
             请 17:30 后执行。",
            now.format("%Y-%m-%d %H:%M")
        ));
    }

    let mut conn = open_db(&db)?;
    // meta 溯源（幂等覆盖）。
    conn.execute(
        "INSERT OR REPLACE INTO meta VALUES ('window_start', ?1), \
         ('window_end', ?2), ('universe_file', ?3), \
         ('source', 'liang-tdx fetch_bars_date_range(Daily) + compute_factors/apply_qfq (qfq anchored to latest)'), \
         ('survivorship_note', '静态 800 成分 = 2026-11 快照（生产 config [leigong] symbols），0 退市股：8 年窗池收益存在幸存者上偏，仅作 wf1 归因/wf2-3 研究地基'), \
         ('created_task', '.trellis/tasks/12-02-wf1-honest-baseline')",
        duckdb::params![start, end, symbols_path],
    )?;

    // 断点续传：done 且未 --refresh 的标的跳过。
    let done: std::collections::HashSet<String> = {
        let mut stmt = conn.prepare("SELECT symbol FROM fetch_log WHERE status = 'done'")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        rows.filter_map(|r| r.ok()).collect()
    };

    println!(
        "=== 8y 日线研究库拉取 === db={db} symbols={} window=[{start}..{end}] refresh={refresh} skip_indices={skip_indices} ===",
        symbols.len()
    );

    // 健康排序连接（tdx_backfill 同款）。
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health.clone());
    client.connect()?;

    let t0 = Instant::now();
    let (mut done_n, mut failed, mut skipped) = (0usize, 0usize, 0usize);
    let mut total_bars = 0usize;
    let mut consec = 0usize;

    for code in &symbols {
        if !refresh && done.contains(code) {
            skipped += 1;
            continue;
        }
        match fetch_deep_daily(&health, &mut client, code, &start, &end) {
            Ok((bars, factors, warnings)) => {
                done_n += 1;
                consec = 0;
                let (first, last) = (
                    bars.first().map(|b| b.dt.clone()),
                    bars.last().map(|b| b.dt.clone()),
                );
                let n = upsert_bars(&mut conn, code, "daily", &bars)?;
                upsert_factors(&mut conn, code, &factors)?;
                upsert_fetch_log(
                    &conn,
                    code,
                    "done",
                    bars.len(),
                    first.as_deref(),
                    last.as_deref(),
                    factors.len(),
                    &warnings,
                )?;
                total_bars += n;
                println!(
                    "{code}: {} bars [{}, {}] factors={} warnings={}",
                    bars.len(),
                    first.as_deref().unwrap_or("-"),
                    last.as_deref().unwrap_or("-"),
                    factors.len(),
                    warnings.len(),
                );
                if !warnings.is_empty() {
                    for w in warnings.iter().take(5) {
                        println!("{code}: WARN {w}");
                    }
                }
            }
            Err(e) => {
                failed += 1;
                consec += 1;
                eprintln!("{code}: FAILED ({e:#}) — 标记 failed，重跑本命令可断点重试");
                let _ =
                    upsert_fetch_log(&conn, code, "failed", 0, None, None, 0, &[format!("{e:#}")]);
                if consec >= ABORT_AFTER_CONSEC_FAILS {
                    return Err(anyhow!(
                        "连续 {consec} 只失败 — TDX 系统性故障，熔断退出（已拉数据保留）"
                    ));
                }
                // 线性退避：连败越多歇越久（20s × 连败数，封顶 3 分钟）。
                std::thread::sleep(std::time::Duration::from_secs(
                    FAIL_BACKOFF_SECS * consec.min(9) as u64,
                ));
            }
        }
    }

    // 指数基准（幂等；指数无除权不过 qfq）。
    if !skip_indices {
        for (key, code) in INDICES {
            println!("{key}: 拉取指数日线 …");
            let raw = match with_retry(&health, &mut client, |c| {
                c.fetch_index_bars_date_range(Market::SH, code, KlineType::Daily, &start, &end)
            }) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("{key}: FAILED ({e:#})");
                    let _ = upsert_fetch_log(
                        &conn,
                        key,
                        "failed",
                        0,
                        None,
                        None,
                        0,
                        &[format!("{e:#}")],
                    );
                    continue;
                }
            };
            let mut bars: Vec<QfqBar> = raw
                .into_iter()
                .filter(|b| b.datetime.len() >= 10 && b.close > 0.0)
                .map(|b| QfqBar {
                    dt: b.datetime[..10].to_string(),
                    open: b.open,
                    high: b.high,
                    low: b.low,
                    close: b.close,
                    volume: b.volume.max(0.0),
                    amount: b.amount.max(0.0),
                })
                .collect();
            bars.sort_by(|a, b| a.dt.cmp(&b.dt));
            let n = upsert_bars(&mut conn, key, "daily", &bars)?;
            let (first, last) = (
                bars.first().map(|b| b.dt.clone()),
                bars.last().map(|b| b.dt.clone()),
            );
            upsert_fetch_log(
                &conn,
                key,
                "done",
                bars.len(),
                first.as_deref(),
                last.as_deref(),
                0,
                &[],
            )?;
            println!(
                "{key}: {} bars [{}, {}]（写入 {n}）",
                bars.len(),
                first.as_deref().unwrap_or("-"),
                last.as_deref().unwrap_or("-")
            );
        }
    }

    println!(
        "=== 拉取结束 done={done_n} failed={failed} skipped(done)={skipped} bars={total_bars} elapsed={}s ===",
        t0.elapsed().as_secs()
    );
    if failed > 0 {
        eprintln!("提示：重跑同一命令可断点重试 failed 标的。");
    }
    Ok(())
}

// ── coverage 子命令 ──────────────────────────────────────────────────────────

/// 年×标的覆盖矩阵：期望分母 = 指数日历在 [标的全窗首 bar, 全窗末 bar] ∩ 年内的
/// 交易日数；实际 = 该标的该年 bar 数。停牌日无 bar 计为缺口（诚实口径）。
fn cmd_coverage(args: &[String]) -> Result<()> {
    let db = {
        let v = arg_value(args, "--db");
        if v.is_empty() {
            DEFAULT_DB.to_string()
        } else {
            v
        }
    };
    let out_path = arg_value(args, "--out");
    let conn = duckdb::Connection::open(&db).with_context(|| format!("open {db}"))?;

    // 日历（000300 全窗交易日）。
    let cal: Vec<String> = {
        let mut stmt = conn.prepare(
            "SELECT datetime FROM bars WHERE symbol = ?1 AND frequency = 'daily' ORDER BY datetime",
        )?;
        let rows = stmt.query_map([CALENDAR_KEY], |r| r.get::<_, String>(0))?;
        rows.filter_map(|r| r.ok()).collect()
    };
    if cal.len() < 10 {
        return Err(anyhow!(
            "日历 {CALENDAR_KEY} 仅 {} 根 — 先跑 fetch 拉取（含指数）",
            cal.len()
        ));
    }
    if cal.len() < 100 {
        eprintln!(
            "WARN: 日历 {CALENDAR_KEY} 仅 {} 根（正常应 ~2200）— 覆盖矩阵仅在窗内有效",
            cal.len()
        );
    }
    let cal_years: BTreeMap<String, Vec<&str>> = {
        let mut m: BTreeMap<String, Vec<&str>> = BTreeMap::new();
        for d in &cal {
            m.entry(d[..4].to_string()).or_default().push(d.as_str());
        }
        m
    };

    // 逐标的 (year → n_bars, first, last)。
    struct Row {
        year: String,
        n: i64,
        first: String,
        last: String,
    }
    let mut per_symbol: BTreeMap<String, Vec<Row>> = BTreeMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT symbol, substr(datetime,1,4) AS y, COUNT(*), MIN(datetime), MAX(datetime) \
             FROM bars WHERE frequency = 'daily' AND symbol GLOB '[0-9][0-9][0-9][0-9][0-9][0-9]' \
             GROUP BY symbol, y ORDER BY symbol, y",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                Row {
                    year: r.get(1)?,
                    n: r.get(2)?,
                    first: r.get(3)?,
                    last: r.get(4)?,
                },
            ))
        })?;
        for (sym, row) in rows.filter_map(|r| r.ok()) {
            per_symbol.entry(sym).or_default().push(row);
        }
    }
    let n_symbols = per_symbol.len();

    // 期望与实际：标的年内首 bar 之后的日历日才算期望（上市年中段上市
    // 不算缺口；年末后无数据算数据末端而非缺口——用 last 截断期望窗）。
    let mut year_actual: BTreeMap<String, i64> = BTreeMap::new();
    let mut year_expected: BTreeMap<String, i64> = BTreeMap::new();
    let mut worst: Vec<(String, String, f64, i64, i64)> = Vec::new(); // (symbol, year, cov, act, exp)
    let mut sy_count = 0usize;
    let mut sy_full = 0usize; // 完整在场年（first ≤ 年首 && last ≥ 年末）
    let mut sy_below95 = 0usize;

    for (sym, rows) in &per_symbol {
        // 整年停牌补记：首末数据年之间无行的年份（该年 0 bar，GROUP BY
        // 无行）按整年日历计期望、实际 0——否则长停牌会被静默跳过、
        // 覆盖率虚高。
        let year_set: std::collections::BTreeSet<&str> =
            rows.iter().map(|r| r.year.as_str()).collect();
        let first_year = rows.first().map(|r| r.year.as_str());
        let last_year = rows.last().map(|r| r.year.as_str());
        if let (Some(fy), Some(ly)) = (first_year, last_year) {
            for (y, days) in &cal_years {
                if y.as_str() >= fy && y.as_str() <= ly && !year_set.contains(y.as_str()) {
                    sy_count += 1;
                    sy_full += 1;
                    sy_below95 += 1;
                    let exp = days.len() as i64;
                    *year_actual.entry(y.clone()).or_insert(0) += 0;
                    *year_expected.entry(y.clone()).or_insert(0) += exp;
                    worst.push((sym.clone(), y.clone(), 0.0, 0, exp));
                }
            }
        }
        // 期望窗按标的全窗 [首 bar, 末 bar] 截断（而非逐年首末 bar）：跨年
        // 停牌（如 10 月停到次年 3 月）两端都是缺口，逐年截断会把它们静默
        // 剔出期望窗，覆盖率虚高。
        let sym_first = rows.first().map(|r| r.first.as_str()).unwrap_or("");
        let sym_last = rows.last().map(|r| r.last.as_str()).unwrap_or("");
        for r in rows {
            let Some(days) = cal_years.get(&r.year) else {
                continue;
            };
            let exp = days
                .iter()
                .filter(|&&d| d >= sym_first && d <= sym_last)
                .count() as i64;
            if exp == 0 {
                continue;
            }
            sy_count += 1;
            let cov = r.n as f64 / exp as f64;
            let full_year = sym_first <= days[0] && sym_last >= *days.last().unwrap();
            if full_year {
                sy_full += 1;
                if cov < 0.95 {
                    sy_below95 += 1;
                }
            }
            *year_actual.entry(r.year.clone()).or_insert(0) += r.n;
            *year_expected.entry(r.year.clone()).or_insert(0) += exp;
            if full_year && cov < 0.95 {
                worst.push((sym.clone(), r.year.clone(), cov, r.n, exp));
            }
        }
    }
    worst.sort_by(|a, b| a.2.partial_cmp(&b.2).unwrap());

    let tot_act: i64 = year_actual.values().sum();
    let tot_exp: i64 = year_expected.values().sum();
    let overall = if tot_exp == 0 {
        0.0
    } else {
        tot_act as f64 / tot_exp as f64
    };

    let overall_pct = 100.0 * overall;
    let mut md = String::new();
    md.push_str("# cache-8y 覆盖矩阵（年×标的 vs idx_000300.SH 日历）\n\n");
    md.push_str(&format!(
        "- 总体：{tot_act}/{tot_exp} = **{overall_pct:.2}%**（交付线 ≥95%）\n\
         - 标的数：{n_symbols}；symbol-year（有期望窗）：{sy_count}，其中完整在场 {sy_full}，覆盖 <95% 的完整在场 {sy_below95}\n\
         - 口径：期望窗 = [标的全窗首 bar, 末 bar] ∩ 日历（上市年/末端年按实际在场截断）；停牌日（含跨年停牌）无 bar 计缺口（诚实口径）\n\n\
         | 年 | 实际 bars | 期望 bars | 覆盖率 |\n|---|---:|---:|---:|\n"
    ));
    for (y, act) in &year_actual {
        let exp = year_expected.get(y).copied().unwrap_or(0);
        md.push_str(&format!(
            "| {y} | {act} | {exp} | {:.2}% |\n",
            100.0 * *act as f64 / exp.max(1) as f64
        ));
    }
    md.push_str(&format!(
        "\n## 覆盖 <95% 的完整在场 symbol-year（前 50，升序）\n\n\
         | symbol | 年 | 覆盖 | 实际 | 期望 |\n|---|---|---:|---:|---:|\n"
    ));
    for (sym, y, cov, act, exp) in worst.iter().take(50) {
        md.push_str(&format!(
            "| {sym} | {y} | {:.2}% | {act} | {exp} |\n",
            100.0 * cov
        ));
    }
    if worst.len() > 50 {
        md.push_str(&format!(
            "\n（共 {} 条，仅列前 50；全量见库内查询）\n",
            worst.len()
        ));
    }

    if out_path.is_empty() {
        println!("{md}");
    } else {
        std::fs::write(&out_path, &md).with_context(|| format!("write {out_path}"))?;
        println!("覆盖矩阵已写 {out_path}");
    }
    println!(
        "总体覆盖 {tot_act}/{tot_exp} = {overall_pct:.2}%；完整在场年 <95%：{sy_below95}/{sy_full}",
    );
    Ok(())
}

// ── verify 子命令 ────────────────────────────────────────────────────────────

/// 复权正确性三连：① 因子事件全打印（人工对照分红公告）；② 除权边界连续性
/// （prev_close×r vs ex-date open，容差仅作信号不作判决——隔夜真实跳空）；
/// ③ 与生产副本 cache.duckdb 重叠段逐日对拍（同管线应逐位一致）。
fn cmd_verify(args: &[String]) -> Result<()> {
    let db = {
        let v = arg_value(args, "--db");
        if v.is_empty() {
            DEFAULT_DB.to_string()
        } else {
            v
        }
    };
    let ref_path = arg_value(args, "--ref");
    if ref_path.is_empty() {
        return Err(anyhow!(
            "--ref <生产副本 cache.duckdb> 必填（只读对拍基准）"
        ));
    }
    let default_syms = [
        "600519".to_string(),
        "000001".to_string(),
        "002475".to_string(),
    ];
    let symbols = csv_arg(args, "--symbols").unwrap_or_else(|| default_syms.to_vec());
    let all_overlap = args.iter().any(|a| a == "--all-overlap");

    let conn = duckdb::Connection::open(&db).with_context(|| format!("open {db}"))?;
    // 只读打开对拍基准（backup.rs open_readonly 同款）——--ref 可能被指向
    // 任何库路径，AccessMode::ReadOnly 从打开层面锁死"只读对拍"契约，
    // 杜绝 WAL 回放/checkpoint 意外写基准库。
    let rconn = {
        let cfg = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .context("duckdb read-only config")?;
        duckdb::Connection::open_with_flags(&ref_path, cfg)
            .with_context(|| format!("open ref {ref_path}（只读对拍基准）"))?
    };

    let mut overall_bad = 0usize;

    for code in &symbols {
        println!("\n===== {code} =====");
        // ① 因子事件。
        let factors: Vec<(String, f64, f64, f32, f32, f32, f32)> = {
            let mut stmt = conn.prepare(
                "SELECT ex_date, r, prev_close, fenhong_per_10, songzhuangu_per_10, peigu_per_10, peigujia \
                 FROM xdxr_factors WHERE symbol = ?1 ORDER BY ex_date",
            )?;
            let rows = stmt.query_map([code], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })?;
            rows.filter_map(|x| x.ok()).collect()
        };
        println!("因子事件 {} 条：", factors.len());
        for (ex, r, pc, fh, sz, pg, pj) in &factors {
            println!("  {ex}: r={r:.6} prev_close={pc:.2} | 10派{fh} 送转{sz} 配{pg}@{pj}");
        }

        // ② 除权边界连续性（**qfq 同基**）：qfq 序列中 ex-date 前一交易日
        // close 与 ex-date open 天然同基（apply_qfq 已把 r_i 计入前段
        // suffix）——直接比较即真实隔夜跳空；**不可再乘 r**（raw/qfq 混基
        // 或 r 平方都会造假偏离，送转事件虚增 ~30%）。
        let bars: Vec<(String, f64, f64)> = {
            let mut stmt = conn.prepare(
                "SELECT datetime, close, open FROM bars \
                 WHERE symbol = ?1 AND frequency = 'daily' ORDER BY datetime",
            )?;
            let rows = stmt.query_map([code], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.filter_map(|x| x.ok()).collect()
        };
        let bar_map: BTreeMap<&str, (f64, f64)> = bars
            .iter()
            .map(|(d, c, o)| (d.as_str(), (*c, *o)))
            .collect();
        let mut bad_bounds = 0usize;
        let mut prev_close_of: BTreeMap<&str, f64> = BTreeMap::new();
        {
            let mut last: Option<(&str, f64)> = None;
            for (d, c, _) in &bars {
                if let Some((_, pc)) = last {
                    prev_close_of.insert(d.as_str(), pc);
                }
                last = Some((d.as_str(), *c));
            }
        }
        for (ex, _r, ..) in &factors {
            let Some(&prev_c) = prev_close_of.get(ex.as_str()) else {
                println!("  边界 {ex}: ex-date 前一日无 bar（停牌跨界？）— 无法核对");
                continue;
            };
            let Some(&(_, open_ex)) = bar_map.get(ex.as_str()) else {
                println!("  边界 {ex}: ex-date 无 bar（停牌？）— 无法核对");
                continue;
            };
            let dev = (open_ex - prev_c).abs() / prev_c;
            let flag = if dev > 0.05 {
                " <-- 偏离>5%（人工复核）"
            } else {
                ""
            };
            if dev > 0.05 {
                bad_bounds += 1;
            }
            println!(
                "  边界 {ex}: qfq_prev_close={prev_c:.2} vs ex-open={open_ex:.2} 隔夜跳空 {:.2}%{flag}",
                dev * 100.0
            );
        }

        // ③ 生产副本重叠段对拍（bare code + daily，同管线 → 应逐位一致）。
        let ref_bars: BTreeMap<String, f64> = {
            let mut stmt = rconn.prepare(
                "SELECT datetime, close FROM bars \
                 WHERE symbol = ?1 AND frequency = 'daily' AND datetime IS NOT NULL",
            )?;
            let rows = stmt.query_map([code], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
            })?;
            rows.filter_map(|x| x.ok()).collect()
        };
        let (mut cmp, mut diff_pos, mut max_diff) = (0usize, 0usize, 0.0f64);
        let (mut cmp_h1, mut diff_h1) = (0usize, 0usize);
        for (d, (c, _)) in &bar_map {
            let Some(rc) = ref_bars.get(*d) else { continue };
            if *rc <= 0.0 {
                continue;
            }
            cmp += 1;
            let d_abs = (c - rc).abs();
            if d_abs > max_diff {
                max_diff = d_abs;
            }
            if d_abs > 0.02 {
                diff_pos += 1;
                if diff_pos <= 5 {
                    println!("  对拍差异 {d}: research={c:.2} vs ref={rc:.2} (Δ{d_abs:.2})");
                }
            }
            if *d < "2023-07-01" {
                cmp_h1 += 1;
                if d_abs > 0.02 {
                    diff_h1 += 1;
                }
            }
        }
        println!(
            "  重叠对拍：{cmp} 日比较，|Δclose|>0.02 的 {diff_pos} 日（max Δ={max_diff:.2}）；\
             其中 2023H1 段 {cmp_h1} 日比较、差异 {diff_h1} 日（早段或来自异源回补，2023-07+ 应为 0）"
        );
        let bad = bad_bounds + if diff_pos > 0 && cmp > 200 { 1 } else { 0 };
        if bad > 0 {
            overall_bad += 1;
        }
    }

    if all_overlap {
        // 全池重叠差异概览（ATTACH 只读基准库后 SQL join，2023-07+ 同管线
        // 锚定期应零差异；逐标的差异计数降序前 20）。
        let escaped = ref_path.replace('\'', "''");
        conn.execute_batch(&format!("ATTACH '{escaped}' AS refdb (READ_ONLY)"))
            .context("attach ref db")?;
        let mut stmt = conn.prepare(
            "WITH joined AS (\
                SELECT r.symbol, r.datetime, r.close AS rc, p.close AS pc \
                FROM bars r JOIN refdb.bars p \
                  ON p.symbol = r.symbol AND p.frequency = 'daily' AND p.datetime = r.datetime \
                WHERE r.frequency = 'daily' AND r.datetime >= '2023-07-01' \
                  AND r.symbol GLOB '[0-9][0-9][0-9][0-9][0-9][0-9]') \
             SELECT symbol, COUNT(*) n, \
                    COUNT(CASE WHEN rc - pc > 0.02 OR pc - rc > 0.02 THEN 1 END) d \
             FROM joined GROUP BY symbol ORDER BY d DESC, symbol",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
        let mut n_syms = 0usize;
        let mut n_bad = 0usize;
        let mut tot = 0i64;
        let mut tot_bad = 0i64;
        let mut lines = Vec::new();
        for (sym, n, d) in rows.filter_map(|x| x.ok()) {
            n_syms += 1;
            tot += n;
            tot_bad += d;
            if d > 0 {
                n_bad += 1;
                if lines.len() < 20 {
                    lines.push(format!("  {sym}: {d}/{n} 日 |Δclose|>0.02"));
                }
            }
        }
        println!(
            "\n--all-overlap（2023-07+ 全池对拍）：{n_syms} 标的 {tot} 日，差异日 {tot_bad}，有差异标的 {n_bad}"
        );
        for l in lines {
            println!("{l}");
        }
        let _ = conn.execute_batch("DETACH refdb");
    }

    println!(
        "\n=== verify 结束：{} 只抽查，{} 只存在待人工复核项（边界偏离>5% 或重叠段差异）===",
        symbols.len(),
        overall_bad
    );
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let usage = "用法：research_daily_8y <fetch|coverage|verify> [选项]（见文件头注释）";
    let Some(cmd) = args.first().cloned() else {
        eprintln!("{usage}");
        std::process::exit(2);
    };
    let rest: Vec<String> = args.iter().skip(1).cloned().collect();
    let r = match cmd.as_str() {
        "fetch" => cmd_fetch(&rest),
        "coverage" => cmd_coverage(&rest),
        "verify" => cmd_verify(&rest),
        _ => {
            eprintln!("{usage}");
            std::process::exit(2);
        }
    };
    if let Err(e) = r {
        eprintln!("ERROR: {e:#}");
        std::process::exit(1);
    }
}
