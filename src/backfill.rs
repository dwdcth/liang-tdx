//! Full-window single-symbol fetch core with qfq (前复权) adjustment
//! (extracted from `examples/tdx_backfill.rs`, 2026-11 on-demand download).
//!
//! Scope: **fetch + forward-adjust only — no persistence** (duckdb/parquet
//! is the caller's job: the example writes parquet, liang-api's on-demand
//! download writes the bars table). The `tdx_backfill` example and
//! `liang-api/src/leigong/backfill.rs` share this module as the single
//! source of truth for protocol/factor details.
//!
//! qfq convention (anchored to the latest price, matching baostock
//! adjustflag=2):
//! - TDX serves UNADJUSTED prices. Factors derive from TDX xdxr events
//!   (category=1 除权除息; fenhong/songzhuangu/peigu all per-10-shares)
//!   plus the TDX daily prev-close:
//!   `r = (prev_close - fh/10 + pg/10*pgj) / (prev_close * (1 + sz/10 + pg/10))`
//!   Prices on bar dates < ex_date are multiplied by the product of all
//!   later events' `r`; from the ex-date on the new price is used (no
//!   scaling). Output rounds to 0.01 元. Volume is NOT adjusted (bars-table
//!   unit = shares).

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Result;

use crate::client::TdxClient;
use crate::health::SharedHealth;
use crate::types::{KlineBar, KlineType, XdxrEvent, detect_market};

/// 每次请求后的礼貌停顿（~10 req/s 自限速）。
pub const TDX_DELAY: Duration = Duration::from_millis(60);
/// 回补窗口起点：TDX 15m/60m 保留窗 ≈500 交易日（2024-10 起）。
pub const WINDOW_START: &str = "2024-10-01";
/// 单次取数的重试次数（失败强制重连换服务器，退避 15/30/45s）。
pub const MAX_ATTEMPTS: usize = 3;
/// 日线单页拉取量（协议上限 800 根 ≈ 3.3 年，覆盖两年窗口富余）。
const DAILY_COUNT: u16 = 800;

/// 单根（前复权后）bar。dt：分钟线 = `YYYY-MM-DD HH:MM`（16 字符，结束
/// 时刻标记），日线 = `YYYY-MM-DD`。
#[derive(Clone, Debug)]
pub struct QfqBar {
    /// Bar timestamp: minute bars = `YYYY-MM-DD HH:MM` (16 chars, end-of-
    /// interval label); daily bars = `YYYY-MM-DD`.
    pub dt: String,
    /// Adjusted open (元).
    pub open: f64,
    /// Adjusted high (元).
    pub high: f64,
    /// Adjusted low (元).
    pub low: f64,
    /// Adjusted close (元).
    pub close: f64,
    /// Raw volume (股; never adjusted).
    pub volume: f64,
    /// Raw turnover amount (元).
    pub amount: f64,
}

/// 一次除权除息事件的本地因子记录（审计与复算）。
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct FactorEvent {
    /// Ex-date (`YYYY-MM-DD`); prices before it get scaled by `r`.
    pub ex_date: String,
    /// 单事件因子：bar 日期 < ex_date 的价格 × r。
    pub r: f64,
    /// ex-date 前一交易日收盘（TDX 日线 raw）。
    pub prev_close: f64,
    /// 每 10 股现金红利（税前）。
    pub fenhong_per_10: f32,
    /// 每 10 股送转股。
    pub songzhuangu_per_10: f32,
    /// 每 10 股配股。
    pub peigu_per_10: f32,
    /// 配股价。
    pub peigujia: f32,
}

/// 单标的全窗口取数产出（全部已前复权、已去重、按 dt 升序）。
#[derive(Clone, Debug, Default)]
pub struct SymbolBars {
    /// 6-digit stock code.
    pub code: String,
    /// 15-minute bars, dt ascending.
    pub bars_15m: Vec<QfqBar>,
    /// 60-minute bars, dt ascending.
    pub bars_1h: Vec<QfqBar>,
    /// 日线（窗口过滤 + 同因子前复权；供 `<code>` + `daily` key 落库）。
    pub bars_1d: Vec<QfqBar>,
    /// XDXR factor events used for the adjustment (audit trail).
    pub factors: Vec<FactorEvent>,
    /// Non-fatal anomalies (missing prev-close, implausible factor, …).
    pub warnings: Vec<String>,
    /// 翻页页界重叠去重掉的 bar 数（审计）。
    pub dup_15m: usize,
    /// 翻页页界重叠去重掉的 bar 数（审计, 60m leg）。
    pub dup_1h: usize,
}

/// 从 TDX xdxr 事件 + 日线收盘价计算窗口内除权因子。
///
/// 只取 category=1（除权除息）且分红/送转/配股 > 0、ex_date 落在
/// (window_start, today] 的事件；prev_close 取 ex_date 前最后一个日线
/// 收盘（BTreeMap range 查找）。找不到 prev_close 或因子超出合理区间
/// (0.01, 2.0] 的事件记 warning 跳过（宁缺毋错：跳过 = 该段不缩放）。
pub fn compute_factors(
    events: &[XdxrEvent],
    daily_close: &BTreeMap<String, f64>,
    window_start: &str,
    today: &str,
    warnings: &mut Vec<String>,
) -> Vec<FactorEvent> {
    let mut out: Vec<FactorEvent> = Vec::new();
    for ev in events {
        if ev.category != 1 {
            continue;
        }
        let ex_date = format!("{:04}-{:02}-{:02}", ev.year, ev.month, ev.day);
        if ex_date.as_str() <= window_start || ex_date.as_str() > today {
            continue;
        }
        let fh = ev.fenhong.unwrap_or(0.0);
        let sz = ev.songzhuangu.unwrap_or(0.0);
        let pg = ev.peigu.unwrap_or(0.0);
        let pj = ev.peigujia.unwrap_or(0.0);
        if fh <= 0.0 && sz <= 0.0 && pg <= 0.0 {
            continue; // 0 金额事件（纯登记）
        }
        let Some((_day, &prev_close)) = daily_close.range(..ex_date.clone()).next_back() else {
            warnings.push(format!(
                "{ex_date}: no daily close before ex-date — factor skipped"
            ));
            continue;
        };
        let div = fh as f64 / 10.0;
        let bonus = sz as f64 / 10.0;
        let rights = pg as f64 / 10.0;
        let r = (prev_close - div + rights * pj as f64) / (prev_close * (1.0 + bonus + rights));
        if !(0.01..=2.0).contains(&r) {
            warnings.push(format!("{ex_date}: implausible factor r={r:.6} — skipped"));
            continue;
        }
        out.push(FactorEvent {
            ex_date,
            r,
            prev_close,
            fenhong_per_10: fh,
            songzhuangu_per_10: sz,
            peigu_per_10: pg,
            peigujia: pj,
        });
    }
    out.sort_by(|a, b| a.ex_date.cmp(&b.ex_date));
    out
}

/// 就地前复权：factors 按 ex_date 升序；bar 日期落在 [ex_i, ex_{i+1}) 段
/// 的乘 suffix = r_i × r_{i+1} × …（其后所有事件连乘），最后一段（>= 最后
/// 一个 ex_date）不乘 = 锚定最新价。bars 必须按 dt 升序（BTreeMap 去重后
/// 天然满足）。仅缩放价格（四舍五入到分），volume/amount 不动。
pub fn apply_qfq(bars: &mut [QfqBar], factors: &[FactorEvent]) {
    let n = factors.len();
    let mut suffix = vec![1.0f64; n + 1];
    for i in (0..n).rev() {
        suffix[i] = factors[i].r * suffix[i + 1];
    }
    let round2 = |v: f64| (v * 100.0).round() / 100.0;
    let mut fi = 0usize;
    for bar in bars.iter_mut() {
        let day = &bar.dt[..10];
        while fi < n && factors[fi].ex_date.as_str() <= day {
            fi += 1;
        }
        let f = suffix[fi];
        if (f - 1.0).abs() > 1e-9 {
            bar.open = round2(bar.open * f);
            bar.high = round2(bar.high * f);
            bar.low = round2(bar.low * f);
            bar.close = round2(bar.close * f);
        }
    }
}

/// 时间戳去重（页界重叠）+ dt 截断 + 量额钳正，BTreeMap 天然升序。
fn dedupe_bars(raw: Vec<KlineBar>, dt_len: usize) -> (Vec<QfqBar>, usize) {
    let mut dup = 0usize;
    let mut uniq: BTreeMap<String, QfqBar> = BTreeMap::new();
    for b in raw {
        if b.datetime.len() < dt_len {
            continue;
        }
        let dt = b.datetime[..dt_len].to_string();
        let bar = QfqBar {
            dt: dt.clone(),
            open: b.open,
            high: b.high,
            low: b.low,
            close: b.close,
            volume: b.volume.max(0.0),
            amount: b.amount.max(0.0),
        };
        if uniq.insert(dt, bar).is_some() {
            dup += 1;
        }
    }
    (uniq.into_values().collect(), dup)
}

/// 单次取数带重试：失败即换**全新客户端**（黑名单清零 + 健康排序重连），
/// 退避 15/30/45s。理由：TDX 网络抖动会让客户端在数秒内把全部服务器拉黑
/// （BLACKLIST_TTL=5min），复用旧客户端只会在满员黑名单上空转。
pub fn with_retry<T>(
    health: &SharedHealth,
    client: &mut TdxClient,
    mut op: impl FnMut(&mut TdxClient) -> Result<T>,
) -> Result<T> {
    let mut last = anyhow::anyhow!("no attempt made");
    for attempt in 0..MAX_ATTEMPTS {
        match op(client) {
            Ok(v) => return Ok(v),
            Err(e) => {
                tracing::warn!("attempt {}/{} failed: {e:#}", attempt + 1, MAX_ATTEMPTS);
                last = e;
                *client = TdxClient::new().with_health(health.clone());
                if let Err(ce) = client.connect() {
                    tracing::warn!("fresh reconnect failed: {ce:#}");
                }
                std::thread::sleep(Duration::from_secs(15 * (attempt as u64 + 1)));
            }
        }
    }
    Err(last)
}

/// 拉取单标的全窗口数据：xdxr → 日线（因子底价 + 1d 缓存）→ 因子 →
/// 15m/60m 全窗翻页 → 去重 → 前复权。任何环节重试穷尽则整体失败。
///
/// `on_phase` 在每个阶段开始时回调一次（"拉取除权信息" / "拉取日线" /
/// "拉取 15m 分钟线" / "拉取 60m 分钟线"），供调用方做进度提示。
///
/// 与原 example 行为的差异：日线**总是**拉取（原版仅窗口内有候选除权
/// 事件才拉，用于省请求）——日线同时服务于因子计算与 `<code>`+`daily`
/// key 落库，多 1 次请求换掉一条特判分支；parquet/库内产出不变。
pub fn fetch_symbol_bars(
    health: &SharedHealth,
    client: &mut TdxClient,
    code: &str,
    window_start: &str,
    today: &str,
    mut on_phase: impl FnMut(&str),
) -> anyhow::Result<SymbolBars> {
    let market = detect_market(code);
    let mut warnings: Vec<String> = Vec::new();

    on_phase("拉取除权信息");
    let events = with_retry(health, client, |c| c.fetch_xdxr(market, code))?;
    std::thread::sleep(TDX_DELAY);

    on_phase("拉取日线");
    let daily_raw = with_retry(health, client, |c| {
        c.fetch_bars(market, code, KlineType::Daily, 0, DAILY_COUNT)
    })?;
    std::thread::sleep(TDX_DELAY);
    let mut daily_close: BTreeMap<String, f64> = BTreeMap::new();
    for b in &daily_raw {
        if b.close > 0.0 && b.datetime.len() >= 10 {
            daily_close.insert(b.datetime[..10].to_string(), b.close);
        }
    }
    let factors = compute_factors(&events, &daily_close, window_start, today, &mut warnings);

    on_phase("拉取 15m 分钟线");
    let raw15 = with_retry(health, client, |c| {
        c.fetch_bars_date_range(market, code, KlineType::Min15, window_start, today)
    })?;
    std::thread::sleep(TDX_DELAY);
    let (mut bars_15m, dup_15m) = dedupe_bars(raw15, 16);
    apply_qfq(&mut bars_15m, &factors);

    on_phase("拉取 60m 分钟线");
    let raw60 = with_retry(health, client, |c| {
        c.fetch_bars_date_range(market, code, KlineType::Hour1, window_start, today)
    })?;
    let (mut bars_1h, dup_1h) = dedupe_bars(raw60, 16);
    apply_qfq(&mut bars_1h, &factors);

    // 日线：窗口过滤 + 同因子前复权（dt 截到 10 字符日期）。
    let daily_windowed: Vec<KlineBar> = daily_raw
        .into_iter()
        .filter(|b| {
            b.datetime.len() >= 10
                && &b.datetime[..10] >= window_start
                && &b.datetime[..10] <= today
        })
        .collect();
    let (mut bars_1d, _) = dedupe_bars(daily_windowed, 10);
    apply_qfq(&mut bars_1d, &factors);

    Ok(SymbolBars {
        code: code.to_string(),
        bars_15m,
        bars_1h,
        bars_1d,
        factors,
        warnings,
        dup_15m,
        dup_1h,
    })
}

/// 当日分钟增量取数（**qfq 统一口径**，2026-11-03 治理：refresh 与全窗
/// 下载写同一 key 空间，禁止裸价混写）。
///
/// 与 [`fetch_symbol_bars`] 共用同一因子事实源（xdxr + 日线 →
/// [`compute_factors`] → [`apply_qfq`]），按窗口内因子事件分流：
///
/// - **无事件**（大多数标的/大多数交易日）：只拉当日 15m/60m 两页。
///   qfq 语义下当日段落在最后一个因子事件之后（或无事件），suffix=1，
///   `apply_qfq` 为恒等——但仍走同一管线，保证与全窗计算构造性一致。
/// - **有事件**：返回 [`RefreshOutcome::FullWindow`]，调用方必须走
///   [`fetch_symbol_bars`] 全窗重锚（幂等覆盖三 key）。原因：新除权事件
///   出现后，已缓存的历史段需要乘上新事件因子重新锚定最新价，只写当日
///   bar 无法修复历史（除权日前后会出现假跳空）。检测无法廉价区分"缓存
///   已锚定/未锚定"，故有事件一律全窗——事件股每次刷新贵一次全窗拉取，
///   换取口径永远正确（watchlist 规模可接受；800 全池场景如成为瓶颈再引入
///   锚定标记表）。
///
/// 返回值 [`RefreshOutcome`]：`Today` 携带已 qfq 的当日 15m/60m bars；
/// `FullWindow` 携带完整 [`SymbolBars`]（含日线）。
pub fn refresh_symbol_today(
    health: &SharedHealth,
    client: &mut TdxClient,
    code: &str,
    today: &str,
) -> anyhow::Result<RefreshOutcome> {
    let market = detect_market(code);
    let mut warnings: Vec<String> = Vec::new();

    let events = with_retry(health, client, |c| c.fetch_xdxr(market, code))?;
    std::thread::sleep(TDX_DELAY);
    let daily_raw = with_retry(health, client, |c| {
        c.fetch_bars(market, code, KlineType::Daily, 0, DAILY_COUNT)
    })?;
    std::thread::sleep(TDX_DELAY);
    let mut daily_close: BTreeMap<String, f64> = BTreeMap::new();
    for b in &daily_raw {
        if b.close > 0.0 && b.datetime.len() >= 10 {
            daily_close.insert(b.datetime[..10].to_string(), b.close);
        }
    }
    let factors = compute_factors(&events, &daily_close, WINDOW_START, today, &mut warnings);

    if !factors.is_empty() {
        let bars = fetch_symbol_bars(health, client, code, WINDOW_START, today, &(|_: &str| {}))?;
        return Ok(RefreshOutcome::FullWindow(bars));
    }

    let raw15 = with_retry(health, client, |c| {
        c.fetch_bars_date_range(market, code, KlineType::Min15, today, today)
    })?;
    std::thread::sleep(TDX_DELAY);
    let (mut bars_15m, _) = dedupe_bars(raw15, 16);
    apply_qfq(&mut bars_15m, &factors);

    let raw60 = with_retry(health, client, |c| {
        c.fetch_bars_date_range(market, code, KlineType::Hour1, today, today)
    })?;
    let (mut bars_1h, _) = dedupe_bars(raw60, 16);
    apply_qfq(&mut bars_1h, &factors);

    Ok(RefreshOutcome::Today { bars_15m, bars_1h })
}

/// 日线深窗取数（`--daily-only` 回补与每日日线增量的共用核心）：
/// xdxr + 单页 800 根日线（≈3.3 年，协议单页上限）→ 页界自洽因子 → 前复权。
///
/// 与 [`fetch_symbol_bars`] 的 `bars_1d` 差异：**不截到分钟窗口**
/// （[`WINDOW_START`] = 2024-10）——日线整页保留，因子窗口 = 日线页自身
/// 首日（页前事件在页内找不到 prev_close，由 [`compute_factors`] 按
/// "宁缺毋错"记 warning 跳过，锚定语义不受影响：页外 bar 不存在无需缩放）。
/// 1d FSM 暖机（SMA120 需 120+ 根，理想 250+）与 1w 周线派生（周 SMA120
/// ≈ 600+ 日）依赖该深窗。
///
/// 成本：每标的 2 次请求（xdxr + 日线页），无分钟翻页——800 只 ≈ 10 分钟。
/// 输出幂等写 `<code>` + `daily` key（与 [`fetch_symbol_bars`] 的 1d 产出
/// 同 key 同锚定口径，仅窗口更深）。每日日线增量 = 重跑本函数（新除权
/// 事件随因子重算自动重锚整页，2 请求/标的的价格可接受）。
pub fn fetch_symbol_daily(
    health: &SharedHealth,
    client: &mut TdxClient,
    code: &str,
    today: &str,
    mut on_phase: impl FnMut(&str),
) -> anyhow::Result<SymbolBars> {
    let market = detect_market(code);
    let mut warnings: Vec<String> = Vec::new();

    on_phase("拉取除权信息");
    let events = with_retry(health, client, |c| c.fetch_xdxr(market, code))?;
    std::thread::sleep(TDX_DELAY);

    on_phase("拉取日线");
    let daily_raw = with_retry(health, client, |c| {
        c.fetch_bars(market, code, KlineType::Daily, 0, DAILY_COUNT)
    })?;
    std::thread::sleep(TDX_DELAY);

    let (bars_1d, factors) = qfq_daily_from_raw(&daily_raw, &events, today, &mut warnings);
    Ok(SymbolBars {
        code: code.to_string(),
        bars_1d,
        factors,
        warnings,
        ..Default::default()
    })
}

/// 纯函数：日线页原始 bar → 页界自洽因子 + 前复权日线（无网络，单测覆盖）。
fn qfq_daily_from_raw(
    daily_raw: &[KlineBar],
    events: &[XdxrEvent],
    today: &str,
    warnings: &mut Vec<String>,
) -> (Vec<QfqBar>, Vec<FactorEvent>) {
    let mut daily_close: BTreeMap<String, f64> = BTreeMap::new();
    for b in daily_raw {
        if b.close > 0.0 && b.datetime.len() >= 10 {
            daily_close.insert(b.datetime[..10].to_string(), b.close);
        }
    }
    // 因子窗口下界 = 页内首日（数据自洽：页前事件无 prev_close 天然跳过）。
    let page_start = daily_close
        .keys()
        .next()
        .cloned()
        .unwrap_or_else(|| today.to_string());
    let factors = compute_factors(events, &daily_close, &page_start, today, warnings);
    let (mut bars_1d, _) = dedupe_bars(daily_raw.to_vec(), 10);
    apply_qfq(&mut bars_1d, &factors);
    (bars_1d, factors)
}

/// [`refresh_symbol_today`] 的分流产出。
#[derive(Clone, Debug)]
pub enum RefreshOutcome {
    /// 无窗口内因子事件：只需幂等写入当日 15m/60m（已过 qfq 管线，此时
    /// 为恒等变换）。
    Today {
        /// Today's 15-minute bars (identity-adjusted).
        bars_15m: Vec<QfqBar>,
        /// Today's 60-minute bars (identity-adjusted).
        bars_1h: Vec<QfqBar>,
    },
    /// 有窗口内因子事件：全窗重锚产物，调用方写 `min15m_`/`min1h_`/`daily`
    /// 三个 key（幂等）。
    FullWindow(SymbolBars),
}

// ── 单元测试（自 examples/tdx_backfill.rs 迁入——函数随实现一起搬家）──
#[cfg(test)]
mod tests {
    use super::*;

    fn ev(year: i32, month: i32, day: i32, fh: f32, sz: f32, pg: f32, pj: f32) -> XdxrEvent {
        XdxrEvent {
            year,
            month,
            day,
            category: 1,
            fenhong: Some(fh),
            peigujia: Some(pj),
            songzhuangu: Some(sz),
            peigu: Some(pg),
            suogu: None,
            panqianliutong: None,
            panhouliutong: None,
            qianzongguben: None,
            houzongguben: None,
            fenshu: None,
            xingquanjia: None,
        }
    }

    fn bar(dt: &str, c: f64) -> QfqBar {
        QfqBar {
            dt: dt.into(),
            open: c,
            high: c,
            low: c,
            close: c,
            volume: 100.0,
            amount: 0.0,
        }
    }

    fn daily(map: &[(&str, f64)]) -> BTreeMap<String, f64> {
        map.iter().map(|(d, c)| (d.to_string(), *c)).collect()
    }

    fn fac(ex: &str, r: f64) -> FactorEvent {
        FactorEvent {
            ex_date: ex.into(),
            r,
            prev_close: 100.0,
            fenhong_per_10: 0.0,
            songzhuangu_per_10: 0.0,
            peigu_per_10: 0.0,
            peigujia: 0.0,
        }
    }

    /// 纯现金分红：r = (prev − div) / prev（茅台型：10 派 216.75）。
    #[test]
    fn test_factor_cash_dividend() {
        let events = vec![ev(2026, 6, 25, 216.75, 0.0, 0.0, 0.0)];
        let d = daily(&[("2026-06-24", 1452.0)]);
        let fs = compute_factors(&events, &d, WINDOW_START, "2026-11-02", &mut Vec::new());
        assert_eq!(fs.len(), 1);
        let expect = (1452.0 - 21.675) / 1452.0;
        assert!((fs[0].r - expect).abs() < 1e-12, "{} vs {expect}", fs[0].r);
    }

    /// 大比例送转（002594 型）：r = prev / (prev × (1 + sz/10)) = 1/1.3。
    #[test]
    fn test_factor_songzhuangu() {
        let events = vec![ev(2025, 7, 29, 0.0, 3.0, 0.0, 0.0)];
        let d = daily(&[("2025-07-28", 87.0)]);
        let fs = compute_factors(&events, &d, WINDOW_START, "2025-12-31", &mut Vec::new());
        assert_eq!(fs.len(), 1);
        assert!((fs[0].r - 1.0 / 1.3).abs() < 1e-12);
    }

    /// 配股：r = (prev − 0 + pg/10×pj) / (prev × (1 + pg/10))。
    #[test]
    fn test_factor_peigu() {
        let events = vec![ev(2025, 3, 10, 0.0, 0.0, 3.0, 8.5)];
        let d = daily(&[("2025-03-07", 10.0)]);
        let fs = compute_factors(&events, &d, WINDOW_START, "2025-12-31", &mut Vec::new());
        assert_eq!(fs.len(), 1);
        let expect = (10.0 + 0.3 * 8.5) / (10.0 * 1.3);
        assert!((fs[0].r - expect).abs() < 1e-12);
    }

    /// 窗外事件 / category≠1 / 0 金额 / 无 prev_close：全部不产生因子。
    #[test]
    fn test_factor_guards() {
        let events = vec![
            ev(2024, 6, 1, 10.0, 0.0, 0.0, 0.0),  // 窗口前
            ev(2026, 12, 1, 10.0, 0.0, 0.0, 0.0), // 窗口后（未来）
            ev(2025, 6, 1, 0.0, 0.0, 0.0, 0.0),   // 0 金额
        ];
        let mut e2 = ev(2025, 6, 1, 10.0, 0.0, 0.0, 0.0);
        e2.category = 2; // 送配股上市（非除权除息）
        let mut all = events;
        all.push(e2);
        let d = daily(&[("2025-05-30", 100.0)]);
        let fs = compute_factors(&all, &d, WINDOW_START, "2026-11-02", &mut Vec::new());
        assert!(fs.is_empty(), "{fs:?}");
        // 无 prev_close → warning + 跳过。
        let mut w = Vec::new();
        let fs2 = compute_factors(
            &[ev(2025, 6, 2, 10.0, 0.0, 0.0, 0.0)],
            &BTreeMap::new(),
            WINDOW_START,
            "2026-11-02",
            &mut w,
        );
        assert!(fs2.is_empty());
        assert_eq!(w.len(), 1);
    }

    /// 复权分段边界：ex-date 当天及之后不乘，之前乘其后事件连乘积。
    #[test]
    fn test_apply_qfq_bands() {
        let factors = vec![fac("2025-07-01", 0.8), fac("2026-07-01", 0.9)];
        let mut bars = vec![
            bar("2025-06-30 15:00", 100.0),
            bar("2025-07-01 09:45", 100.0),
            bar("2026-06-30 15:00", 100.0),
            bar("2026-07-01 09:45", 100.0),
            bar("2026-07-02 09:45", 100.0),
        ];
        apply_qfq(&mut bars, &factors);
        assert_eq!(bars[0].close, 72.0); // 两个事件都乘
        assert_eq!(bars[1].close, 90.0); // ex-date 当天：只乘之后的事件
        assert_eq!(bars[2].close, 90.0);
        assert_eq!(bars[3].close, 100.0); // 最后事件 ex-date 起：锚定最新价
        assert_eq!(bars[4].close, 100.0);
        assert_eq!(bars[0].volume, 100.0); // 量不复权
    }

    /// 价格四舍五入到分。
    #[test]
    fn test_apply_qfq_rounds_to_cents() {
        let factors = vec![fac("2025-07-01", 0.9769)];
        let mut bars = vec![bar("2025-06-30 15:00", 99.99)];
        apply_qfq(&mut bars, &factors);
        assert_eq!(bars[0].close, 97.68); // 97.6814… → 97.68
    }

    /// 无事件时全不乘。
    #[test]
    fn test_apply_qfq_noop() {
        let mut bars = vec![bar("2025-01-02 09:45", 12.34)];
        apply_qfq(&mut bars, &[]);
        assert_eq!(bars[0].close, 12.34);
    }

    /// 日线 dt（10 字符纯日期）与分钟 dt（16 字符）在 apply_qfq 里走同一
    /// 分段口径：`&dt[..10]` 对两者都取到日期；日线 ex-date 当天不乘。
    #[test]
    fn test_apply_qfq_daily_dt_boundary() {
        let factors = vec![fac("2025-07-01", 0.8)];
        let mut minute = vec![
            bar("2025-06-30 15:00", 100.0),
            bar("2025-07-01 09:45", 100.0),
        ];
        let mut daily = vec![bar("2025-06-30", 100.0), bar("2025-07-01", 100.0)];
        apply_qfq(&mut minute, &factors);
        apply_qfq(&mut daily, &factors);
        // 同一交易日：日线与 15m 末 bar 的分段因子必须一致。
        assert_eq!(daily[0].close, minute[0].close);
        assert_eq!(daily[1].close, minute[1].close);
        assert_eq!(daily[0].close, 80.0);
        assert_eq!(daily[1].close, 100.0);
    }

    /// 去重：页界重叠按 dt 覆盖，短于目标长度的行剔除，输出升序。
    #[test]
    fn test_dedupe_bars() {
        let mk = |dt: &str, c: f64| KlineBar {
            datetime: dt.into(),
            open: c,
            high: c,
            low: c,
            close: c,
            volume: -1.0, // 钳正到 0
            amount: 0.0,
            up_count: None,
            down_count: None,
        };
        let raw = vec![
            mk("2025-01-02 09:45", 1.0),
            mk("2025-01-02 09:45", 1.0), // 页界重复
            mk("2025-01-02 09:30", 0.9), // 升序排到前面
            mk("short", 5.0),            // 长度不足剔除
        ];
        let (bars, dup) = dedupe_bars(raw, 16);
        assert_eq!(dup, 1);
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].dt, "2025-01-02 09:30");
        assert_eq!(bars[0].volume, 0.0);
    }

    /// refresh qfq 路径（mock 因子）：当日段恒不乘因子——这是 refresh 走
    /// qfq 管线后与全窗计算一致性的事实基础。即使窗口内存在历史事件
    /// （如 600519 的 2026-06-25 分红），当日 bar 落在最后一段，
    /// suffix=1，`apply_qfq` 后价格与裸价逐分相等。
    #[test]
    fn test_refresh_today_segment_qfq_is_identity_with_factors() {
        // 模拟 600519：窗口内一个分红事件（远早于"今日"）。
        let factors = vec![fac("2026-06-25", 0.9850925926)];
        let mut bars = vec![
            bar("2026-11-03 09:45", 1435.00),
            bar("2026-11-03 11:30", 1439.10),
            bar("2026-11-03 15:00", 1441.00),
        ];
        apply_qfq(&mut bars, &factors);
        // 当日段（>= 最后一个 ex_date）锚定最新价：不乘、不四舍五入失真。
        assert_eq!(bars[0].close, 1435.00);
        assert_eq!(bars[1].close, 1439.10);
        assert_eq!(bars[2].close, 1441.00);
    }

    /// refresh qfq 路径（mock 因子）：除权日当天的 bar 同样不乘（当天起
    /// 用新价）——即 refresh 在 ex-date 当天写裸价也天然与全窗口径一致；
    /// 真正需要全窗重锚的是**事件之后**缓存里的历史段。
    #[test]
    fn test_refresh_ex_date_same_day_bar_not_scaled() {
        let factors = vec![fac("2026-11-03", 0.99)]; // 今日除权
        let mut bars = vec![
            bar("2026-11-02 15:00", 1450.00), // 昨日：×0.99
            bar("2026-11-03 15:00", 1435.50), // 今日：不乘
        ];
        apply_qfq(&mut bars, &factors);
        assert_eq!(bars[0].close, 1435.50); // 1450 × 0.99 = 1435.5
        assert_eq!(bars[1].close, 1435.50); // 锚定最新价
    }

    /// KlineBar 构造（日线 datetime 为 10 字符日期）。
    fn kb(dt: &str, c: f64) -> KlineBar {
        KlineBar {
            datetime: dt.into(),
            open: c,
            high: c,
            low: c,
            close: c,
            volume: 100.0,
            amount: 0.0,
            up_count: None,
            down_count: None,
        }
    }

    /// 深窗保留：qfq_daily_from_raw 不截到分钟 WINDOW_START（2024-10），
    /// 页内 2023 段日线整段保留——1d FSM 暖机与周线派生依赖。
    #[test]
    fn test_qfq_daily_keeps_deep_window() {
        let raw: Vec<KlineBar> = ["2023-08-01", "2023-12-29", "2024-10-08", "2026-11-03"]
            .iter()
            .map(|d| kb(d, 100.0))
            .collect();
        let (bars, factors) = qfq_daily_from_raw(&raw, &[], "2026-11-03", &mut Vec::new());
        assert_eq!(bars.len(), 4, "2023 段不得被分钟窗口截掉");
        assert_eq!(bars.first().unwrap().dt, "2023-08-01");
        assert!(factors.is_empty());
    }

    /// 页界自洽因子：页内事件参与缩放；页前事件（无 prev_close）跳过并
    /// 记 warning，不影响锚定。
    #[test]
    fn test_qfq_daily_page_bounded_factors() {
        let raw: Vec<KlineBar> = ["2024-06-03", "2024-06-05", "2024-06-07"]
            .iter()
            .map(|d| kb(d, 100.0))
            .collect();
        // 页内事件（2024-06-06 除权，prev_close=2024-06-05 收盘）+ 页前事件。
        let events = vec![
            ev(2023, 1, 10, 10.0, 0.0, 0.0, 0.0), // 页前：跳过
            ev(2024, 6, 6, 10.0, 0.0, 0.0, 0.0),  // 页内：r=99/100
        ];
        let mut w = Vec::new();
        let (bars, factors) = qfq_daily_from_raw(&raw, &events, "2024-06-07", &mut w);
        assert_eq!(factors.len(), 1, "只保留页内事件");
        assert_eq!(factors[0].ex_date, "2024-06-06");
        // 页前事件被窗口下界（页内首日）静默排除——不影响任何页内 bar，
        // 也无需 warning（区别于"窗口内但缺 prev_close"的宁缺毋错告警）。
        assert!(w.is_empty(), "页前事件不应产生 warning: {w:?}");
        assert_eq!(bars[0].close, 99.0); // 2024-06-03 < ex-date：×0.99
        assert_eq!(bars[1].close, 99.0); // 2024-06-05 仍 < ex-date：×0.99
        assert_eq!(bars[2].close, 100.0); // ex-date 后（含 06-06 起）：锚定最新价
    }
}
