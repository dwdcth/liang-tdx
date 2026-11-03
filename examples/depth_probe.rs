//! TDX 分钟线历史深度实测（PR0 第一步，任务 11-02-leigong-trading-system）。
//!
//! 回答的问题：TDX 行情服务器**实际**保存多深的分钟线？协议侧约束是
//! 单请求最多 800 根、offset 为 u16（可寻址 ≈6.5 万根），生产客户端
//! `fetch_bars_date_range` 的安全上限是 2 万根（25 页）。若服务器真给满，
//! 15m ≈5 年、60m ≈8 年——但这从未实测过，本工具就是来测的。
//!
//! 做法：抽样 6 只股票（沪/深、主板/科创/创业板、老股/次新）× 6 个粒度
//! {Min1(8), Min1Ex(7), Min5(0), Min15(1), Min30(2), Hour1(3)}，每个组合
//! 复用 [`TdxClient::fetch_bars`] 从 offset=0 向后翻页（每页 800 根）：
//!   - 25 页（2 万根）之内出现空页/短页 → 服务器自然到底，真实深度可测；
//!   - 25 页全满 → 继续翻到 u16 offset 空间尽头（≤64800），测出 2 万根
//!     之外的真实深度，从而区分"服务器截断"与"客户端安全上限"。
//!
//! 实现细节：
//!   - 每个组合使用全新 [`TdxClient`]：内置服务器黑名单从零开始，避免
//!     36 个组合把 38 台服务器陆续拉黑导致后续 connect 无服务器可用；
//!   - 页间停顿 20ms，对公共行情服务器保持礼貌；
//!   - 建议收盘后运行：盘中最新 bar 会随时间平移，导致按 offset 翻页错位。
//!
//! 运行：`cargo run -p liang-tdx --example depth_probe`

use std::collections::BTreeSet;
use std::thread::sleep;
use std::time::{Duration, Instant};

use anyhow::Result;
use liang_tdx::client::TdxClient;
use liang_tdx::types::{KlineType, Market};
use liang_tdx::{SharedHealth, TdxServerHealth, new_shared};

/// 单页请求 bar 数：TDX 协议单次上限 800（与 client.rs 翻页步长一致）。
const PAGE_SIZE: u16 = 800;
/// 主观察窗口：25 页 × 800 = 20000 根，对齐 `fetch_bars_date_range` 的
/// 安全上限，用于回答"2 万根之前服务器是否已截断"。
const CLIENT_CAP_BARS: usize = 20_000;
/// 翻页 offset 硬上限：u16 空间内按 800 对齐的最大起点（81 页 × 800）。
/// 25 页全满的组合继续向后翻到这里为止。
const MAX_OFFSET: u32 = 64_800;
/// 页间停顿，避免对公共 TDX 服务器连发压力。
const INTER_PAGE_DELAY: Duration = Duration::from_millis(20);

struct Sample {
    code: &'static str,
    market: Market,
    name: &'static str,
    /// 抽样理由（probe 另用 fetch_finance 的 ipo_date 实测核对上市日）。
    note: &'static str,
}

/// 抽样股：沪/深两市，大盘/小盘、老股/次新、主板/科创/创业板各占其位。
const SAMPLES: &[Sample] = &[
    Sample {
        code: "600519",
        market: Market::SH,
        name: "贵州茅台",
        note: "沪市老股大盘（2001 上市）",
    },
    Sample {
        code: "600000",
        market: Market::SH,
        name: "浦发银行",
        note: "沪市老股（1999 上市）",
    },
    Sample {
        code: "688001",
        market: Market::SH,
        name: "华兴源创",
        note: "首批科创板（2019 上市）",
    },
    Sample {
        code: "688692",
        market: Market::SH,
        name: "达梦数据",
        note: "科创板次新（2024-06 上市）",
    },
    Sample {
        code: "000001",
        market: Market::SZ,
        name: "平安银行",
        note: "深市老股（1991 上市）",
    },
    Sample {
        code: "300750",
        market: Market::SZ,
        name: "宁德时代",
        note: "创业板大盘（2018 上市）",
    },
];

struct Category {
    kt: KlineType,
    /// 报表标签，带协议 category 值。
    label: &'static str,
    /// A 股 4 小时连续竞价下每交易日的 bar 数（用于估算覆盖交易日）。
    bars_per_day: f64,
}

/// 粒度矩阵：1m 的两种编码（Min1=8 / Min1Ex=7）都测，与 5/15/30/60m 对比。
const CATEGORIES: &[Category] = &[
    Category {
        kt: KlineType::Min1,
        label: "1m(cat8)",
        bars_per_day: 240.0,
    },
    Category {
        kt: KlineType::Min1Ex,
        label: "1mEx(cat7)",
        bars_per_day: 240.0,
    },
    Category {
        kt: KlineType::Min5,
        label: "5m(cat0)",
        bars_per_day: 48.0,
    },
    Category {
        kt: KlineType::Min15,
        label: "15m(cat1)",
        bars_per_day: 16.0,
    },
    Category {
        kt: KlineType::Min30,
        label: "30m(cat2)",
        bars_per_day: 8.0,
    },
    Category {
        kt: KlineType::Hour1,
        label: "60m(cat3)",
        bars_per_day: 4.0,
    },
];

#[derive(Debug, PartialEq)]
enum StopReason {
    /// offset=0 即空页：服务器对该粒度无数据（或拒给）。
    NoData,
    /// 2 万根之内出现空页/短页：服务器自然到底，真实深度已测出。
    ExhaustedUnderCap,
    /// 2 万根（25 页）全满后继续翻页仍见底：真实深度 > 2 万根，
    /// 2 万根只是客户端安全上限，不是服务器截断点。
    ExhaustedBeyondCap,
    /// u16 offset 空间（≈6.5 万根）用尽仍有数据：协议可寻址范围内测不到底。
    OffsetSpaceFull,
    /// 请求失败（客户端内部换服务器重试后仍失败）。
    Failed(String),
}

impl StopReason {
    fn short(&self) -> String {
        match self {
            StopReason::NoData => "no-data".to_string(),
            StopReason::ExhaustedUnderCap => "exhausted(<20k)".to_string(),
            StopReason::ExhaustedBeyondCap => "exhausted(>20k)".to_string(),
            StopReason::OffsetSpaceFull => "offset-limit(>=65.6k)".to_string(),
            StopReason::Failed(e) => format!("FAILED: {e}"),
        }
    }
}

struct ComboResult {
    code: &'static str,
    market: &'static str,
    category: &'static str,
    ipo_date: Option<String>,
    pages: u32,
    raw_bars: usize,
    unique_bars: usize,
    zero_bars: usize,
    earliest: Option<String>,
    latest: Option<String>,
    stop: StopReason,
    elapsed: Duration,
}

/// 对一个 (股票, 粒度) 组合从 offset=0 向后翻页到底。
///
/// 翻页语义与 `TdxClient::fetch_bars_date_range` 完全一致：offset 每页
/// 前进 800，响应为时间升序；空页 = offset 超出服务器存量，短页 = 已到
/// 服务器所存数据的开头。
fn probe_combo(sample: &Sample, cat: &Category, health: &SharedHealth) -> ComboResult {
    let started = Instant::now();
    let mut res = ComboResult {
        code: sample.code,
        market: market_label(sample.market),
        category: cat.label,
        ipo_date: None,
        pages: 0,
        raw_bars: 0,
        unique_bars: 0,
        zero_bars: 0,
        earliest: None,
        latest: None,
        stop: StopReason::NoData,
        elapsed: Duration::ZERO,
    };

    let mut client = TdxClient::new().with_health(health.clone());
    if let Err(e) = client.connect() {
        res.stop = StopReason::Failed(format!("connect: {e:#}"));
        res.elapsed = started.elapsed();
        return res;
    }

    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut pages = 0u32;
    let mut raw_bars = 0usize;
    let mut zero_bars = 0usize;
    let mut offset: u32 = 0;
    let mut failure: Option<String> = None;

    loop {
        let fetched =
            client.fetch_bars(sample.market, sample.code, cat.kt, offset as u16, PAGE_SIZE);
        let bars = match fetched {
            Ok(bars) => bars,
            Err(e) => {
                failure = Some(format!("offset={offset}: {e:#}"));
                break;
            }
        };
        if bars.is_empty() {
            break;
        }
        pages += 1;
        raw_bars += bars.len();
        for b in &bars {
            if b.open == 0.0 && b.high == 0.0 && b.low == 0.0 && b.close == 0.0 {
                zero_bars += 1;
            }
            seen.insert(b.datetime.clone());
        }
        // 短页（<800 根）：返回的是服务器所存数据最开头的一段，到底了。
        if (bars.len() as u16) < PAGE_SIZE {
            break;
        }
        offset += PAGE_SIZE as u32;
        if offset > MAX_OFFSET {
            res.stop = StopReason::OffsetSpaceFull;
            break;
        }
        sleep(INTER_PAGE_DELAY);
    }

    if let Some(err) = failure {
        res.stop = StopReason::Failed(err);
    } else if res.stop != StopReason::OffsetSpaceFull {
        // 空页/短页到底。恰好 20000 根整也算"≥2 万根"（生产客户端 2 万根
        // 上限会被填满，无法区分截断在 20000 整还是更深）。
        res.stop = if pages == 0 {
            StopReason::NoData
        } else if raw_bars >= CLIENT_CAP_BARS {
            StopReason::ExhaustedBeyondCap
        } else {
            StopReason::ExhaustedUnderCap
        };
    }

    res.pages = pages;
    res.raw_bars = raw_bars;
    res.unique_bars = seen.len();
    res.zero_bars = zero_bars;
    res.earliest = seen.iter().next().cloned();
    res.latest = seen.iter().next_back().cloned();
    res.elapsed = started.elapsed();
    res
}

fn market_label(market: Market) -> &'static str {
    match market {
        Market::SH => "SH",
        Market::SZ => "SZ",
    }
}

/// 用 finance 信息里的 ipo_date（YYYYMMDD u32）核对上市日。
fn fetch_ipo_date(client: &mut TdxClient, sample: &Sample) -> Option<String> {
    let fin = client.fetch_finance(sample.market, sample.code).ok()?;
    if fin.ipo_date == 0 {
        return None;
    }
    let s = format!("{:08}", fin.ipo_date);
    Some(format!("{}-{}-{}", &s[0..4], &s[4..6], &s[6..8]))
}

fn main() -> Result<()> {
    let started = Instant::now();
    println!("=== TDX 分钟线历史深度 probe ===");
    println!(
        "每页 {} 根 | 主窗口 {} 根（25 页） | offset 上限 {} | 页间 {:?}",
        PAGE_SIZE, CLIENT_CAP_BARS, MAX_OFFSET, INTER_PAGE_DELAY
    );
    let total = SAMPLES.len() * CATEGORIES.len();
    println!(
        "样本 {} 只 x 粒度 {} = {} 组合\n",
        SAMPLES.len(),
        CATEGORIES.len(),
        total
    );

    // 服务器健康预探测：公共 TDX 服务器在本机网络下只有部分可达，而默认
    // connect() 只按列表顺序尝试前 5 台。这里先并行探测全部服务器并按
    // RTT 排序（与 liang-server 后台 probe 任务同一机制），之后每个组合
    // 的 connect() 都按"最快可达优先"的顺序连接，拒连/超时的服务器自然
    // 被跳过。
    let health = new_shared();
    println!(
        "并行探测 {} 台 TDX 服务器可达性...",
        liang_tdx::protocol::HQ_SERVERS.len()
    );
    let reg = TdxServerHealth::probe_all();
    *health.write().unwrap() = Some(reg);
    println!("探测完成，后续 connect() 按 RTT 升序尝试可达服务器\n");

    // 预核对上市日：抽样理由是否属实（尤其次新股）以 finance ipo_date 为准。
    let mut ipo_client = TdxClient::new().with_health(health.clone());
    let ipo_ok = ipo_client.connect().is_ok();
    let mut ipo_dates: Vec<Option<String>> = Vec::with_capacity(SAMPLES.len());
    for s in SAMPLES {
        let ipo = if ipo_ok {
            fetch_ipo_date(&mut ipo_client, s)
        } else {
            None
        };
        ipo_dates.push(ipo);
    }
    println!("-- 抽样与上市日核对 --");
    for (s, ipo) in SAMPLES.iter().zip(&ipo_dates) {
        println!(
            "  {} {} {}：{} | 上市日 {}",
            s.code,
            market_label(s.market),
            s.name,
            s.note,
            ipo.as_deref().unwrap_or("n/a")
        );
    }
    println!();

    let mut results: Vec<ComboResult> = Vec::with_capacity(total);
    let mut idx = 0usize;
    for (si, sample) in SAMPLES.iter().enumerate() {
        for cat in CATEGORIES {
            idx += 1;
            let mut res = probe_combo(sample, cat, &health);
            res.ipo_date = ipo_dates[si].clone();
            println!(
                "[{}/{}] {} {} {}: pages={} bars={}/{} earliest={} latest={} stop={} ({:.1}s)",
                idx,
                total,
                res.code,
                res.market,
                res.category,
                res.pages,
                res.raw_bars,
                res.unique_bars,
                res.earliest.as_deref().unwrap_or("-"),
                res.latest.as_deref().unwrap_or("-"),
                res.stop.short(),
                res.elapsed.as_secs_f64()
            );
            results.push(res);
        }
    }

    print_report(&results);
    println!("\n总耗时 {:.1}s", started.elapsed().as_secs_f64());
    Ok(())
}

/// 汇总表：逐组合明细 + 逐粒度聚合。
fn print_report(results: &[ComboResult]) {
    println!("\n== 明细矩阵（股票 x 粒度 -> 深度） ==");
    println!(
        "{:<8} {:<3} {:<10} {:>5} {:>7} {:>7} {:>5} {:<17} {:<17} {:<20} {:>7} {:<11}",
        "code",
        "mkt",
        "cat",
        "pages",
        "raw",
        "uniq",
        "zero",
        "earliest",
        "latest",
        "stop",
        "days~",
        "ipo"
    );
    for r in results {
        let days = r
            .earliest
            .as_ref()
            .zip(r.latest.as_ref())
            .map(|(e, l)| approx_trading_days(r.category, e, l, r.unique_bars));
        println!(
            "{:<8} {:<3} {:<10} {:>5} {:>7} {:>7} {:>5} {:<17} {:<17} {:<20} {:>7} {:<11}",
            r.code,
            r.market,
            r.category,
            r.pages,
            r.raw_bars,
            r.unique_bars,
            r.zero_bars,
            r.earliest.as_deref().unwrap_or("-"),
            r.latest.as_deref().unwrap_or("-"),
            r.stop.short(),
            days.map(|d| format!("{d:.0}"))
                .unwrap_or_else(|| "-".into()),
            r.ipo_date.as_deref().unwrap_or("n/a")
        );
    }

    println!("\n== 粒度聚合 ==");
    for cat in CATEGORIES {
        let rows: Vec<&ComboResult> = results.iter().filter(|r| r.category == cat.label).collect();
        let oldest = rows
            .iter()
            .filter_map(|r| r.earliest.as_deref())
            .min()
            .unwrap_or("-");
        let deepest = rows.iter().map(|r| r.unique_bars).max().unwrap_or(0);
        let stops: Vec<String> = rows.iter().map(|r| r.stop.short()).collect();
        println!(
            "  {:<10} 最早bar {} | 最大去重bar {} | stops: {}",
            cat.label,
            oldest,
            deepest,
            stops.join(",")
        );
    }
}

/// 用 bar 数 / 每日bar数 估算覆盖交易日（不依赖日历，纯数量级参考）。
fn approx_trading_days(category: &str, earliest: &str, latest: &str, unique_bars: usize) -> f64 {
    let bars_per_day = CATEGORIES
        .iter()
        .find(|c| c.label == category)
        .map(|c| c.bars_per_day)
        .unwrap_or(1.0);
    let _ = (earliest, latest); // 日期仅作展示，估算只用 bar 数
    unique_bars as f64 / bars_per_day
}
