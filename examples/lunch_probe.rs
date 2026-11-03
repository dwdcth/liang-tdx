//! 午休边界诊断探针：TDX 当日各分钟粒度（5m/15m/30m/60m）到底返回哪些
//! 时间戳？2026-11-03 取证用（发现当日"13:00"伪影 = 11:30 收盘那根上午
//! 尾 bar，修复落在 protocol.rs 的 stamp 改写）。盘中任意时刻可复跑复核。
//!
//! 运行：`cargo run -p liang-tdx --release --example lunch_probe [code] [YYYY-MM-DD]`

use anyhow::Result;
use liang_tdx::client::TdxClient;
use liang_tdx::types::{KlineType, Market};
use liang_tdx::{SharedHealth, TdxServerHealth, new_shared};

fn main() -> Result<()> {
    let code = std::env::args().nth(1).unwrap_or_else(|| "300063".into());
    let today = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "2026-11-03".into());
    let health: SharedHealth = new_shared();
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;
    for (cat, name) in [
        (KlineType::Min5, "5m"),
        (KlineType::Min15, "15m"),
        (KlineType::Min30, "30m"),
        (KlineType::Hour1, "60m"),
    ] {
        let bars = client.fetch_bars(Market::SZ, &code, cat, 0, 800)?;
        println!("== {name}: {} bars total", bars.len());
        let today_bars: Vec<_> = bars
            .iter()
            .filter(|b| b.datetime.starts_with(&today))
            .collect();
        println!("   today ({}): {} bars", today, today_bars.len());
        for b in &today_bars {
            println!(
                "   {} o={:.2} h={:.2} l={:.2} c={:.2} v={:.0}",
                b.datetime, b.open, b.high, b.low, b.close, b.volume
            );
        }
        println!("   prev-day tail:");
        let prev: Vec<_> = bars
            .iter()
            .filter(|b| !b.datetime.starts_with(&today))
            .collect();
        for b in prev.iter().rev().take(4) {
            println!("   {} c={:.2}", b.datetime, b.close);
        }
    }
    Ok(())
}
