//! Live smoke for the 2026-11-03 absorbed/gap-filled commands:
//! 逐笔成交 (current-day 0x0FC5 + history 0x0FB5), 集合竞价 (0x056A),
//! get_security_count (0x044E) and the F10 wrapper (0x02CF/0x02D0).
//!
//! Run after market close for the fullest current-day data:
//! `cargo run --example new_features_smoke`

use liang_tdx::client::TdxClient;
use liang_tdx::health::TdxServerHealth;
use liang_tdx::types::Market;
use std::sync::{Arc, RwLock};

fn main() -> anyhow::Result<()> {
    println!("Connecting to TDX server...");
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;
    println!("Connected!");

    // --- 1. get_security_count: canonical list-pagination terminator ---
    println!("\n=== Test: fetch_security_count SH/SZ ===");
    let sh_count = client.fetch_security_count(Market::SH)?;
    let sz_count = client.fetch_security_count(Market::SZ)?;
    println!("  SH securities = {sh_count}, SZ securities = {sz_count}");

    // --- 2. current-day transactions (a few ticks) ---
    println!("\n=== Test: fetch_transaction_data 000001 (SZ, first 10) ===");
    let ticks = client.fetch_transaction_data(Market::SZ, "000001", 0, 10)?;
    println!("  got {} ticks", ticks.len());
    for t in ticks.iter().take(5) {
        println!(
            "  {} price={:.2} vol={} num={} buy_or_sell={}",
            t.time, t.price, t.vol, t.num, t.buy_or_sell
        );
    }

    // --- 3. history transactions for the previous trading day ---
    // Today is a trading day; 20261030 (Friday) is the last completed one.
    println!("\n=== Test: fetch_history_transaction_day 000001 @20261030 ===");
    let hticks = client.fetch_history_transaction_day(Market::SZ, "000001", 20261030)?;
    println!("  got {} history ticks", hticks.len());
    for t in hticks.iter().take(3) {
        println!(
            "  {} price={:.2} vol={} buy_or_sell={}",
            t.time, t.price, t.vol, t.buy_or_sell
        );
    }
    if let (Some(first), Some(last)) = (hticks.first(), hticks.last()) {
        println!("  first={} last={}", first.time, last.time);
    }

    // --- 4. call auction (0x056A) ---
    println!("\n=== Test: fetch_call_auction 600036 (SH) ===");
    let auction = client.fetch_call_auction(Market::SH, "600036")?;
    println!("  got {} auction snapshots", auction.len());
    for a in auction.iter().take(5) {
        println!(
            "  {} price={:.2} matched={} unmatched={} side={}",
            a.time,
            a.price,
            a.matched,
            a.unmatched,
            if a.unmatched_is_buy { "buy" } else { "sell" }
        );
    }
    if let (Some(first), Some(last)) = (auction.first(), auction.last()) {
        println!("  window: {} .. {}", first.time, last.time);
    }

    // --- 5. F10 category + content ---
    println!("\n=== Test: fetch_company_info_category 600036 ===");
    let cats = client.fetch_company_info_category(Market::SH, "600036")?;
    println!("  got {} categories", cats.len());
    for c in cats.iter().take(6) {
        println!(
            "  {} -> {} start={} length={}",
            c.name, c.filename, c.start, c.length
        );
    }
    println!("\n=== Test: fetch_company_info 600036 公司概况 ===");
    let intro = client.fetch_company_info(Market::SH, "600036", Some("公司概况"))?;
    println!("  intro text: {} chars", intro.chars().count());
    for line in intro.lines().filter(|l| !l.trim().is_empty()).take(6) {
        println!("  | {line}");
    }

    println!("\nAll new-feature smoke tests passed!");
    Ok(())
}
