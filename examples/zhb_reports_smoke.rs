//! Live smoke for the zhb.zip report family: download → unpack → parse all
//! datasets, printing real row counts and sample rows. Run any time after
//! market close (the data date lags one trading day):
//! `cargo run --example zhb_reports_smoke`

use liang_tdx::client::TdxClient;
use liang_tdx::health::TdxServerHealth;
use std::sync::{Arc, RwLock};

fn main() -> anyhow::Result<()> {
    println!("Connecting to TDX server...");
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;
    println!("Connected!");

    let t0 = std::time::Instant::now();
    let zhb = client.fetch_zhb_reports()?;
    println!(
        "\nfetched + unpacked + parsed zhb.zip in {:?}",
        t0.elapsed()
    );
    println!("archive entries: {} ({} bytes total)", zhb.files.len(), {
        let mut n = 0;
        for v in zhb.files.values() {
            n += v.len();
        }
        n
    });

    println!("\n=== tdxzs.cfg: sector index defs ===");
    println!(
        "rows: {} (+{} in tdxzs3.cfg)",
        zhb.sector_indices.len(),
        zhb.sector_indices_ext.len()
    );
    for r in zhb.sector_indices.iter().take(3) {
        println!(
            "  {} -> {} (type {}/{}, ref {})",
            r.name, r.code, r.kind, r.sub_kind, r.ref_id
        );
    }

    println!("\n=== tdxbk.cfg: concept aliases ===");
    println!("rows: {}", zhb.sector_aliases.len());
    for r in zhb.sector_aliases.iter().take(3) {
        println!("  {} <-> {}", r.short, r.full);
    }

    println!("\n=== tdxstat.cfg: per-stock stats ===");
    println!("rows: {}", zhb.stock_stats.len());
    if let Some(s) = zhb.stock_stats.iter().find(|s| s.code == "000001") {
        println!(
            "  000001 @{}: PE-TTM {} change {}% 5d {}% YTD {}% div-yield {}%",
            s.date, s.pe_ttm, s.change_pct, s.chg_5d_pct, s.chg_ytd_pct, s.div_yield_pct
        );
    }

    println!("\n=== tdxstat2.cfg: money flow + block membership ===");
    println!("rows: {}", zhb.money_flows.len());
    if let Some(s) = zhb.money_flows.iter().find(|s| s.code == "000001") {
        println!(
            "  000001 @{}: amount {}万 prev {}万 block {} IPO价 {} 52w [{}~{}]",
            s.date,
            s.amount_wan,
            s.amount_prev_wan,
            s.block_index,
            s.ipo_price,
            s.low_52w,
            s.high_52w
        );
    }

    println!("\n=== xgsg.cfg: IPO subscriptions ===");
    println!("rows: {}", zhb.ipos.len());
    for r in zhb.ipos.iter().take(3) {
        println!(
            "  {} {} apply {} issue {}",
            r.code, r.name, r.apply_date, r.issue_price
        );
    }

    println!("\n=== spblock.dat: special blocks ===");
    println!("blocks: {}", zhb.special_blocks.len());
    let mut by_size: Vec<&liang_tdx::reports::SpecialBlock> = zhb.special_blocks.iter().collect();
    by_size.sort_by_key(|b| std::cmp::Reverse(b.codes.len()));
    for b in by_size.iter().take(6) {
        println!("  {}: {} members", b.name, b.codes.len());
    }

    // Light live assertions (row counts from the 2026-11-03 capture; the
    // exact numbers drift with the market, so assert order of magnitude).
    assert!(
        zhb.sector_indices.len() > 500,
        "tdxzs.cfg unexpectedly small"
    );
    assert!(zhb.stock_stats.len() > 7000, "tdxstat.cfg not market-wide");
    assert_eq!(zhb.stock_stats.len(), zhb.money_flows.len());
    assert!(
        zhb.special_blocks
            .iter()
            .any(|b| b.name == "中证2000" && b.codes.len() >= 2000)
    );
    assert!(!zhb.files.is_empty());

    println!("\nzhb reports smoke passed!");
    Ok(())
}
