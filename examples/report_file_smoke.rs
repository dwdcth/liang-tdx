//! Live smoke for the report-file family (0x06B9 chunked download on HQ
//! servers, pytdx `get_report_file` parity) and the industry-mapping
//! bonus (tdxhy.cfg). Run any time after market open:
//! `cargo run --example report_file_smoke`

use liang_tdx::client::TdxClient;
use liang_tdx::health::TdxServerHealth;
use liang_tdx::report_file;
use std::sync::{Arc, RwLock};

fn main() -> anyhow::Result<()> {
    println!("Connecting to TDX server...");
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;
    println!("Connected!");

    // --- 1. industry mapping: tdxhy.cfg via the client API (market-wide) ---
    println!("\n=== Test: fetch_industry_mapping (tdxhy.cfg) ===");
    let t0 = std::time::Instant::now();
    let rows = client.fetch_industry_mapping()?;
    println!(
        "  parsed {} industry-mapping rows in {:?}",
        rows.len(),
        t0.elapsed()
    );
    for want in ["600519", "000001", "601398", "300750"] {
        if let Some(r) = rows.iter().find(|r| r.code == want) {
            println!(
                "  {}({:?}): TDX industry={} Shenwan industry={}",
                r.code, r.market, r.tdx_hy, r.sw_hy
            );
        }
    }
    assert!(
        rows.len() > 4000,
        "expected market-wide tdxhy.cfg, got {} rows",
        rows.len()
    );

    // --- 2. report file: zhb.zip bundle (larger binary payload, ZIP magic) ---
    println!("\n=== Test: fetch_report_file zhb.zip ===");
    let t0 = std::time::Instant::now();
    let zhb = client.fetch_report_file(report_file::filenames::ZHB_ZIP)?;
    println!("  downloaded {} bytes in {:?}", zhb.len(), t0.elapsed());
    let zip_magic = zhb.first() == Some(&b'P') && zhb.get(1) == Some(&b'K');
    println!("  starts with ZIP magic (PK): {zip_magic}");
    assert!(zip_magic, "zhb.zip should start with PK\\x03\\x04");

    println!("\nReport-file smoke tests passed!");
    Ok(())
}
