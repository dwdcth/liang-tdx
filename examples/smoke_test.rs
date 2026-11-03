use liang_tdx::client::TdxClient;
use liang_tdx::health::TdxServerHealth;
use liang_tdx::types::{KlineType, Market};
use std::sync::{Arc, RwLock};

fn main() -> anyhow::Result<()> {
    println!("Connecting to TDX server...");
    // Health-sort first: the raw HQ_SERVERS head contains servers that are
    // unreachable from some networks, and plain connect() only tries the
    // first few entries (same pattern as depth_probe).
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;
    println!("Connected!");

    // Test 1: Fetch daily K-line for 600036 (招商银行)
    println!("\n=== Test: fetch_bars 600036 daily ===");
    let bars = client.fetch_bars(Market::SH, "600036", KlineType::Daily, 0, 10)?;
    println!("Got {} bars", bars.len());
    for bar in bars.iter().take(3) {
        println!(
            "  {} O={:.2} H={:.2} L={:.2} C={:.2} V={:.0}",
            bar.datetime, bar.open, bar.high, bar.low, bar.close, bar.volume
        );
    }

    // Test 2: Fetch stock list (SH, first page)
    println!("\n=== Test: fetch_stock_list SH ===");
    let stocks = client.fetch_stock_list(Market::SH, 0)?;
    println!("Got {} stocks", stocks.len());
    for s in stocks.iter().take(5) {
        println!("  {} {} (pre_close={:.2})", s.code, s.name, s.pre_close);
    }

    // Test 3: Fetch real-time quotes for 600036
    println!("\n=== Test: fetch_quotes 600036 ===");
    let quotes = client.fetch_quotes(&[(Market::SH, "600036")])?;
    println!("Got {} quotes", quotes.len());
    for q in &quotes {
        println!(
            "  {} price={:.2} open={:.2} high={:.2} low={:.2} vol={}",
            q.code, q.price, q.open, q.high, q.low, q.volume
        );
    }

    // Test 4: Fetch ex-dividend for 600036
    println!("\n=== Test: fetch_xdxr 600036 ===");
    let xdxr = client.fetch_xdxr(Market::SH, "600036")?;
    println!("Got {} xdxr events", xdxr.len());
    for x in xdxr.iter().take(3) {
        println!(
            "  {}-{:02}-{:02} cat={} fenhong={:?} songzhuangu={:?}",
            x.year, x.month, x.day, x.category, x.fenhong, x.songzhuangu
        );
    }

    // Test 5: Fetch finance for 600036
    println!("\n=== Test: fetch_finance 600036 ===");
    let fin = client.fetch_finance(Market::SH, "600036")?;
    println!(
        "  code={} liutongguben={:.0} zongguben={:.0} jingzichan={:.2} meigujingzichan={:.2}",
        fin.code, fin.liutongguben, fin.zongguben, fin.jingzichan, fin.meigujingzichan
    );

    // Test 6: Date-range fetch
    println!("\n=== Test: fetch_bars_date_range 600036 2024-01-01 to 2024-03-01 ===");
    let range_bars = client.fetch_bars_date_range(
        Market::SH,
        "600036",
        KlineType::Daily,
        "2024-01-01",
        "2024-03-01",
    )?;
    println!("Got {} bars in date range", range_bars.len());
    if !range_bars.is_empty() {
        println!(
            "  First: {} C={:.2}",
            range_bars.first().unwrap().datetime,
            range_bars.first().unwrap().close
        );
        println!(
            "  Last:  {} C={:.2}",
            range_bars.last().unwrap().datetime,
            range_bars.last().unwrap().close
        );
    }

    // Test: Fetch index K-line (上证指数 daily) — index parser path
    // (decodes up/down counts); the market snapshot depends on it.
    println!("\n=== Test: fetch_index_bars 000001 (上证指数) daily ===");
    let idx = client.fetch_index_bars(Market::SH, "000001", KlineType::Daily, 0, 5)?;
    println!("Got {} index bars", idx.len());
    for b in idx.iter().take(3) {
        println!(
            "  {} C={:.2} V={:.0} up={} down={}",
            b.datetime,
            b.close,
            b.volume,
            b.up_count.unwrap_or(0),
            b.down_count.unwrap_or(0)
        );
    }

    println!("\nAll tests passed!");
    Ok(())
}
