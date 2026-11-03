//! Live smoke for [`liang_tdx::persistent::TdxPersistentClient`] (v0.4.0).
//!
//! Watches 600519 (SH) + 000001 (SZ) level-1 quotes for 60s at a 3s
//! interval and prints the quote sequence, then reports the connection
//! stats. During trading hours price movement should be visible between
//! ticks; after close the assertions are: stable polling, single reused
//! connection (`handshakes == 1`), zero reconnects/degrades.
//!
//! ```bash
//! cargo run --example persistent_smoke
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use liang_tdx::health::TdxServerHealth;
use liang_tdx::persistent::TdxPersistentClient;
use liang_tdx::types::{Market, Quote};

fn main() -> anyhow::Result<()> {
    println!("Building persistent TDX client (probe + connect)...");
    let health: liang_tdx::health::SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let factory = liang_tdx::factory::TdxClientFactory::new(health);

    let client = TdxPersistentClient::new(factory);
    client.connect()?;
    println!(
        "Connected. state={:?} heartbeat every {:?}\n",
        client.state(),
        client.config().heartbeat_interval
    );

    let symbols = [(Market::SH, "600519"), (Market::SZ, "000001")];
    let ticks = Arc::new(AtomicU64::new(0));
    let price_changes = Arc::new(AtomicU64::new(0));
    let last_prices: Arc<RwLock<Vec<(String, f64)>>> = Arc::new(RwLock::new(Vec::new()));

    let t = ticks.clone();
    let ch = price_changes.clone();
    let lp = last_prices.clone();
    let handle = client.watch_quotes(
        &symbols,
        Duration::from_secs(3),
        move |quotes: &[Quote]| {
            let n = t.fetch_add(1, Ordering::Relaxed) + 1;
            let mut line = format!("[tick {n:>2}]");
            let mut changed = false;
            let mut snapshot = lp.write().unwrap();
            for q in quotes {
                line.push_str(&format!(
                    " {} price={:.2} vol={} bid1={:.2} ask1={:.2}",
                    q.code, q.price, q.volume, q.bid1, q.ask1
                ));
                if let Some((_, prev)) = snapshot.iter().find(|(c, _)| c == &q.code)
                    && (*prev - q.price).abs() > f64::EPSILON
                {
                    changed = true;
                }
            }
            *snapshot = quotes.iter().map(|q| (q.code.clone(), q.price)).collect();
            drop(snapshot);
            if changed {
                ch.fetch_add(1, Ordering::Relaxed);
                line.push_str("  <- price changed");
            }
            println!("{line}");
        },
    );

    std::thread::sleep(Duration::from_secs(60));
    handle.stop();

    let stats = client.stats();
    println!("\n=== persistent client stats after 60s ===");
    println!(
        "  watch ticks: {}   ticks with price change: {}",
        ticks.load(Ordering::Relaxed),
        price_changes.load(Ordering::Relaxed)
    );
    println!(
        "  requests={} handshakes={} reconnects={} degraded_fallbacks={} heartbeats={} establish_failures={}",
        stats.requests,
        stats.handshakes,
        stats.reconnects,
        stats.degraded_fallbacks,
        stats.heartbeats,
        stats.establish_failures
    );
    println!("  final state: {:?}", client.state());

    // Verdicts.
    assert_eq!(stats.handshakes, 1, "one long connection for the whole run");
    assert_eq!(
        stats.reconnects, 0,
        "no reconnect expected against a live server"
    );
    assert_eq!(stats.degraded_fallbacks, 0, "no degrade expected");
    assert_eq!(client.state(), liang_tdx::persistent::LinkState::Connected);
    let n = ticks.load(Ordering::Relaxed);
    assert!(n >= 18, "expected ~20 ticks at 3s, got {n}");

    if price_changes.load(Ordering::Relaxed) == 0 {
        println!(
            "NOTE: no price movement observed (market closed?) — polling stability + connection reuse verified."
        );
    } else {
        println!("OK: price movement visible between 3s ticks.");
    }
    println!("persistent_smoke PASSED");
    Ok(())
}
