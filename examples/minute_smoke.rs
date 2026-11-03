//! 分时接口冒烟（任务 11-02-leigong-trading-system 待续清单 🟢 rustdx 移植）。
//!
//! 用 liang-tdx 正式分时接口真实拉数，对照三组已知锚点：
//! 1. **深度**：600519 IPO 日 2001-08-27 → 240 点、首价 ≈34.51
//!    （research/tdx-depth-probe.md §4 实测值）。
//! 2. **仲裁一致性**：600519 2026-09-02 的 11:30 块末价（minutes[119]）≈
//!    1295.12（validate_minute v2 报告 TDX 路径仲裁值，data-validation-raw-v2.log）。
//! 3. **内部互证**：同日 1m 路径 15 分钟块末价 vs TDX 15m K 线 close
//!    （两端点独立，均不复权，应逐块 ≤0.011）。
//! 4. **当日**：fetch_minute_time_data 非空，末价 vs 实时 quotes price。
//!
//! 运行（liang-server 目录）：`cargo run -p liang-tdx --example minute_smoke`

use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, anyhow};

use liang_tdx::client::TdxClient;
use liang_tdx::health::{SharedHealth, TdxServerHealth};
use liang_tdx::types::{KlineType, Market};

fn main() {
    if let Err(e) = run() {
        eprintln!("SMOKE FAIL: {e:#}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let health: SharedHealth = Arc::new(RwLock::new(None));
    *health.write().unwrap() = Some(TdxServerHealth::probe_all());
    let mut client = TdxClient::new().with_health(health.clone());
    client.connect().context("connect TDX")?;

    // ── 1. 深度：600519 IPO 当日（2001-08-27，probe 实测首价 34.51） ──
    let ipo = client
        .fetch_history_minute_time_data(Market::SH, "600519", 20010827)
        .context("fetch 600519 2001-08-27")?;
    let first = ipo.first().map(|b| b.price).context("ipo day empty")?;
    println!(
        "[1] 600519 2001-08-27: {} points, first={:.2} (probe ref 34.51)",
        ipo.len(),
        first
    );
    if ipo.len() != 240 || (first - 34.51).abs() > 0.011 {
        return Err(anyhow!(
            "ipo-day mismatch: {} points, first={first:.2} (expect 240 / 34.51)",
            ipo.len()
        ));
    }

    // ── 2. 仲裁一致性：600519 2026-09-02，minutes[119]（11:30 块末）≈1295.12 ──
    let day = client
        .fetch_history_minute_time_data(Market::SH, "600519", 20260902)
        .context("fetch 600519 2026-09-02")?;
    let m1130 = day
        .get(119)
        .map(|b| b.price)
        .context("2026-09-02 shorter than 120 minutes")?;
    println!(
        "[2] 600519 2026-09-02: {} points, min[119]@11:30={:.2} (v2 arbitration ref 1295.12)",
        day.len(),
        m1130
    );
    if day.len() != 240 || (m1130 - 1295.12).abs() > 0.011 {
        return Err(anyhow!(
            "arbitration mismatch: {} points, 11:30={m1130:.2} (expect 240 / 1295.12)",
            day.len()
        ));
    }

    // ── 3. 内部互证：同日 1m 路径块末价 vs TDX 15m K 线 close ──
    let bars15 = client
        .fetch_bars_date_range(
            Market::SH,
            "600519",
            KlineType::Min15,
            "2026-09-02",
            "2026-09-02",
        )
        .context("fetch 15m klines for 2026-09-02")?;
    println!(
        "[3] TDX 15m klines same day: {} bars — block-end cross-check:",
        bars15.len()
    );
    let n_blocks = day.len() / 15;
    if bars15.len() != n_blocks || n_blocks == 0 {
        return Err(anyhow!(
            "block count mismatch: {n_blocks} minute blocks vs {} 15m bars",
            bars15.len()
        ));
    }
    let mut worst = 0.0f64;
    let mut worst_at = "?";
    for (q, bar) in bars15.iter().take(n_blocks).enumerate() {
        let block_end = day[q * 15 + 14].price;
        let d = (block_end - bar.close).abs();
        if d > worst {
            worst = d;
            worst_at = bar.datetime.as_str();
        }
    }
    println!("    worst |1m-path-end − 15m-close| = {worst:.3} at {worst_at} (tol 0.011)");
    if worst > 0.011 {
        return Err(anyhow!(
            "1m-path vs 15m-kline inconsistent: worst={worst:.3}"
        ));
    }

    // ── 4. 当日：fetch_minute_time_data 非空 + 末价 vs 实时 quotes ──
    let today = client
        .fetch_minute_time_data(Market::SH, "600519")
        .context("fetch today minute-time 600519")?;
    let quotes = client
        .fetch_quotes(&[(Market::SH, "600519")])
        .context("fetch quotes 600519")?;
    let q = quotes.first().context("quotes empty")?;
    let last = today.last().map(|b| b.price).context("today empty")?;
    println!(
        "[4] today 600519: {} points, last={:.2} vs quote={:.2}",
        today.len(),
        last,
        q.price
    );
    if today.is_empty() || (last - q.price).abs() > 0.011 {
        return Err(anyhow!(
            "today inconsistent: {} points last={last:.2} quote={:.2}",
            today.len(),
            q.price
        ));
    }

    // ── 5. 深市parity：000001 当日 + 历史日 ──
    let sz = client
        .fetch_history_minute_time_data(Market::SZ, "000001", 20260902)
        .context("fetch 000001 2026-09-02")?;
    let sz_today = client
        .fetch_minute_time_data(Market::SZ, "000001")
        .context("fetch today minute-time 000001")?;
    println!(
        "[5] 000001 SZ: history {} pts, today {} pts — both non-empty: {}",
        sz.len(),
        sz_today.len(),
        !sz.is_empty() && !sz_today.is_empty()
    );
    if sz.len() != 240 || sz_today.is_empty() {
        return Err(anyhow!(
            "SZ parity failed: history {} pts, today {} pts",
            sz.len(),
            sz_today.len()
        ));
    }

    // ── 6. 当日响应格式分类（rustdx-evaluation §6 遗留问题收口） ──
    // 新两包握手下 0x0C1B 响应是 2026 新格式（code 锚点）还是旧格式？
    // 直接裸发请求看原始 body 头 11 字节（不走 fetch_minute_time_data 的
    // 回退路径，消除"数据其实来自历史分时回退"的歧义）。
    let host = health
        .read()
        .ok()
        .and_then(|g| g.as_ref().and_then(|r| r.sorted_indices.first().copied()))
        .map(|idx| liang_tdx::protocol::HQ_SERVERS[idx].1.to_string())
        .unwrap_or_else(|| liang_tdx::protocol::HQ_SERVERS[0].1.to_string());
    let mut stream = std::net::TcpStream::connect((host.as_str(), 7709u16))
        .with_context(|| format!("raw probe connect {host}:7709"))?;
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(8)))
        .ok();
    stream
        .set_write_timeout(Some(std::time::Duration::from_secs(8)))
        .ok();
    liang_tdx::protocol::send_setup(&mut stream).context("raw probe setup")?;
    let pkg = liang_tdx::minute::build_minute_time_request(1, "600519");
    let body = liang_tdx::protocol::send_recv(&mut stream, &pkg).context("raw probe send")?;
    let is_new = body.len() >= 11 && body[2..4] == [0, 0] && &body[5..11] == b"600519";
    println!(
        "[6] raw 0x0C1B via {host}: {} bytes, head={:02x?} → {}",
        body.len(),
        &body[..body.len().min(11)],
        if is_new {
            "2026 NEW format"
        } else {
            "legacy format"
        }
    );
    if body.len() < 4 {
        return Err(anyhow!(
            "raw minute-time response too short: {}",
            body.len()
        ));
    }
    let parsed = liang_tdx::minute::parse_minute_time_response(&body, "600519");
    println!(
        "    direct parse (no fallback): {} points, last={:.2}",
        parsed.len(),
        parsed.last().map(|b| b.price).unwrap_or(0.0)
    );
    if parsed.len() != today.len() {
        return Err(anyhow!(
            "direct parse {} pts vs client path {} pts — fallback ambiguity",
            parsed.len(),
            today.len()
        ));
    }

    println!("SMOKE PASS — all anchors consistent");
    Ok(())
}
