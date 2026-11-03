//! TDX 逐笔成交（tick-level transaction）协议模块 — ported from rustdx
//! v1.7.0 (MIT), cross-checked against pytdx `get_transaction_data` /
//! `get_history_transaction_data` and injoyai/tdx `model_trade.go` /
//! `model_history_trade.go` (see `docs/injoyai-comparison.md` §4-A1).
//!
//! Source: <https://github.com/jackluo2012/rustdx> `src/tcp/stock/transaction.rs`
//! and `src/tcp/stock/history_transaction.rs` (crates.io `rustdx-complete`
//! 1.7.0). Adapted to liang-tdx conventions: defensive-empty parsing (same
//! convention as [`crate::minute`]), the [`crate::client::TdxClient`] retry
//! framework, and per-security price coefficients from the quotes table.
//!
//! Two endpoints:
//! - **当日逐笔** — pytdx `get_transaction_data`, cmd `0x0FC5`. Response:
//!   `num(u16)` then per tick `time(u16, h*60+m)` + **5 varints**
//!   (price delta / vol / num / buy_or_sell / reserved). Max 1800 per page.
//! - **历史逐笔** — pytdx `get_history_transaction_data`, cmd `0x0FB5`.
//!   Response: `num(u16) + skip(4)` then per tick `time(u16)` + **4 varints**
//!   (price delta / vol / buy_or_sell / reserved — no num field). Max 2000
//!   per page; live depth reaches back to ~2000-06 (rustdx 注释 20000609).
//!
//! Price reconstruction is identical in all three reference clients: prices
//! arrive as cumulative varint deltas in 分 (0.01 元) for stocks; funds/ETFs
//! carry one more decimal (injoyai divides by an extra 10), which is exactly
//! the quotes security-coefficient table — the decoder scales by that table.

use crate::minute::price_checked;
use crate::types::TransactionBar;

/// 当日逐笔请求包头（12B 固定，rustdx `Transaction::SEND`，同 pytdx）。
const TRANSACTION_PREFIX: [u8; 12] = [
    0x0c, 0x17, 0x08, 0x01, 0x01, 0x01, 0x0e, 0x00, 0x0e, 0x00, 0xc5, 0x0f,
];

/// 历史逐笔请求包头（12B 固定，rustdx `HistoryTransaction::SEND`，同 pytdx）。
const HISTORY_TRANSACTION_PREFIX: [u8; 12] = [
    0x0c, 0x01, 0x30, 0x01, 0x00, 0x01, 0x12, 0x00, 0x12, 0x00, 0xb5, 0x0f,
];

/// Server-side page caps observed by injoyai/tdx (client.go GetMinuteTrade /
/// GetHistoryMinuteTrade docstrings): 当日 1800 条/页，历史 2000 条/页.
pub const TRANSACTION_PAGE_MAX: u16 = 1800;
/// Page cap for the history endpoint (0x0FB5) — 2000 records per request.
pub const HISTORY_TRANSACTION_PAGE_MAX: u16 = 2000;

/// Build a 当日逐笔 request:
/// `prefix(12) + market(u16 LE) + code(6B) + start(u16) + count(u16)` = 24 bytes.
pub fn build_transaction_request(market: u8, code: &str, start: u16, count: u16) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(24);
    pkg.extend_from_slice(&TRANSACTION_PREFIX);
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    pkg.extend_from_slice(&pack_code(code));
    pkg.extend_from_slice(&start.to_le_bytes());
    pkg.extend_from_slice(&count.to_le_bytes());
    pkg
}

/// Build a 历史逐笔 request:
/// `prefix(12) + date(u32 LE) + market(u16 LE) + code(6B) + start(u16) + count(u16)`
/// = 28 bytes. Note the market here is 2 bytes (market + 0x00) — pytdx packs
/// `<IH6sHH` — unlike the 历史分时 request where market is a single byte.
pub fn build_history_transaction_request(
    market: u8,
    code: &str,
    start: u16,
    count: u16,
    date: u32,
) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(28);
    pkg.extend_from_slice(&HISTORY_TRANSACTION_PREFIX);
    pkg.extend_from_slice(&date.to_le_bytes());
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    pkg.extend_from_slice(&pack_code(code));
    pkg.extend_from_slice(&start.to_le_bytes());
    pkg.extend_from_slice(&count.to_le_bytes());
    pkg
}

/// Parse a 当日逐笔 response body: `num(u16)` + per tick `time(u16)` +
/// 5 varints (price delta / vol / num / buy_or_sell / reserved).
///
/// Defensive-empty on any inconsistency (truncation, price out of the sane
/// 0.01–100000 元 range, bytes not exhausted) — never garbage.
pub fn parse_transaction_response(body: &[u8], market: u8, code: &str) -> Vec<TransactionBar> {
    if body.len() < 2 {
        return Vec::new();
    }
    let num = u16::from_le_bytes([body[0], body[1]]) as usize;
    decode_ticks(body, 2, num, true, market, code).unwrap_or_default()
}

/// Parse a 历史逐笔 response body: `num(u16) + skip(4)` + per tick
/// `time(u16)` + 4 varints (price delta / vol / buy_or_sell / reserved).
pub fn parse_history_transaction_response(
    body: &[u8],
    market: u8,
    code: &str,
) -> Vec<TransactionBar> {
    if body.len() < 6 {
        return Vec::new();
    }
    let num = u16::from_le_bytes([body[0], body[1]]) as usize;
    decode_ticks(body, 6, num, false, market, code).unwrap_or_default()
}

/// Decode `num` ticks starting at `pos`. `with_num` selects the 当日 layout
/// (5 varints incl. the 成交单数 field) vs the 历史 layout (4 varints).
///
/// Mirrors the minute.rs validation discipline: all ticks decode, the byte
/// stream is (nearly) exhausted, and every reconstructed price falls inside
/// the sane range. Returns `None` on any violation.
fn decode_ticks(
    v: &[u8],
    pos: usize,
    num: usize,
    with_num: bool,
    market: u8,
    code: &str,
) -> Option<Vec<TransactionBar>> {
    let coeff = crate::protocol::security_coefficient(market, code);
    let mut pos = pos;
    let mut out = Vec::with_capacity(num.min(HISTORY_TRANSACTION_PAGE_MAX as usize + 1));
    let mut last_price = 0i64;
    for _ in 0..num {
        if pos + 2 > v.len() {
            return None;
        }
        let minutes = u16::from_le_bytes([v[pos], v[pos + 1]]) as u32;
        pos += 2;
        let hour = minutes / 60;
        let minute = minutes % 60;

        let price_raw = price_checked(v, &mut pos)?;
        let vol = price_checked(v, &mut pos)?;
        let num_field = if with_num {
            price_checked(v, &mut pos)?
        } else {
            0
        };
        let buy_or_sell = price_checked(v, &mut pos)?;
        let _reserved = price_checked(v, &mut pos)?;

        last_price += price_raw as i64;
        let price = last_price as f64 * coeff;
        if !(0.01..=100_000.0).contains(&price) {
            return None;
        }

        out.push(TransactionBar {
            time: format!("{hour:02}:{minute:02}"),
            price,
            vol,
            num: num_field,
            buy_or_sell,
        });
    }
    // Byte-stream exhaustion check (same tolerance as minute.rs: a few
    // trailing bytes are tolerated, a large remainder means desync).
    if pos + 8 < v.len() {
        return None;
    }
    Some(out)
}

/// Pack a stock code into exactly 6 bytes (ASCII, zero-padded) — same
/// convention as the private `pack_code` in [`crate::protocol`].
fn pack_code(code: &str) -> [u8; 6] {
    let mut buf = [0u8; 6];
    let bytes = code.as_bytes();
    let len = bytes.len().min(6);
    buf[..len].copy_from_slice(&bytes[..len]);
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── 请求构造（字节布局锁定，rustdx/pytdx 同款包头） ──

    #[test]
    fn build_transaction_request_layout() {
        let pkg = build_transaction_request(0, "000001", 0, 20);
        assert_eq!(pkg.len(), 24);
        assert_eq!(
            &pkg[0..12],
            &[
                0x0c, 0x17, 0x08, 0x01, 0x01, 0x01, 0x0e, 0x00, 0x0e, 0x00, 0xc5, 0x0f
            ]
        );
        assert_eq!(&pkg[12..14], &[0x00, 0x00], "SZ market=0 as u16 LE");
        assert_eq!(&pkg[14..20], b"000001");
        assert_eq!(&pkg[20..22], &[0x00, 0x00], "start=0");
        assert_eq!(&pkg[22..24], &[0x14, 0x00], "count=20");
        // SH market=1
        assert_eq!(
            &build_transaction_request(1, "600000", 20, 50)[12..14],
            &[0x01, 0x00]
        );
    }

    #[test]
    fn build_history_transaction_request_layout() {
        let pkg = build_history_transaction_request(0, "000001", 20, 50, 20260901);
        assert_eq!(pkg.len(), 28);
        assert_eq!(
            &pkg[0..12],
            &[
                0x0c, 0x01, 0x30, 0x01, 0x00, 0x01, 0x12, 0x00, 0x12, 0x00, 0xb5, 0x0f
            ]
        );
        assert_eq!(&pkg[12..16], &20260901u32.to_le_bytes());
        assert_eq!(&pkg[16..18], &[0x00, 0x00], "market u16 LE");
        assert_eq!(&pkg[18..24], b"000001");
        assert_eq!(&pkg[24..26], &20u16.to_le_bytes());
        assert_eq!(&pkg[26..28], &50u16.to_le_bytes());
    }

    // ── 解析（合成样本，字节模式与 rustdx test_parse_two_ticks 同源） ──

    /// varint 编码助手：+900 = [0x84, 0x0e]，+100 = [0xa4, 0x01]，0 = [0x00]。
    #[test]
    fn parse_transaction_current_day_two_ticks() {
        // num=2；tick1: 09:30(570=0x023a) +900,100,3,0,0；tick2: 09:31 +50,80,5,1,0
        let mut v = vec![0x02, 0x00];
        v.extend_from_slice(&[0x3a, 0x02]); // 570 → 09:30
        v.extend_from_slice(&[0x84, 0x0e, 0xa4, 0x01, 0x03, 0x00, 0x00]);
        v.extend_from_slice(&[0x3b, 0x02]); // 571 → 09:31
        v.extend_from_slice(&[0x32, 0x90, 0x01, 0x05, 0x01, 0x00]);
        let ticks = parse_transaction_response(&v, 1, "600000");
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0].time, "09:30");
        assert_eq!(ticks[0].price, 9.0, "+900 varint × 0.01 系数 = 9.00 元");
        assert_eq!(ticks[0].vol, 100);
        assert_eq!(ticks[0].num, 3);
        assert_eq!(ticks[0].buy_or_sell, 0);
        assert_eq!(ticks[1].time, "09:31");
        assert_eq!(ticks[1].price, 9.5);
        assert_eq!(ticks[1].buy_or_sell, 1);
    }

    #[test]
    fn parse_history_transaction_two_ticks() {
        // num=2 + skip(4)；与 rustdx history test_parse_two_ticks 同款字节。
        let mut v = vec![0x02, 0x00, 0x00, 0x00, 0x00, 0x00];
        v.extend_from_slice(&[0x3a, 0x02]); // 09:30
        v.extend_from_slice(&[0x84, 0x0e, 0xa4, 0x01, 0x00, 0x00]); // +900, 100, 0, 0
        v.extend_from_slice(&[0x3b, 0x02]); // 09:31
        v.extend_from_slice(&[0x32, 0x90, 0x01, 0x01, 0x00]); // +50, 80, 1, 0
        let ticks = parse_history_transaction_response(&v, 0, "000001");
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0].time, "09:30");
        assert_eq!(ticks[0].price, 9.0);
        assert_eq!(ticks[0].vol, 100);
        assert_eq!(ticks[0].num, 0, "历史逐笔无成交单数字段");
        assert_eq!(ticks[1].price, 9.5);
        assert_eq!(ticks[1].buy_or_sell, 1);
    }

    /// ETF/基金价格系数 0.001：同一 varint 流在基金代码下多一位小数。
    #[test]
    fn parse_fund_uses_milli_yuan_coefficient() {
        let mut v = vec![0x01, 0x00];
        v.extend_from_slice(&[0x3a, 0x02]);
        v.extend_from_slice(&[0x84, 0x0e, 0xa4, 0x01, 0x00, 0x00, 0x00]); // +900 → 0.9 元
        let ticks = parse_transaction_response(&v, 0, "159915");
        assert_eq!(ticks.len(), 1);
        assert!((ticks[0].price - 0.9).abs() < 1e-9);
    }

    /// 防御性约定：声明 num=10 但字节不足 → 空；尾部残留过多 → 空；短体 → 空。
    #[test]
    fn parse_truncated_and_desynced_returns_empty() {
        let mut v = vec![0x0a, 0x00];
        v.extend_from_slice(&[0x84, 0x0e, 0x64]);
        assert!(parse_transaction_response(&v, 1, "600000").is_empty());

        let mut h = vec![0x0a, 0x00, 0x00, 0x00, 0x00, 0x00];
        h.extend_from_slice(&[0x84, 0x0e, 0xa4, 0x01]);
        assert!(parse_history_transaction_response(&h, 0, "000001").is_empty());

        assert!(parse_transaction_response(&[], 1, "600000").is_empty());
        assert!(parse_history_transaction_response(&[0x01], 0, "000001").is_empty());
    }

    /// 价格越界（>10 万元）→ 解码失败返回空。
    #[test]
    fn parse_price_out_of_range_returns_empty() {
        // 累计价 200000 元：raw = 20_000_000 → varint [0x80, 0xb4, 0x89, 0x13]
        let mut v = vec![0x01, 0x00];
        v.extend_from_slice(&[0x3a, 0x02]);
        v.extend_from_slice(&[0x80, 0xb4, 0x89, 0x13, 0x00, 0x00, 0x00, 0x00]);
        assert!(parse_transaction_response(&v, 1, "600000").is_empty());
    }

    // ── 2026-11-03 实抓回归（fixture_dump.rs 采集，2026主站01） ──

    fn hex_to_bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    /// 深市 000001 平安银行，当日逐笔最新 6 笔（盘后定价成交时段 15:24–15:29，
    /// buy_or_sell=5 —— rustdx 注释的 2026-09 异常方向值，实测为盘后定价成交）。
    /// 首笔价格差分 1177 分 = 11.77 元（当日收盘价）。
    #[test]
    fn parse_current_day_live_fixture_sz_000001() {
        let hex = "06009c039912060105009e0300140105009f03000a010500a0030005010500a0030005010500a1030009010500";
        let ticks = parse_transaction_response(&hex_to_bytes(hex), 0, "000001");
        assert_eq!(ticks.len(), 6, "must decode all 6 ticks");
        assert_eq!(ticks[0].time, "15:24");
        assert!(
            (ticks[0].price - 11.77).abs() < 1e-9,
            "首笔差分即绝对价 11.77"
        );
        assert_eq!(ticks[0].vol, 6);
        assert_eq!(ticks[0].num, 1, "当日逐笔带成交单数字段");
        assert_eq!(ticks[0].buy_or_sell, 5, "盘后定价成交方向值 5");
        // 后续笔价格差分全 0 → 全部维持 11.77。
        assert!(ticks.iter().all(|t| (t.price - 11.77).abs() < 1e-9));
        assert!(ticks.iter().all(|t| t.buy_or_sell == 5));
        assert_eq!(ticks[5].time, "15:29");
    }

    /// 沪市 600000 浦发银行，历史逐笔 @20261030 最新 6 笔（收盘集合竞价时段
    /// 15:21–15:26，方向值 5）。首笔差分 1002 分 = 10.02 元；历史布局 num+skip4
    /// + 4 varints（无成交单数）。
    #[test]
    fn parse_history_live_fixture_sh_600000() {
        let hex = "06000ad71f419903aa0f0a05009903000605009a03000905009a03000105009b03000905009e0300060500";
        let ticks = parse_history_transaction_response(&hex_to_bytes(hex), 1, "600000");
        assert_eq!(ticks.len(), 6, "must decode all 6 ticks");
        assert_eq!(ticks[0].time, "15:21");
        assert!((ticks[0].price - 10.02).abs() < 1e-9);
        assert_eq!(ticks[0].vol, 10);
        assert_eq!(ticks[0].num, 0, "历史逐笔无成交单数字段");
        assert_eq!(ticks[0].buy_or_sell, 5);
        assert_eq!(ticks[1].time, "15:21", "同分钟可有多笔");
        assert_eq!(ticks[5].time, "15:26");
        assert!(ticks.iter().all(|t| (t.price - 10.02).abs() < 1e-9));
    }
}
