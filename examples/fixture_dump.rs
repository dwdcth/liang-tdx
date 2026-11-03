//! Dump raw response bodies as hex for embedding as regression fixtures
//! (Phase 1 hex-fixture asset program). Prints the DECOMPRESSED body hex of
//! current-day and history transaction responses. Paste the output into the
//! corresponding `#[cfg(test)]` blocks.
//!
//! Run: `cargo run --example fixture_dump`

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Setup packet #1 (`0c02` init, 13B) — same bytes as protocol::SETUP_CMD1.
const SETUP1: &[u8] = &[
    0x0c, 0x02, 0x18, 0x94, 0x00, 0x01, 0x03, 0x00, 0x03, 0x00, 0x0d, 0x00, 0x01,
];
/// Setup packet #2 (`0c03` tdxlevel auth, 42B) — same as protocol::SETUP_CMD2.
const SETUP2: &[u8] = &[
    0x0c, 0x03, 0x18, 0x99, 0x00, 0x01, 0x20, 0x00, 0x20, 0x00, 0xdb, 0x0f, 0x74, 0x64, 0x78, 0x6c,
    0x65, 0x76, 0x65, 0x6c, 0x00, 0x00, 0x00, 0x29, 0x5c, 0xf7, 0x40, 0x11, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05,
];

fn connect(host: &str) -> Option<TcpStream> {
    use std::net::ToSocketAddrs;
    let addr = (host, 7709).to_socket_addrs().ok()?.next()?;
    let s = TcpStream::connect_timeout(&addr, Duration::from_secs(3)).ok()?;
    s.set_read_timeout(Some(Duration::from_millis(2000))).ok()?;
    s.set_write_timeout(Some(Duration::from_secs(3))).ok()?;
    Some(s)
}

/// Handshake (2-packet, same as the lib) then one request; returns the
/// decompressed body as hex.
fn fetch_body_hex(host: &str, req: &[u8]) -> String {
    let Some(mut s) = connect(host) else {
        return String::new();
    };
    for pkt in [SETUP1, SETUP2] {
        if s.write_all(pkt).is_err() {
            return String::new();
        }
        let mut hdr = [0u8; 16];
        if s.read_exact(&mut hdr).is_err() {
            return String::new();
        }
        let n = u16::from_le_bytes([hdr[12], hdr[13]]) as usize;
        if n > 0 {
            let mut b = vec![0u8; n];
            if s.read_exact(&mut b).is_err() {
                return String::new();
            }
        }
    }
    if s.write_all(req).is_err() {
        return String::new();
    }
    let mut hdr = [0u8; 16];
    if s.read_exact(&mut hdr).is_err() {
        return String::new();
    }
    let zip = u16::from_le_bytes([hdr[12], hdr[13]]) as usize;
    let unzip = u16::from_le_bytes([hdr[14], hdr[15]]) as usize;
    let mut raw = vec![0u8; zip];
    if zip > 0 && s.read_exact(&mut raw).is_err() {
        return String::new();
    }
    if zip == unzip {
        return raw.iter().map(|b| format!("{b:02x}")).collect();
    }
    let mut decoder = flate2::read::ZlibDecoder::new(&raw[..]);
    let mut out = Vec::new();
    if decoder.read_to_end(&mut out).is_err() {
        return String::new();
    }
    out.iter().map(|b| format!("{b:02x}")).collect()
}

fn main() {
    let host = "101.33.225.16";
    // 当日逐笔 000001 SZ x6（盘后运行取当日收盘后的完整快照）
    let req_tx = liang_tdx::transaction::build_transaction_request(0, "000001", 0, 6);
    println!("TX_CUR_SZ_000001(6):");
    println!("{}", fetch_body_hex(host, &req_tx));
    // 历史逐笔 600000 SH @20261030 x6
    let req_htx =
        liang_tdx::transaction::build_history_transaction_request(1, "600000", 0, 6, 20261030);
    println!("TX_HIST_SH_600000(6):");
    println!("{}", fetch_body_hex(host, &req_htx));

    // ---- Phase 1 fixture expansion (G4): kline / quotes / xdxr / finance ----
    // 日线 600519 SH x6（f32 量额编码在位）
    let req_k = liang_tdx::protocol::build_kline_request(1, "600519", 4, 0, 6);
    println!("KLINE_DAILY_SH_600519(6):");
    println!("{}", fetch_body_hex(host, &req_k));
    // 批量五档 600519 SH + 000001 SZ
    let req_q = liang_tdx::protocol::build_quotes_request(&[(1, "600519"), (0, "000001")]);
    println!("QUOTES_SH600519_SZ000001:");
    println!("{}", fetch_body_hex(host, &req_q));
    // xdxr 600519 SH（除权除息事件表）
    let req_x = liang_tdx::protocol::build_xdxr_request(1, "600519");
    println!("XDXR_SH_600519:");
    println!("{}", fetch_body_hex(host, &req_x));
    // finance 600519 SH（30 字段快照）
    let req_f = liang_tdx::protocol::build_finance_request(1, "600519");
    println!("FINANCE_SH_600519:");
    println!("{}", fetch_body_hex(host, &req_f));
    // report-file 首块：zhb.zip / tdxhy.cfg @offset 0（0x06B9 帧复用）
    let req_r1 = liang_tdx::protocol::build_block_info_request("zhb.zip", 0);
    println!("REPORT_CHUNK_zhb.zip@0:");
    println!("{}", fetch_body_hex(host, &req_r1));
    let req_r2 = liang_tdx::protocol::build_block_info_request("tdxhy.cfg", 0);
    println!("REPORT_CHUNK_tdxhy.cfg@0:");
    println!("{}", fetch_body_hex(host, &req_r2));
}
