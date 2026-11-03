//! Handshake-family probe: does the injoyai/tdx (Go) connection style still
//! work on post-2026-09-10 servers?
//!
//! injoyai/tdx connects with a SINGLE `TypeConnect 0x000D` frame
//! (`0c 02 18 93 00 01 03 00 03 00 0d 00 01` — same family as our setup
//! packet #1, older MsgID 0x00931802 vs our 0x00941802) and never sends the
//! `0x0FDB` "tdxlevel" auth. Our fix for the 2026-09-10 change added the
//! `0x0FDB` packet as setup #2. This probe runs the 2x2 matrix:
//!
//!   handshake: [injoyai single 0x000D] vs [our 0x000D + 0x0FDB tdxlevel]
//!   kline MsgID: [version marker 0x01007b18] vs [plain counter 1]
//!
//! and reports, per combination, whether a kline request returns bars or the
//! empty-body signature (`20 03`). Result recorded in
//! `docs/injoyai-comparison.md` appendix.
//!
//! Run: `cargo run --example handshake_probe`

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// injoyai/tdx MConnect.Frame() bytes (frame.go captured example:
/// `0c 02189300 01 0300 0300 0d00 01`).
const INJOYAI_CONNECT: &[u8] = &[
    0x0c, 0x02, 0x18, 0x93, 0x00, 0x01, 0x03, 0x00, 0x03, 0x00, 0x0d, 0x00, 0x01,
];

/// Our liang-tdx setup packet #2 (`0c03` tdxlevel auth, 42B).
const TDXLEVEL: &[u8] = &[
    0x0c, 0x03, 0x18, 0x99, 0x00, 0x01, 0x20, 0x00, 0x20, 0x00, 0xdb, 0x0f, 0x74, 0x64, 0x78, 0x6c,
    0x65, 0x76, 0x65, 0x6c, 0x00, 0x00, 0x00, 0x29, 0x5c, 0xf7, 0x40, 0x11, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05,
];

/// Kline request bytes for 600036 daily x10, with a swappable MsgID field
/// (bytes 1..5). Built by `protocol::build_kline_request`, then the MsgID is
/// rewritten for the "plain counter" variant (injoyai never sends version
/// markers — their frames use an atomic counter starting at 1).
fn kline_request(msg_id: u32) -> Vec<u8> {
    let mut pkg = liang_tdx::protocol::build_kline_request(1, "600036", 4, 0, 10);
    pkg[1..5].copy_from_slice(&msg_id.to_le_bytes());
    pkg
}

fn connect(host: &str) -> Option<TcpStream> {
    use std::net::ToSocketAddrs;
    let addr = (host, 7709).to_socket_addrs().ok()?.next()?;
    let s = TcpStream::connect_timeout(&addr, Duration::from_secs(3)).ok()?;
    s.set_read_timeout(Some(Duration::from_millis(1500))).ok()?;
    s.set_write_timeout(Some(Duration::from_secs(3))).ok()?;
    Some(s)
}

/// Read one framed response (16B header + zip body); hexdump head on return.
fn read_frame(stream: &mut TcpStream) -> Vec<u8> {
    let mut hdr = [0u8; 16];
    if stream.read_exact(&mut hdr).is_err() {
        return Vec::new();
    }
    let zip = u16::from_le_bytes([hdr[12], hdr[13]]) as usize;
    let mut body = vec![0u8; zip];
    if zip > 0 && stream.read_exact(&mut body).is_err() {
        return Vec::new();
    }
    let mut out = hdr.to_vec();
    out.extend_from_slice(&body);
    out
}

fn drain_all(stream: &mut TcpStream, secs: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 65536];
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    loop {
        if std::time::Instant::now() >= deadline {
            break;
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
    }
    buf
}

fn probe(host: &str, label: &str, with_tdxlevel: bool, msg_id: u32) -> (String, usize, usize) {
    let mut stream = match connect(host) {
        Some(s) => s,
        None => return ("connect-fail".into(), 0, 0),
    };
    // Handshake phase
    if stream.write_all(INJOYAI_CONNECT).is_err() {
        return ("write-fail".into(), 0, 0);
    }
    let conn_rsp = read_frame(&mut stream);
    if with_tdxlevel {
        if stream.write_all(TDXLEVEL).is_err() {
            return ("write-fail".into(), 0, 0);
        }
        let _ = read_frame(&mut stream);
    }
    // Request phase: kline for 600036
    let req = kline_request(msg_id);
    if stream.write_all(&req).is_err() {
        return ("write-fail".into(), conn_rsp.len(), 0);
    }
    let rsp = read_frame(&mut stream);
    let leftover = drain_all(&mut stream, 1).len();

    let head: String = rsp.iter().take(8).map(|b| format!("{b:02x}")).collect();
    // The empty-body signature: total response = 16B header with zip_size=2
    // and body `20 03`.
    let verdict = if rsp.len() == 18 && rsp[16] == 0x20 && rsp[17] == 0x03 {
        "EMPTY-BODY (rejected)".to_string()
    } else if rsp.is_empty() {
        "no-response".to_string()
    } else {
        format!("DATA ({})", head)
    };
    println!(
        "  {label:<34} -> {verdict:<24} conn_rsp={}B kline_rsp={}B leftover={}B",
        conn_rsp.len(),
        rsp.len(),
        leftover
    );
    (verdict, conn_rsp.len(), rsp.len())
}

/// Durability check: with ONLY the single injoyai 0x000D connect packet, fire
/// `n` sequential kline requests on one connection and count how many come
/// back with data vs the empty-body signature. Guards against "first request
/// works, then the connection gets degraded" behavior.
fn probe_durable(host: &str, n: usize) {
    let Some(mut stream) = connect(host) else {
        println!("  durable single-0x000D x{n}: connect-fail");
        return;
    };
    if stream.write_all(INJOYAI_CONNECT).is_err() {
        println!("  durable single-0x000D x{n}: write-fail");
        return;
    }
    let _ = read_frame(&mut stream);
    let req = kline_request(0x0100_7b18);
    let mut ok = 0usize;
    let mut empty = 0usize;
    for i in 0..n {
        if stream.write_all(&req).is_err() {
            break;
        }
        let rsp = read_frame(&mut stream);
        if rsp.len() == 18 && rsp[16] == 0x20 && rsp[17] == 0x03 {
            empty += 1;
        } else if !rsp.is_empty() {
            ok += 1;
        }
        std::thread::sleep(Duration::from_millis(150));
        let _ = i;
    }
    println!("  durable single-0x000D x{n}: {ok} data / {empty} empty-body");
}

fn main() {
    // One 2026-gen cloud server + one legacy server from HQ_SERVERS.
    let hosts: &[(&str, &str)] = &[
        ("2026-gen-01 (101.33.225.16)", "101.33.225.16"),
        ("2026-gen-38 (49.232.15.141)", "49.232.15.141"),
        ("legacy-sh-z1 (180.153.18.170)", "180.153.18.170"),
    ];
    for (label, host) in hosts {
        println!("== {label} ==");
        probe(host, "single 0x000D + marker kline", false, 0x0100_7b18);
        probe(host, "single 0x000D + counter kline", false, 1);
        probe(host, "0x000D + tdxlevel + marker", true, 0x0100_7b18);
        probe(host, "0x000D + tdxlevel + counter", true, 1);
        probe_durable(host, 8);
    }
}
