//! Protocol-variant probe for the 2026-09 TDX server-side protocol change.
//!
//! Background: since 2026-09-10 TDX servers reject the old pytdx/tdxpy
//! protocol for kline/quotes (empty 2-byte body `[0x20,0x03]`). Community
//! reverse-engineering (ShanNing-YU/a-share-tdxdata) identified:
//!   1. new setup handshake: `0c02` (13B) + `0c03` tdxlevel (42B)
//!      replacing the old 3-packet tdxpy setup;
//!   2. kline request version marker `0x01016408` -> `0x01007b18`;
//!   3. vol/amount in kline/quotes responses now little-endian f32
//!      (old protocol: u32 + log-decode).
//!
//! This probe empirically verifies each combination against new-gen and
//! legacy servers, then hexdumps raw responses so frame-header layout and
//! value encodings can be read off the wire. Read-only; no lib changes.
//!
//! Run: `cargo run -p liang-tdx --example protocol_probe`

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// New-generation init packet (tdxdata C02, 13B).
const NEW_C02: &[u8] = &[
    0x0c, 0x02, 0x18, 0x94, 0x00, 0x01, 0x03, 0x00, 0x03, 0x00, 0x0d, 0x00, 0x01,
];
/// New-generation tdxlevel auth (tdxdata C03, 42B, verbatim from capture).
const NEW_C03: &[u8] = &[
    0x0c, 0x03, 0x18, 0x99, 0x00, 0x01, 0x20, 0x00, 0x20, 0x00, 0xdb, 0x0f, 0x74, 0x64, 0x78, 0x6c,
    0x65, 0x76, 0x65, 0x6c, 0x00, 0x00, 0x00, 0x29, 0x5c, 0xf7, 0x40, 0x11, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05,
];
/// Old tdxpy 3-packet setup (what liang-tdx sends today).
const OLD_SETUP: [&[u8]; 3] = [
    &[
        0x0c, 0x02, 0x18, 0x93, 0x00, 0x01, 0x03, 0x00, 0x03, 0x00, 0x0d, 0x00, 0x01,
    ],
    &[
        0x0c, 0x02, 0x18, 0x94, 0x00, 0x01, 0x03, 0x00, 0x03, 0x00, 0x0d, 0x00, 0x02,
    ],
    &[
        0x0c, 0x03, 0x18, 0x99, 0x00, 0x01, 0x20, 0x00, 0x20, 0x00, 0xdb, 0x0f, 0xd5, 0xd0, 0xc9,
        0xcc, 0xd6, 0xa4, 0xa8, 0xaf, 0x00, 0x00, 0x00, 0x8f, 0xc2, 0x25, 0x40, 0x13, 0x00, 0x00,
        0xd5, 0x00, 0xc9, 0xcc, 0xbd, 0xf0, 0xd7, 0xea, 0x00, 0x00, 0x00, 0x02,
    ],
];

const OLD_KLINE_MARKER: u32 = 0x0101_6408;
const NEW_KLINE_MARKER: u32 = 0x0100_7b18;

fn drain(stream: &mut TcpStream, secs: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 65536];
    let start = std::time::Instant::now();
    let mut deadline = start + Duration::from_secs(secs);
    loop {
        if std::time::Instant::now() >= deadline {
            break;
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if !buf.is_empty() {
                    // tail window: once first bytes arrive, allow 400ms more
                    deadline = deadline.min(std::time::Instant::now() + Duration::from_millis(400));
                }
            }
            Err(_) => break,
        }
    }
    buf
}

fn connect(host: &str) -> Option<TcpStream> {
    use std::net::ToSocketAddrs;
    let addr = (host, 7709).to_socket_addrs().ok()?.next()?;
    let s = TcpStream::connect_timeout(&addr, Duration::from_secs(3)).ok()?;
    s.set_read_timeout(Some(Duration::from_millis(500))).ok()?;
    s.set_write_timeout(Some(Duration::from_secs(3))).ok()?;
    Some(s)
}

fn do_setup(stream: &mut TcpStream, new_style: bool) -> bool {
    if new_style {
        for pkt in [NEW_C02, NEW_C03] {
            if stream.write_all(pkt).is_err() {
                return false;
            }
            let _ = drain(stream, 1);
        }
        true
    } else {
        for pkt in OLD_SETUP {
            if stream.write_all(pkt).is_err() {
                return false;
            }
            let _ = drain(stream, 1);
        }
        true
    }
}

/// kline request with parameterized version marker (otherwise identical to
/// protocol::build_kline_request).
fn kline_req(marker: u32, market: u8, code: &str, category: u8, start: u16, count: u16) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(44);
    pkg.extend_from_slice(&0x010Cu16.to_le_bytes());
    pkg.extend_from_slice(&marker.to_le_bytes());
    pkg.extend_from_slice(&0x1Cu16.to_le_bytes());
    pkg.extend_from_slice(&0x1Cu16.to_le_bytes());
    pkg.extend_from_slice(&0x052Du16.to_le_bytes());
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    pkg.extend_from_slice(code.as_bytes());
    pkg.extend_from_slice(&(category as u16).to_le_bytes());
    pkg.extend_from_slice(&1u16.to_le_bytes());
    pkg.extend_from_slice(&start.to_le_bytes());
    pkg.extend_from_slice(&count.to_le_bytes());
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg.extend_from_slice(&0u16.to_le_bytes());
    pkg
}

fn quotes_req(market: u8, code: &str) -> Vec<u8> {
    let pkgdatalen = 7u16 + 12;
    let mut pkg = Vec::new();
    pkg.extend_from_slice(&0x010Cu16.to_le_bytes());
    pkg.extend_from_slice(&0x02006320u32.to_le_bytes());
    pkg.extend_from_slice(&pkgdatalen.to_le_bytes());
    pkg.extend_from_slice(&pkgdatalen.to_le_bytes());
    pkg.extend_from_slice(&0x05053Eu32.to_le_bytes());
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg.extend_from_slice(&0u16.to_le_bytes());
    pkg.extend_from_slice(&1u16.to_le_bytes());
    pkg.push(market);
    pkg.extend_from_slice(code.as_bytes());
    pkg
}

fn req(stream: &mut TcpStream, pkt: &[u8]) -> Vec<u8> {
    if stream.write_all(pkt).is_err() {
        return Vec::new();
    }
    drain(stream, 2)
}

fn hex_prefix(buf: &[u8], n: usize) -> String {
    buf.iter()
        .take(n)
        .map(|b| format!("{:02x}", b))
        .collect::<Vec<_>>()
        .join(" ")
}

fn summarize(label: &str, buf: &[u8]) {
    if buf.is_empty() {
        println!("    {label}: <EMPTY / no response>");
        return;
    }
    let has_zlib = buf.windows(2).any(|w| w == [0x78, 0x9c]);
    println!(
        "    {label}: {} B, head=[{}] zlib={}",
        buf.len(),
        hex_prefix(buf, 24),
        has_zlib
    );
}

/// Decode a single-stock quotes frame with the pytdx-inherited varint
/// ladder, printing the amount field under both encodings (f32 vs u32)
/// plus bid/ask1 so the layout can be verified against known magnitudes.
fn dump_quotes(frame: &[u8]) {
    if frame.len() < 16 {
        println!("    [quotes frame too short]");
        return;
    }
    let body = &frame[16..];
    let get_price = |d: &[u8], mut p: usize| -> (i64, usize) {
        let first = d[p];
        let mut v = (first & 0x3F) as i64;
        let sign = first & 0x40 != 0;
        let mut bit = 6usize;
        p += 1;
        if first & 0x80 != 0 {
            loop {
                let b = d[p];
                p += 1;
                v += ((b & 0x7F) as i64) << bit;
                bit += 7;
                if b & 0x80 == 0 {
                    break;
                }
            }
        }
        (if sign { -v } else { v }, p)
    };
    // body layout (same as old pytdx): 2B prefix + u16 num + per stock:
    // market(1) code(6) active1(2) + price ladder
    let num = u16::from_le_bytes([body[2], body[3]]) as usize;
    println!("    quotes num={num}");
    let mut pos = 4;
    for _ in 0..num.min(2) {
        let market = body[pos];
        let code = String::from_utf8_lossy(&body[pos + 1..pos + 7]).to_string();
        pos += 9;
        let mut f = Vec::new();
        for _ in 0..9 {
            let (v, np) = get_price(body, pos);
            f.push(v);
            pos = np;
        }
        // f[0]=price_base, f[1]=last_close_diff, f[2]=open, f[3]=high,
        // f[4]=low, f[5..6]=rev, f[7]=vol, f[8]=cur_vol
        let amt_f32 = f32::from_le_bytes(body[pos..pos + 4].try_into().unwrap());
        let amt_u32 = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let (s_vol, p1) = get_price(body, pos);
        let (b_vol, p2) = get_price(body, p1);
        let (_r2, p3) = get_price(body, p2);
        let (_r3, p4) = get_price(body, p3);
        pos = p4;
        let (bid1, p5) = get_price(body, pos);
        let (ask1, p6) = get_price(body, p5);
        pos = p6;
        let base = f[0];
        println!(
            "    mkt={} {} price={:.2} last_close={:.2} open={:.2} high={:.2} low={:.2} vol={} cur_vol={} s_vol={} b_vol={} bid1={:.2} ask1={:.2}",
            market,
            code,
            base as f64 / 100.0,
            (base + f[1]) as f64 / 100.0,
            (base + f[2]) as f64 / 100.0,
            (base + f[3]) as f64 / 100.0,
            (base + f[4]) as f64 / 100.0,
            f[7],
            f[8],
            s_vol,
            b_vol,
            (base + bid1) as f64 / 100.0,
            (base + ask1) as f64 / 100.0
        );
        println!(
            "      amount: f32={:.0} vs u32={} (f32 expected ~vol*price)",
            amt_f32, amt_u32
        );
    }
}

fn main() {
    // (label, host, is_new_gen) — 2 new-gen IPs (one shared with mootdx list),
    // 1 legacy IP that previously answered setup but gave empty klines.
    let servers: &[(&str, &str)] = &[
        ("new-gen 101.35.121.35", "101.35.121.35"),
        ("new-gen 110.41.147.114", "110.41.147.114"),
        ("legacy   180.153.18.170", "180.153.18.170"),
    ];

    for (setup_new, setup_name) in [(true, "new 0c02+0c03"), (false, "old 3-pkt")] {
        for (marker, marker_name) in [
            (NEW_KLINE_MARKER, "marker=187b0001"),
            (OLD_KLINE_MARKER, "marker=08640101"),
        ] {
            println!("== setup={setup_name} kline {marker_name} ==");
            for (sname, host) in servers {
                let Some(mut s) = connect(host) else {
                    println!("  {sname}: connect FAILED");
                    continue;
                };
                if !do_setup(&mut s, setup_new) {
                    println!("  {sname}: setup write FAILED");
                    continue;
                }
                let daily = req(&mut s, &kline_req(marker, 1, "600519", 9, 0, 10));
                let m15 = req(&mut s, &kline_req(marker, 1, "600519", 1, 0, 10));
                println!("  {sname}:");
                summarize("daily", &daily);
                summarize("m15  ", &m15);
            }
        }
    }

    // Deep-dive on the first new-gen server with the new setup: quotes +
    // finance + a 800-bar m15 request, plus full kline body dump for manual
    // encoding verification (vol/amount f32 vs u32).
    println!("== deep dive: new setup on 101.35.121.35 ==");
    if let Some(mut s) = connect("101.35.121.35") {
        let c02rsp = req(&mut s, NEW_C02);
        let c03rsp = req(&mut s, NEW_C03);
        summarize("C02 rsp", &c02rsp);
        summarize("C03 rsp", &c03rsp);
        {
            let q = req(&mut s, &quotes_req(1, "600519"));
            summarize("quotes", &q);
            dump_quotes(&q);
            let fin = req(
                &mut s,
                &[
                    0x0c, 0x1f, 0x18, 0x76, 0x00, 0x01, 0x0b, 0x00, 0x0b, 0x00, 0x10, 0x00, 0x01,
                    0x00, 0x01, b'6', b'0', b'0', b'5', b'1', b'9',
                ],
            );
            summarize("finance", &fin);
            let big = req(&mut s, &kline_req(NEW_KLINE_MARKER, 1, "600519", 1, 0, 800));
            summarize("m15 x800", &big);
            if !big.is_empty() {
                println!("    full hex (first 128B): [{}]", hex_prefix(&big, 128));
                dump_bars(&big);
            }
        }
    }
}

/// Decompress (if needed) a raw kline frame and decode the first bars,
/// printing vol/amount under BOTH encodings (new f32 vs old u32 log-decode)
/// so the magnitude sanity-check is visible on the wire data itself.
fn dump_bars(frame: &[u8]) {
    use flate2::read::ZlibDecoder;
    use std::io::Read as _;
    if frame.len() < 18 {
        return;
    }
    let zip = u16::from_le_bytes([frame[12], frame[13]]) as usize;
    let unzip = u16::from_le_bytes([frame[14], frame[15]]) as usize;
    let raw = &frame[16..];
    let body: Vec<u8> = if zip != unzip {
        let mut out = Vec::new();
        if ZlibDecoder::new(raw).read_to_end(&mut out).is_err() {
            println!("    [decompress FAILED]");
            return;
        }
        out
    } else {
        raw.to_vec()
    };
    if body.len() < 6 {
        println!("    [body too short: {} B]", body.len());
        return;
    }
    let count = u16::from_le_bytes([body[0], body[1]]) as usize;
    println!("    decompressed body {} B, count={count}", body.len());

    let get_price = |d: &[u8], mut p: usize| -> (i64, usize) {
        let first = d[p];
        let mut v = (first & 0x3F) as i64;
        let sign = first & 0x40 != 0;
        let mut bit = 6usize;
        p += 1;
        if first & 0x80 != 0 {
            loop {
                let b = d[p];
                p += 1;
                v += ((b & 0x7F) as i64) << bit;
                bit += 7;
                if b & 0x80 == 0 {
                    break;
                }
            }
        }
        (if sign { -v } else { v }, p)
    };

    let mut pos = 2usize;
    let mut pre: i64 = 0;
    let n = count.min(3);
    for i in 0..n {
        let zip_day = u16::from_le_bytes([body[pos], body[pos + 1]]);
        let tmin = u16::from_le_bytes([body[pos + 2], body[pos + 3]]);
        pos += 4;
        let (od, p1) = get_price(&body, pos);
        let (cd, p2) = get_price(&body, p1);
        let (_hd, p3) = get_price(&body, p2);
        let (_ld, p4) = get_price(&body, p3);
        pos = p4;
        let vb = [body[pos], body[pos + 1], body[pos + 2], body[pos + 3]];
        let ab = [body[pos + 4], body[pos + 5], body[pos + 6], body[pos + 7]];
        pos += 8;
        let open = (pre + od) as f64 / 1000.0;
        let close = (pre + od + cd) as f64 / 1000.0;
        pre += od + cd;
        let vol_f32 = f32::from_le_bytes(vb);
        let amt_f32 = f32::from_le_bytes(ab);
        let vol_raw_hex = vb.iter().map(|b| format!("{:02x}", b)).collect::<String>();
        let amt_raw_hex = ab.iter().map(|b| format!("{:02x}", b)).collect::<String>();
        println!(
            "    bar[{}] date={:04x} tmin={} O={:.3} C={:.3} | vol_raw=0x{} -> f32={:.0} | amt_raw=0x{} -> f32={:.0}",
            i, zip_day, tmin, open, close, vol_raw_hex, vol_f32, amt_raw_hex, amt_f32
        );
    }
}
