//! Pure wire codec for the TDX HQ protocol: request builders, response
//! parsers, the server pool, and the 2026-09 two-packet setup handshake.
//!
//! Everything here is I/O-free aside from the handshake/stream helpers, so
//! the whole module is unit-testable against captured hex fixtures. Layouts
//! are cross-checked against pytdx (archive), rustdx v1.7.0, tdxrs and
//! injoyai/tdx — see the per-function doc comments for the exact reference.

use std::io::{Read, Write};

use anyhow::{Result, anyhow};
use flate2::read::ZlibDecoder;

/// TDX HQ server list (port 7709).
pub const HQ_SERVERS: &[(&str, &str, u16)] = &[
    ("长城国瑞电信1", "218.85.139.19", 7709),
    ("长城国瑞电信2", "218.85.139.20", 7709),
    ("长城国瑞网通", "58.23.131.163", 7709),
    ("上证云成都电信一", "218.6.170.47", 7709),
    ("上证云北京联通一", "123.125.108.14", 7709),
    ("上海电信主站Z1", "180.153.18.170", 7709),
    ("上海电信主站Z2", "180.153.18.171", 7709),
    ("北京联通主站Z1", "202.108.253.130", 7709),
    ("北京联通主站Z2", "202.108.253.131", 7709),
    ("杭州电信主站J1", "60.191.117.167", 7709),
    ("杭州电信主站J2", "115.238.56.198", 7709),
    ("杭州电信主站J3", "218.75.126.9", 7709),
    ("杭州电信主站J4", "115.238.90.165", 7709),
    ("杭州联通主站J1", "124.160.88.183", 7709),
    ("杭州联通主站J2", "60.12.136.250", 7709),
    ("杭州华数主站J1", "218.108.98.244", 7709),
    ("杭州华数主站J2", "218.108.47.69", 7709),
    ("义乌移动主站J1", "223.94.89.115", 7709),
    ("青岛联通主站W1", "218.57.11.101", 7709),
    ("青岛电信主站W1", "58.58.33.123", 7709),
    ("深圳电信主站Z1", "14.17.75.71", 7709),
    ("云行情上海电信Z1", "114.80.63.12", 7709),
    ("云行情上海电信Z2", "114.80.63.35", 7709),
    ("上海电信主站Z3", "180.153.39.51", 7709),
    ("招商证券深圳行情", "119.147.212.81", 7709),
    ("华泰证券南京电信", "221.231.141.60", 7709),
    ("华泰证券上海电信", "101.227.73.20", 7709),
    ("华泰证券上海电信二", "101.227.77.254", 7709),
    ("华泰证券深圳电信", "14.215.128.18", 7709),
    ("华泰证券武汉电信", "59.173.18.140", 7709),
    ("华泰证券天津联通", "60.28.23.80", 7709),
    ("华泰证券沈阳联通", "218.60.29.136", 7709),
    ("华泰证券南京联通", "122.192.35.44", 7709),
    ("广发1", "119.29.19.242", 7709),
    ("广发2", "124.232.142.29", 7709),
    ("国泰君安1", "113.105.92.100", 7709),
    ("国泰君安2", "117.34.114.13", 7709),
    ("海通1", "123.125.108.90", 7709),
    // 2026-09-protocol server pool (43 masters). Source: community packet
    // captures of the post-2026-09 official client generation
    // (ShanNing-YU/a-share-tdxdata servers.txt, verified reachable
    // 2026-11-02). Largely cloud-hosted; complements the legacy list above
    // which has poor reachability from some networks.
    ("2026主站01", "101.33.225.16", 7709),
    ("2026主站02", "101.35.121.35", 7709),
    ("2026主站03", "101.42.164.241", 7709),
    ("2026主站04", "101.42.240.54", 7709),
    ("2026主站05", "101.43.159.194", 7709),
    ("2026主站06", "110.41.147.114", 7709),
    ("2026主站07", "110.41.2.72", 7709),
    ("2026主站08", "111.229.247.189", 7709),
    ("2026主站09", "111.230.186.52", 7709),
    ("2026主站10", "111.231.113.208", 7709),
    ("2026主站11", "116.205.163.254", 7709),
    ("2026主站12", "116.205.171.132", 7709),
    ("2026主站13", "116.205.183.150", 7709),
    ("2026主站14", "118.25.98.114", 7709),
    ("2026主站15", "119.97.185.59", 7709),
    ("2026主站16", "120.53.8.251", 7709),
    ("2026主站17", "121.36.225.169", 7709),
    ("2026主站18", "122.51.120.217", 7709),
    ("2026主站19", "122.51.232.182", 7709),
    ("2026主站20", "123.60.164.122", 7709),
    ("2026主站21", "123.60.70.228", 7709),
    ("2026主站22", "123.60.73.44", 7709),
    ("2026主站23", "123.60.84.66", 7709),
    ("2026主站24", "124.223.163.242", 7709),
    ("2026主站25", "124.70.133.119", 7709),
    ("2026主站26", "124.70.199.56", 7709),
    ("2026主站27", "124.71.187.122", 7709),
    ("2026主站28", "124.71.187.72", 7709),
    ("2026主站29", "124.71.9.153", 7709),
    ("2026主站30", "129.204.230.128", 7709),
    ("2026主站31", "150.158.160.2", 7709),
    ("2026主站32", "152.136.191.169", 7709),
    ("2026主站33", "159.75.29.111", 7709),
    ("2026主站34", "175.178.112.197", 7709),
    ("2026主站35", "175.178.128.227", 7709),
    ("2026主站36", "43.139.18.171", 7709),
    ("2026主站37", "43.139.95.83", 7709),
    ("2026主站38", "49.232.15.141", 7709),
    ("2026主站39", "62.234.50.143", 7709),
    ("2026主站40", "81.70.151.186", 7709),
    ("2026主站41", "81.71.32.47", 7709),
    ("2026主站42", "82.156.174.84", 7709),
    ("2026主站43", "82.156.214.79", 7709),
];

// Response header prefix (bytes on wire: b1 cb 74 00)
const RSP_PREFIX: [u8; 4] = [0xB1, 0xCB, 0x74, 0x00];
/// Length of the fixed response header that precedes every TDX packet body.
/// `pub(crate)` so [`crate::health::probe_one`] can read exactly this many
/// bytes back when probing a server.
pub(crate) const RSP_HEADER_LEN: usize = 16;

/// Connection setup packet #1 (2026-09 server protocol: `0c02` init, 13B).
///
/// Since 2026-09-10 TDX servers reject the pre-2026 3-packet tdxpy
/// handshake: connections set up the old way get an empty 2-byte body
/// (`20 03` = 800) on every kline/quotes request. The replacement is a
/// 2-packet sequence: this `0c02` init followed by [`SETUP_CMD2`] (`0c03`
/// "tdxlevel" auth). Verified 2026-11-02 against live servers (see
/// `examples/protocol_probe.rs` and the leigong task research notes).
/// `pub(crate)` so [`crate::health::probe_one`] can send the same first
/// handshake packet a real client uses when measuring server latency.
pub(crate) const SETUP_CMD1: &[u8] = &[
    0x0c, 0x02, 0x18, 0x94, 0x00, 0x01, 0x03, 0x00, 0x03, 0x00, 0x0d, 0x00, 0x01,
];
/// Connection setup packet #2 (2026-09 server protocol: `0c03` "tdxlevel"
/// auth, 43B). Captured verbatim by the community reverse-engineering of
/// the 2026-09 protocol (ShanNing-YU/a-share-tdxdata): ASCII "tdxlevel"
/// marker + version float + zero padding. Server replies 16B header +
/// 179B body. `pub(crate)` so the persistent layer's fake-server test
/// harness can read the exact handshake packet lengths.
pub(crate) const SETUP_CMD2: &[u8] = &[
    0x0c, 0x03, 0x18, 0x99, 0x00, 0x01, 0x20, 0x00, 0x20, 0x00, 0xdb, 0x0f, 0x74, 0x64, 0x78, 0x6c,
    0x65, 0x76, 0x65, 0x6c, 0x00, 0x00, 0x00, 0x29, 0x5c, 0xf7, 0x40, 0x11, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05,
];

// Message type constants (the command id embedded in each request frame).
/// K-lines for stocks AND indices (`get_security_bars` family).
pub const TYPE_KLINE: u16 = 0x052D;
/// Batch real-time quotes with level-1 order book.
pub const TYPE_QUOTE: u16 = 0x053E;
/// Security list, one page of up to 1000 entries.
pub const TYPE_CODE: u16 = 0x0450;
/// Total security count per market (pagination terminator).
pub const TYPE_COUNT: u16 = 0x044E;
/// Call-auction snapshots (集合竞价; injoyai/tdx lineage).
pub const TYPE_CALL_AUCTION: u16 = 0x056A;
/// XDXR events (除权除息, gbbq).
pub const TYPE_GBBQ: u16 = 0x000F;
/// 30-field finance snapshot.
pub const TYPE_FINANCE: u16 = 0x0010;

// Block / Company-info message types (see research/tdx-sector-capability.md §2).
/// Sector-file meta query (size + hash), one named `.dat` file.
pub const TYPE_BLOCK_META: u16 = 0x02C5;
/// Chunked file download — sector `.dat` files AND report files.
pub const TYPE_BLOCK_DATA: u16 = 0x06B9;
/// F10 company-info category menu.
pub const TYPE_COMPANY_CAT: u16 = 0x02CF;
/// F10 company-info section text content.
pub const TYPE_COMPANY_CNT: u16 = 0x02D0;

/// Read exactly `n` bytes from a TCP stream.
pub fn recv_exact(stream: &mut std::net::TcpStream, n: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; n];
    let mut total = 0;
    while total < n {
        let nb = stream.read(&mut buf[total..])?;
        if nb == 0 {
            return Err(anyhow!("Connection closed while reading {} bytes", n));
        }
        total += nb;
    }
    Ok(buf)
}

/// Send setup handshake packets (2026-09 protocol: 2 packets).
pub fn send_setup(stream: &mut std::net::TcpStream) -> Result<()> {
    // Both handshake responses follow the standard 16B header + zip-sized
    // body framing (0c02 -> 83B body, 0c03 -> 179B body), so the same
    // header-aware consume pattern works for both.
    for pkt in [SETUP_CMD1, SETUP_CMD2] {
        stream.write_all(pkt)?;
        let hdr = recv_exact(stream, RSP_HEADER_LEN)?;
        // SAFETY: recv_exact guarantees exactly RSP_HEADER_LEN (16) bytes.
        let body_len = u16_from_le(&hdr[12..14]);
        if body_len > 0 {
            let _body = recv_exact(stream, body_len as usize)?;
        }
    }

    Ok(())
}

/// Send a request packet and receive the response body.
/// The `send_pkg` must be the complete wire packet (header + data).
pub fn send_recv(stream: &mut std::net::TcpStream, send_pkg: &[u8]) -> Result<Vec<u8>> {
    stream.write_all(send_pkg)?;

    // Read response header
    let hdr = recv_exact(stream, RSP_HEADER_LEN)?;

    // SAFETY: recv_exact guarantees exactly RSP_HEADER_LEN (16) bytes, so
    // hdr[0..4] / [12..14] / [14..16] cannot overflow.
    // Validate prefix
    if hdr[0..4] != RSP_PREFIX {
        return Err(anyhow!("Invalid response prefix: {:02x?}", &hdr[0..4]));
    }

    let zip_size = u16_from_le(&hdr[12..14]) as usize;
    let unzip_size = u16_from_le(&hdr[14..16]) as usize;

    // Read body
    let body = if zip_size > 0 {
        let raw = recv_exact(stream, zip_size)?;
        if zip_size != unzip_size {
            // zlib decompress
            zlib_decompress(&raw)?
        } else {
            raw
        }
    } else {
        Vec::new()
    };

    Ok(body)
}

/// Variable-length price decoding (VLQ-like with sign bit).
pub fn get_price(data: &[u8], pos: usize) -> (i64, usize) {
    let first = data[pos];
    let mut value = (first & 0x3F) as i64;
    let sign = (first & 0x40) != 0;
    let mut bit_pos: usize = 6;
    let mut pos = pos + 1;

    if first & 0x80 != 0 {
        loop {
            let b = data[pos];
            value += ((b & 0x7F) as i64) << bit_pos;
            bit_pos += 7;
            pos += 1;
            if b & 0x80 == 0 {
                break;
            }
        }
    }

    if sign {
        value = -value;
    }

    (value, pos)
}

/// Volume/amount decoding from a 4-byte encoded uint32.
pub fn get_volume(vol: u32) -> f64 {
    let logpoint = (vol >> 24) as i32;
    let hleax = ((vol >> 16) & 0xFF) as i32;
    let lheax = ((vol >> 8) & 0xFF) as i32;
    let lleax = (vol & 0xFF) as i32;

    let dw_ecx = logpoint * 2 - 0x7F;
    let dw_edx = logpoint * 2 - 0x86;
    let dw_esi = logpoint * 2 - 0x8E;
    let dw_eax = logpoint * 2 - 0x96;

    let xmm6 = if dw_ecx >= 0 {
        2f64.powi(dw_ecx)
    } else {
        1.0 / 2f64.powi(-dw_ecx)
    };

    let xmm4 = if hleax > 0x80 {
        let dwtmpeax = dw_edx + 1;
        let tmp = 2f64.powi(dwtmpeax);
        2f64.powi(dw_edx) * 128.0 + ((hleax & 0x7F) as f64) * tmp
    } else if dw_edx >= 0 {
        2f64.powi(dw_edx) * hleax as f64
    } else {
        (1.0 / 2f64.powi(-dw_edx)) * hleax as f64
    };

    let mut xmm3 = 2f64.powi(dw_esi) * lheax as f64;
    let mut xmm1 = 2f64.powi(dw_eax) * lleax as f64;

    if hleax & 0x80 != 0 {
        xmm3 *= 2.0;
        xmm1 *= 2.0;
    }

    xmm6 + xmm4 + xmm3 + xmm1
}

/// Decode datetime from response body.
/// Returns (year, month, day, hour, minute, new_pos).
pub fn get_datetime(category: u8, data: &[u8], pos: usize) -> (i32, i32, i32, i32, i32, usize) {
    let is_minute = category < 4 || category == 7 || category == 8;

    if is_minute {
        // Minute klines: 2 bytes date + 2 bytes time
        let zip_day = u16_from_le(&data[pos..pos + 2]) as i32;
        let minutes = u16_from_le(&data[pos + 2..pos + 4]) as i32;

        let year = (zip_day >> 11) + 2004;
        let day_val = zip_day % 2048;
        let month = day_val / 100;
        let day = day_val % 100;
        let hour = minutes / 60;
        let minute = minutes % 60;

        (year, month, day, hour, minute, pos + 4)
    } else {
        // Daily/weekly/monthly: 4 bytes packed date
        let zip_day = u32_from_le(&data[pos..pos + 4]) as i32;

        let year = zip_day / 10000;
        let remainder = zip_day % 10000;
        let month = remainder / 100;
        let day = remainder % 100;

        (year, month, day, 15, 0, pos + 4)
    }
}

/// Build a K-line request packet (get_security_bars / get_index_bars).
/// Format: `struct.pack("<HIHHHH6sHHHHIIH", 0x10C, 0x01007b18, 0x1C, 0x1C, 0x052D, market, code, category, 1, start, count, 0, 0, 0)`
///
/// `0x01007b18` is the 2026-09 client-generation version marker (bytes
/// `18 7b 00 01`), replacing the pre-2026 `0x01016408`. With the new
/// 2-packet setup handshake live servers accept either marker, but the
/// new one matches what current official clients send.
pub fn build_kline_request(
    market: u8,
    code: &str,
    category: u8,
    start: u16,
    count: u16,
) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(44);
    // Header: u16(0x010C) + u32(0x01007b18) + u16(0x1C) + u16(0x1C) + u16(0x052D)
    pkg.extend_from_slice(&0x010Cu16.to_le_bytes());
    pkg.extend_from_slice(&0x01007b18u32.to_le_bytes());
    pkg.extend_from_slice(&0x1Cu16.to_le_bytes());
    pkg.extend_from_slice(&0x1Cu16.to_le_bytes());
    pkg.extend_from_slice(&TYPE_KLINE.to_le_bytes());
    // Data: market(u16) + code(6 bytes) + category(u16) + 1(u16) + start(u16) + count(u16) + 0(u32) + 0(u32) + 0(u16)
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    let code_bytes = pack_code(code);
    pkg.extend_from_slice(&code_bytes);
    pkg.extend_from_slice(&(category as u16).to_le_bytes());
    pkg.extend_from_slice(&1u16.to_le_bytes());
    pkg.extend_from_slice(&start.to_le_bytes());
    pkg.extend_from_slice(&count.to_le_bytes());
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg.extend_from_slice(&0u16.to_le_bytes());
    pkg
}

/// Build a stock list request packet.
/// Format: `bytearray.fromhex("0c 01 18 64 01 01 06 00 06 00 50 04") + struct.pack("<HH", market, start)`
pub fn build_stock_list_request(market: u16, start: u16) -> Vec<u8> {
    let mut pkg = vec![
        0x0c, 0x01, 0x18, 0x64, 0x01, 0x01, 0x06, 0x00, 0x06, 0x00, 0x50, 0x04,
    ];
    pkg.extend_from_slice(&market.to_le_bytes());
    pkg.extend_from_slice(&start.to_le_bytes());
    pkg
}

/// Build a real-time quotes request packet.
/// Python format: struct.pack("<HIHHIIHH", 0x10C, 0x02006320, pkgdatalen, pkgdatalen, 0x5053E, 0, 0, stock_len)
/// Then per stock: struct.pack("<B6s", market, code)
pub fn build_quotes_request(stocks: &[(u8, &str)]) -> Vec<u8> {
    let stock_len = stocks.len() as u16;
    let pkgdatalen = (stock_len as u32) * 7 + 12;

    let mut pkg = Vec::with_capacity(22 + stocks.len() * 7);
    // Full packet header (22 bytes)
    pkg.extend_from_slice(&0x010Cu16.to_le_bytes()); // H: 0x10C
    pkg.extend_from_slice(&0x02006320u32.to_le_bytes()); // I: 0x02006320
    pkg.extend_from_slice(&(pkgdatalen as u16).to_le_bytes()); // H: pkgdatalen
    pkg.extend_from_slice(&(pkgdatalen as u16).to_le_bytes()); // H: pkgdatalen
    pkg.extend_from_slice(&0x05053Eu32.to_le_bytes()); // I: 0x05053E
    pkg.extend_from_slice(&0u32.to_le_bytes()); // I: 0
    pkg.extend_from_slice(&0u16.to_le_bytes()); // H: 0
    pkg.extend_from_slice(&stock_len.to_le_bytes()); // H: stock_len

    for &(market, code) in stocks {
        pkg.push(market);
        let code_bytes = pack_code(code);
        pkg.extend_from_slice(&code_bytes);
    }

    pkg
}

/// Build an ex-dividend (xdxr) request packet.
/// Format: `bytearray.fromhex("0c 1f 18 76 00 01 0b 00 0b 00 0f 00 01 00") + struct.pack("<B6s", market, code)`
pub fn build_xdxr_request(market: u8, code: &str) -> Vec<u8> {
    let mut pkg = vec![
        0x0c, 0x1f, 0x18, 0x76, 0x00, 0x01, 0x0b, 0x00, 0x0b, 0x00, 0x0f, 0x00, 0x01, 0x00,
    ];
    pkg.push(market);
    let code_bytes = pack_code(code);
    pkg.extend_from_slice(&code_bytes);
    pkg
}

/// Build a finance info request packet.
/// Format: `bytearray.fromhex("0c 1f 18 76 00 01 0b 00 0b 00 10 00 01 00") + struct.pack("<B6s", market, code)`
pub fn build_finance_request(market: u8, code: &str) -> Vec<u8> {
    let mut pkg = vec![
        0x0c, 0x1f, 0x18, 0x76, 0x00, 0x01, 0x0b, 0x00, 0x0b, 0x00, 0x10, 0x00, 0x01, 0x00,
    ];
    pkg.push(market);
    let code_bytes = pack_code(code);
    pkg.extend_from_slice(&code_bytes);
    pkg
}

/// Parse K-line response body into a list of KlineBar.
pub fn parse_kline_response(
    body: &[u8],
    category: u8,
    is_index: bool,
) -> Result<Vec<crate::types::KlineBar>> {
    // SAFETY: the [0..2] slice below is guarded by this length check.
    if body.len() < 2 {
        return Ok(Vec::new());
    }

    let ret_count = u16_from_le(&body[0..2]) as usize;
    let mut pos = 2;
    let mut klines = Vec::with_capacity(ret_count);
    let mut pre_diff_base: i64 = 0;

    for _ in 0..ret_count {
        // Bounds-check BEFORE slicing into the body. TDX servers occasionally
        // return a truncated/malformed response advertising more bars than they
        // actually carry — without this guard the next `&body[pos..pos+N]` would
        // panic and tear down the whole liang-server process.
        // Datetime (4B) + 4 price bytes (>=4B) + vol(4B) + amount(4B) = at least
        // 16 bytes for non-index bars; index bars need 2 more (up/down counts).
        let min_bar_len = if is_index { 20 } else { 16 };
        if pos + min_bar_len > body.len() {
            break;
        }

        let (year, month, day, mut hour, mut minute, new_pos) = get_datetime(category, body, pos);
        pos = new_pos;

        // A 股午休边界伪影修正（2026-11-03 实测定案）：TDX 对**当日**（仍在
        // 滚动中的交易日）最后一根上午 bar——即收盘于 11:30 的那根——盖上
        // "13:00" 时间戳。证据（300063 当日实抓）："13:00" 的 15m bar 量
        // 547300 恰等于 5m 的 11:15+11:20+11:25+"13:00" 四根之和，即它就是
        // 11:15–11:30 那根；已完结交易日则正常盖 11:30（昨日 60m 实抓为
        // 10:30/11:30/14:00/15:00）。13:00 在 A 股分钟序列上永远不是合法
        // bar 收盘时刻（下午第一根收盘 = 13:00+周期），因此无条件改写为
        // 11:30；完结日数据不带 13:00 戳，改写对历史幂等无副作用。
        if (category < 4 || category == 7 || category == 8) && hour == 13 && minute == 0 {
            tracing::debug!(
                "tdx lunch-boundary stamp 13:00 -> 11:30 on {}-{:02}-{:02}",
                year,
                month,
                day
            );
            hour = 11;
            minute = 30;
        }

        let (open_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (close_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (high_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (low_diff, new_pos) = get_price(body, pos);
        pos = new_pos;

        // 2026-09 protocol: volume/amount are plain little-endian f32 on the
        // wire (vol in shares, amount in CNY). The pre-2026 format was u32 +
        // log-decode via `get_volume`; reinterpreting f32 bytes that way
        // yields garbage ~1e9 magnitudes, so the encoding switch is not
        // optional. Verified on the wire 2026-11-02: vol x mid-price ==
        // amount holds to f32 precision (e.g. 600519 15m: 2_270_900 shares
        // x ~1291 CNY == 2.936e9 CNY).
        // SAFETY: bounds-checked above (min_bar_len >= 16).
        let vol = f32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as f64;
        pos += 4;
        let amount = f32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as f64;
        pos += 4;

        let (up_count, down_count) = if is_index {
            let up = u16_from_le(&body[pos..pos + 2]);
            let down = u16_from_le(&body[pos + 2..pos + 4]);
            pos += 4;
            (Some(up), Some(down))
        } else {
            (None, None)
        };

        // Price reconstruction
        let open_price = (pre_diff_base + open_diff) as f64 / 1000.0;
        let open_abs = pre_diff_base + open_diff;
        let close_price = (open_abs + close_diff) as f64 / 1000.0;
        let high_price = (open_abs + high_diff) as f64 / 1000.0;
        let low_price = (open_abs + low_diff) as f64 / 1000.0;

        pre_diff_base = open_abs + close_diff;

        let datetime = if category < 4 || category == 7 || category == 8 {
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}",
                year, month, day, hour, minute
            )
        } else {
            format!("{:04}-{:02}-{:02}", year, month, day)
        };

        klines.push(crate::types::KlineBar {
            datetime,
            open: open_price,
            high: high_price,
            low: low_price,
            close: close_price,
            volume: vol,
            amount,
            up_count,
            down_count,
        });
    }

    Ok(klines)
}

/// Parse stock list response body.
pub fn parse_stock_list_response(body: &[u8]) -> Result<Vec<crate::types::StockInfo>> {
    if body.len() < 2 {
        return Ok(Vec::new());
    }

    let num = u16_from_le(&body[0..2]) as usize;
    let mut pos = 2;
    let mut stocks = Vec::with_capacity(num);

    for _ in 0..num {
        if pos + 29 > body.len() {
            break;
        }
        let code_raw = &body[pos..pos + 6];
        let vol_unit = u16_from_le(&body[pos + 6..pos + 8]);
        let name_raw = &body[pos + 8..pos + 16];
        // Skip 4 bytes reserved
        let decimal_point = body[pos + 20];
        let pre_close_raw = u32_from_le(&body[pos + 21..pos + 25]);
        // Skip 4 bytes reserved

        let code = std::str::from_utf8(code_raw)
            .unwrap_or("")
            .trim_end_matches('\0')
            .to_string();

        let (name_cow, _encoding, _had_errors) = encoding_rs::GBK.decode(name_raw);
        let name = name_cow.trim_end_matches('\0').to_string();

        let pre_close = get_volume(pre_close_raw);

        stocks.push(crate::types::StockInfo {
            code,
            name,
            vol_unit,
            decimal_point,
            pre_close,
        });

        pos += 29;
    }

    Ok(stocks)
}

/// Parse real-time quotes response body.
pub fn parse_quotes_response(body: &[u8]) -> Result<Vec<crate::types::Quote>> {
    if body.len() < 4 {
        return Ok(Vec::new());
    }

    let mut pos = 2; // skip 2 bytes (b1 cb marker)
    let num_stock = u16_from_le(&body[pos..pos + 2]) as usize;
    pos += 2;

    let mut quotes = Vec::with_capacity(num_stock);

    for _ in 0..num_stock {
        if pos + 9 > body.len() {
            break;
        }
        let market = body[pos];
        let code_raw = &body[pos + 1..pos + 7];
        let _active1 = u16_from_le(&body[pos + 7..pos + 9]);
        pos += 9;

        // Guard the variable-length price ladder. Each get_price reads at
        // least 1 byte. The true minimum single-stock payload after the
        // 9-byte header is 56 bytes (9 varints + 4B amount f32 + 4 varints
        // + 5x4 bid/ask varints + 2B + 4 varints + 4B trailers). The old
        // ~80-byte approximation rejected VALID single-stock responses
        // (a 2026-09-protocol single-stock body is 82 bytes total, leaving
        // only 78 after the 4-byte prefix — masked until 2026-11 because
        // production callers always batched multiple stocks). If body is
        // shorter than the minimum, get_price itself would index past end
        // and panic — bail instead.
        if pos + 56 > body.len() {
            break;
        }

        let (price, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (last_close_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (open_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (high_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (low_diff, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev0, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev1, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (vol, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_cur_vol, new_pos) = get_price(body, pos);
        pos = new_pos;

        // 2026-09 protocol: amount is a plain little-endian f32 (CNY). The
        // pre-2026 format was u32 + log-decode via `get_volume`. Verified on
        // the wire 2026-11-02: 600519 quotes amount 11,849,257,984 CNY ==
        // vol (82,691 lots) x 100 x mid-price (~1433 CNY).
        // SAFETY: guarded by the `pos + 56` length check above.
        let amount = f32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as f64;
        pos += 4;

        let (_s_vol, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_b_vol, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev2, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev3, new_pos) = get_price(body, pos);
        pos = new_pos;

        let (bid1, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask1, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (bid_vol1, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask_vol1, new_pos) = get_price(body, pos);
        pos = new_pos;

        let (bid2, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask2, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (bid_vol2, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask_vol2, new_pos) = get_price(body, pos);
        pos = new_pos;

        let (bid3, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask3, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (bid_vol3, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask_vol3, new_pos) = get_price(body, pos);
        pos = new_pos;

        let (bid4, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask4, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (bid_vol4, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask_vol4, new_pos) = get_price(body, pos);
        pos = new_pos;

        let (bid5, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask5, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (bid_vol5, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (ask_vol5, new_pos) = get_price(body, pos);
        pos = new_pos;

        pos += 2; // reversed_bytes4 (u16)
        let (_rev5, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev6, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev7, new_pos) = get_price(body, pos);
        pos = new_pos;
        let (_rev8, new_pos) = get_price(body, pos);
        pos = new_pos;
        pos += 4; // reversed_bytes9 (i16) + active2 (u16)

        let code = std::str::from_utf8(code_raw)
            .unwrap_or("")
            .trim_end_matches('\0')
            .to_string();

        // Determine price coefficient based on security type
        let coeff = security_coefficient(market, &code);

        quotes.push(crate::types::Quote {
            market,
            code,
            price: (price) as f64 * coeff,
            last_close: (price + last_close_diff) as f64 * coeff,
            open: (price + open_diff) as f64 * coeff,
            high: (price + high_diff) as f64 * coeff,
            low: (price + low_diff) as f64 * coeff,
            volume: vol,
            amount,
            bid1: (price + bid1) as f64 * coeff,
            ask1: (price + ask1) as f64 * coeff,
            bid_vol1,
            ask_vol1,
            bid2: (price + bid2) as f64 * coeff,
            ask2: (price + ask2) as f64 * coeff,
            bid_vol2,
            ask_vol2,
            bid3: (price + bid3) as f64 * coeff,
            ask3: (price + ask3) as f64 * coeff,
            bid_vol3,
            ask_vol3,
            bid4: (price + bid4) as f64 * coeff,
            ask4: (price + ask4) as f64 * coeff,
            bid_vol4,
            ask_vol4,
            bid5: (price + bid5) as f64 * coeff,
            ask5: (price + ask5) as f64 * coeff,
            bid_vol5,
            ask_vol5,
            is_stale: None,
        });
    }

    Ok(quotes)
}

/// Parse ex-dividend (xdxr) response body.
pub fn parse_xdxr_response(body: &[u8]) -> Result<Vec<crate::types::XdxrEvent>> {
    if body.len() < 11 {
        return Ok(Vec::new());
    }

    let mut pos = 9; // skip 9 bytes
    let num = u16_from_le(&body[pos..pos + 2]) as usize;
    pos += 2;

    let mut events = Vec::with_capacity(num);

    for _ in 0..num {
        // Guard before slicing: each event reads at minimum 7+1+4+1+16 = 29
        // bytes. Bail early on a truncated response rather than panic.
        if pos + 29 > body.len() {
            break;
        }

        pos += 7; // skip 7
        pos += 1; // skip 1

        let (_year, _month, _day, _hour, _minute, new_pos) = get_datetime(9, body, pos);
        pos = new_pos;
        // Re-extract date values directly
        let zip_day = u32_from_le(&body[pos - 4..pos]) as i32;
        let year = zip_day / 10000;
        let remainder = zip_day % 10000;
        let month = remainder / 100;
        let day = remainder % 100;

        let category = body[pos];
        pos += 1;

        let mut event = crate::types::XdxrEvent {
            year,
            month,
            day,
            category,
            fenhong: None,
            peigujia: None,
            songzhuangu: None,
            peigu: None,
            suogu: None,
            panqianliutong: None,
            panhouliutong: None,
            qianzongguben: None,
            houzongguben: None,
            fenshu: None,
            xingquanjia: None,
        };

        if pos + 16 > body.len() {
            break;
        }

        if category == 1 {
            // fenhong, peigujia, songzhuangu, peigu as f32 LE
            event.fenhong = Some(f32_from_le(&body[pos..pos + 4]));
            event.peigujia = Some(f32_from_le(&body[pos + 4..pos + 8]));
            event.songzhuangu = Some(f32_from_le(&body[pos + 8..pos + 12]));
            event.peigu = Some(f32_from_le(&body[pos + 12..pos + 16]));
        } else if category == 11 || category == 12 {
            // u32, u32, f32, u32
            event.suogu = Some(f32_from_le(&body[pos + 8..pos + 12]));
        } else if category == 13 || category == 14 {
            // f32, u32, f32, u32
            event.xingquanjia = Some(f32_from_le(&body[pos..pos + 4]));
            event.fenshu = Some(f32_from_le(&body[pos + 8..pos + 12]));
        } else {
            // u32, u32, u32, u32
            let pre_raw = u32_from_le(&body[pos..pos + 4]);
            let qian_raw = u32_from_le(&body[pos + 4..pos + 8]);
            let post_raw = u32_from_le(&body[pos + 8..pos + 12]);
            let hou_raw = u32_from_le(&body[pos + 12..pos + 16]);
            event.panqianliutong = Some(if pre_raw != 0 {
                get_volume(pre_raw)
            } else {
                0.0
            });
            event.qianzongguben = Some(if qian_raw != 0 {
                get_volume(qian_raw)
            } else {
                0.0
            });
            event.panhouliutong = Some(if post_raw != 0 {
                get_volume(post_raw)
            } else {
                0.0
            });
            event.houzongguben = Some(if hou_raw != 0 {
                get_volume(hou_raw)
            } else {
                0.0
            });
        }

        pos += 16;
        events.push(event);
    }

    Ok(events)
}

/// Parse finance info response body.
pub fn parse_finance_response(body: &[u8]) -> Result<crate::types::FinanceInfo> {
    if body.len() < 2 + 7 + 4 + 4 + 8 + 30 * 4 {
        return Err(anyhow!(
            "Finance response body too short: {} bytes",
            body.len()
        ));
    }

    let mut pos = 2; // skip num

    let _market = body[pos];
    let code_raw = &body[pos + 1..pos + 7];
    pos += 7;

    let code = std::str::from_utf8(code_raw)
        .unwrap_or("")
        .trim_end_matches('\0')
        .to_string();

    // Read the flat struct: f HH II 28*f ff
    // "<fHHII" + 28 floats + "ff" = 4+4+8+112+8 = 136 bytes
    let liutongguben = f32_from_le(&body[pos..pos + 4]);
    pos += 4;
    let province = u16_from_le(&body[pos..pos + 2]);
    pos += 2;
    let industry = u16_from_le(&body[pos..pos + 2]);
    pos += 2;
    let updated_date = u32_from_le(&body[pos..pos + 4]);
    pos += 4;
    let ipo_date = u32_from_le(&body[pos..pos + 4]);
    pos += 4;

    let read_f32_times = |body: &[u8], pos: &mut usize, n: usize| -> Vec<f32> {
        let mut vals = Vec::with_capacity(n);
        for _ in 0..n {
            vals.push(f32_from_le(&body[*pos..*pos + 4]));
            *pos += 4;
        }
        vals
    };

    let float_vals = read_f32_times(body, &mut pos, 30);

    let f = |i: usize| -> f64 { float_vals[i] as f64 * 10000.0 };

    Ok(crate::types::FinanceInfo {
        code,
        liutongguben: liutongguben as f64 * 10000.0,
        province,
        industry,
        updated_date,
        ipo_date,
        zongguben: f(0),
        guojiagu: f(1),
        faqirenfarengu: f(2),
        farengu: f(3),
        bgu: f(4),
        hgu: f(5),
        zhigonggu: f(6),
        zongzichan: f(7),
        liudongzichan: f(8),
        gudingzichan: f(9),
        wuxingzichan: f(10),
        gudongrenshu: float_vals[11] as f64,
        liudongfuzhai: f(12),
        changqifuzhai: f(13),
        zibengongjijin: f(14),
        jingzichan: f(15),
        zhuyingshouru: f(16),
        zhuyinglirun: f(17),
        yingshouzhangkuan: f(18),
        yingyelirun: f(19),
        touzishouyu: f(20),
        jingyingxianjinliu: f(21),
        zongxianjinliu: f(22),
        cunhuo: f(23),
        lirunzonghe: f(24),
        shuihoulirun: f(25),
        jinglirun: f(26),
        weifenpeilirun: f(27),
        meigujingzichan: float_vals[28] as f64,
        baoliu2: float_vals[29] as f64,
    })
}

// ============================================================
// Block files (TDX HQ sector / concept / industry / style)
//
// Wire layout matches pytdx `get_block_info_meta` / `get_block_info` and
// `get_company_info_category` / `get_company_info_content`. See
// `research/tdx-sector-capability.md` §2 for the byte-level spec.
// ============================================================

/// Length of the trailing fixed fields in the meta response (size + sep + hash + pad).
///
/// Wire layout per tdxrs `parse_block_info_meta` (parsers.rs:943):
/// `u32 size + 1B separator + 32B hash + 1B pad = 38 bytes`.
const META_FIELD_LEN: usize = 0x28; // 40-byte filename slot in the request

/// Wire prefix for `GetBlockInfoMeta` request (`0C 39 18 69 00 01 2A 00 2A 00 C5 02`).
const BLOCK_META_PREFIX: [u8; 12] = [
    0x0C, 0x39, 0x18, 0x69, 0x00, 0x01, 0x2A, 0x00, 0x2A, 0x00, 0xC5, 0x02,
];

/// Wire prefix for `GetBlockInfo` request (`0c 37 18 6a 00 01 6e 00 6e 00 b9 06`).
const BLOCK_DATA_PREFIX: [u8; 12] = [
    0x0C, 0x37, 0x18, 0x6A, 0x00, 0x01, 0x6E, 0x00, 0x6E, 0x00, 0xB9, 0x06,
];

/// Wire prefix for `GetCompanyInfoCategory` request (`0c 0f 10 9b 00 01 0e 00 0e 00 cf 02`).
const COMPANY_CAT_PREFIX: [u8; 12] = [
    0x0C, 0x0F, 0x10, 0x9B, 0x00, 0x01, 0x0E, 0x00, 0x0E, 0x00, 0xCF, 0x02,
];

/// Wire prefix for `GetCompanyInfoContent` request (`0c 07 10 9c 00 01 68 00 68 00 d0 02`).
const COMPANY_CNT_PREFIX: [u8; 12] = [
    0x0C, 0x07, 0x10, 0x9C, 0x00, 0x01, 0x68, 0x00, 0x68, 0x00, 0xD0, 0x02,
];

/// Per-segment payload cap for `GetBlockInfo` chunks (matches pytdx `one_chunk`).
pub const BLOCK_DATA_CHUNK_SIZE: u32 = 0x7530; // 30000 bytes

/// Build a `GetBlockInfoMeta` request for one named block file.
///
/// `filename` is ASCII, e.g. `"block_gn.dat"`. It is packed into a fixed
/// 40-byte slot (null-padded) — matching tdxrs `direct_client.rs:442`
/// `get_block_info_meta`. Total packet size is 52 bytes (12 prefix + 40
/// filename). The server responds with a single
/// `{ size, hash }` row for that file.
pub fn build_block_meta_request(filename: &str) -> Vec<u8> {
    let mut name_buf = [0u8; META_FIELD_LEN];
    let bytes = filename.as_bytes();
    let len = bytes.len().min(META_FIELD_LEN);
    name_buf[..len].copy_from_slice(&bytes[..len]);

    let mut pkg = Vec::with_capacity(BLOCK_META_PREFIX.len() + META_FIELD_LEN);
    pkg.extend_from_slice(&BLOCK_META_PREFIX);
    pkg.extend_from_slice(&name_buf);
    pkg
}

/// Build a `GetBlockInfo` (chunked download) request.
///
/// Downloads `size` bytes starting at `offset` of the named `.dat` file.
/// Callers loop with `offset += BLOCK_DATA_CHUNK_SIZE` until the full file
/// has been fetched. `filename` is ASCII, e.g. `block_gn.dat`.
pub fn build_block_info_request(filename: &str, offset: u32) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(12 + 4 + 4 + 100);
    pkg.extend_from_slice(&BLOCK_DATA_PREFIX);
    pkg.extend_from_slice(&offset.to_le_bytes());
    pkg.extend_from_slice(&BLOCK_DATA_CHUNK_SIZE.to_le_bytes());
    // The length fields in BLOCK_DATA_PREFIX say 0x6E = 110, and the server
    // reads `length - 2` = 108 body bytes: offset(4) + size(4) + a 100-byte
    // filename slot (injoyai/tdx frame.go: `length = len(Data) + 2`,
    // `FrameInfo` packs 8 + 0x6E - 10 = 108 bytes).
    //
    // FIXED 2026-11-03: this builder previously padded the filename to 104
    // bytes (112-byte body) — the 4 stray tail bytes desynced the server's
    // stream parser, so it closed the connection after EVERY first chunk.
    // Single-chunk downloads worked; multi-chunk loops (block files, report
    // files) silently survived only via per-chunk reconnect churn, and the
    // zhb.zip report download (49 chunks) burned the server pool outright.
    // Verified after the fix: zhb.zip = 1,445,306 bytes / 49 chunks on ONE
    // connection, zero drops (examples/report_file_smoke.rs).
    let mut name_buf = [0u8; 100];
    let bytes = filename.as_bytes();
    let len = bytes.len().min(100);
    name_buf[..len].copy_from_slice(&bytes[..len]);
    pkg.extend_from_slice(&name_buf);
    pkg
}

/// Build a `GetCompanyInfoCategory` request (F10 目录) for one stock.
///
/// Wire layout per pytdx `get_company_info_category.py` (`<H6sI` after the
/// 12-byte prefix — market u16, code 6B, zero u32) and injoyai/tdx
/// `model_company.go` (`market u16 + code + 4 zero bytes`). The previous
/// liang-tdx builder sent `market u8 + code + category u8`; the trailing
/// "category" byte was a misread — neither reference client sends a section
/// selector here (the response returns the WHOLE F10 menu).
pub fn build_company_info_category_request(market: u8, code: &str) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(12 + 2 + 6 + 4);
    pkg.extend_from_slice(&COMPANY_CAT_PREFIX);
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    let code_bytes = pack_code(code);
    pkg.extend_from_slice(&code_bytes);
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg
}

/// Build a `GetCompanyInfoContent` request (F10 文本内容).
///
/// Fetches `length` bytes of an F10 section starting at `offset`, within the
/// file named by `GetCompanyInfoCategory`. Wire layout per pytdx
/// `get_company_info_content.py` (`<H6sH80sIII` after the 12-byte prefix —
/// market u16, code 6B, zero u16, filename 80B, start u32, length u32, zero
/// u32) and injoyai/tdx `model_company.go` (identical). The previous
/// liang-tdx builder omitted market/code and used u16 offsets — never
/// live-verified; fixed 2026-11-03 against both references.
pub fn build_company_info_content_request(
    market: u8,
    code: &str,
    name: &str,
    start: u32,
    length: u32,
) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(12 + 2 + 6 + 2 + 80 + 4 + 4 + 4);
    pkg.extend_from_slice(&COMPANY_CNT_PREFIX);
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    let code_bytes = pack_code(code);
    pkg.extend_from_slice(&code_bytes);
    pkg.extend_from_slice(&0u16.to_le_bytes());
    let mut name_buf = [0u8; 80];
    let bytes = name.as_bytes();
    let len = bytes.len().min(80);
    name_buf[..len].copy_from_slice(&bytes[..len]);
    pkg.extend_from_slice(&name_buf);
    pkg.extend_from_slice(&start.to_le_bytes());
    pkg.extend_from_slice(&length.to_le_bytes());
    pkg.extend_from_slice(&0u32.to_le_bytes());
    pkg
}

/// Parse the `GetBlockInfoMeta` response for a single file.
///
/// Wire layout (per tdxrs `parse_block_info_meta`, parsers.rs:943):
/// `u32 size + 1B separator + 32B hash + 1B pad = 38 bytes`. The server
/// returns ONE meta row for the requested file (not a list). The filename
/// is not echoed; the caller stamps [`crate::types::BlockFileMeta::filename`]
/// from the request.
pub fn parse_block_meta_response(body: &[u8]) -> Result<crate::types::BlockFileMeta> {
    const MIN_LEN: usize = 4 + 1 + 32 + 1; // 38
    if body.len() < MIN_LEN {
        return Err(anyhow::anyhow!(
            "body too short for block meta: {} bytes (need >= {})",
            body.len(),
            MIN_LEN
        ));
    }

    let size = u32_from_le(&body[0..4]);
    // body[4] is a 1-byte separator (observed '\0' / 0xFF in captures).
    let hash_bytes = &body[5..37];
    let hash: String = hash_bytes.iter().map(|b| format!("{:02x}", b)).collect();
    // body[37] is a 1-byte trailing pad (discarded).

    Ok(crate::types::BlockFileMeta {
        filename: String::new(),
        size,
        hash,
    })
}

/// Parse the `GetBlockInfo` chunked download response.
///
/// pytdx strips a 4-byte leading length header from each segment and returns
/// the raw binary payload (to be concatenated across chunks). Returns the
/// payload bytes without the header.
pub fn parse_block_info_response(body: &[u8]) -> Result<Vec<u8>> {
    if body.len() < 4 {
        return Ok(Vec::new());
    }
    // The leading u32 is the chunk length encoded by the server.
    // The remainder is the raw .dat segment.
    Ok(body[4..].to_vec())
}

/// Parse the `GetCompanyInfoCategory` response.
///
/// Wire layout: 2-byte count followed by `count` rows of 152 bytes:
/// `{ name[64] + filename[80] + u32 start + u32 length }`.
pub fn parse_company_info_category_response(
    body: &[u8],
) -> Result<Vec<crate::types::CompanyInfoCategory>> {
    if body.len() < 2 {
        return Ok(Vec::new());
    }

    let count = u16_from_le(&body[0..2]) as usize;
    const ROW_LEN: usize = 64 + 80 + 4 + 4; // 152
    let mut pos = 2usize;
    let mut entries = Vec::with_capacity(count);

    for _ in 0..count {
        if pos + ROW_LEN > body.len() {
            break;
        }

        let (name_cow, _, _) = encoding_rs::GBK.decode(&body[pos..pos + 64]);
        let name = name_cow.trim_end_matches('\0').trim().to_string();
        pos += 64;

        let (fname_cow, _, _) = encoding_rs::GBK.decode(&body[pos..pos + 80]);
        let filename = fname_cow.trim_end_matches('\0').trim().to_string();
        pos += 80;

        let start = u32_from_le(&body[pos..pos + 4]);
        pos += 4;
        let length = u32_from_le(&body[pos..pos + 4]);
        pos += 4;

        entries.push(crate::types::CompanyInfoCategory {
            name,
            filename,
            start,
            length,
        });
    }

    Ok(entries)
}

/// Parse the `GetCompanyInfoContent` response.
///
/// Wire layout per pytdx `get_company_info_content.py`: a 12-byte header
/// whose last field is a u16 content length (at bytes [10..12]), followed by
/// exactly `length` bytes of GBK text. Returns the decoded text (trailing
/// NULs trimmed). Short/malformed bodies yield an empty string rather than
/// an error — an empty F10 section is a legitimate server response.
pub fn parse_company_info_content_response(body: &[u8]) -> Result<String> {
    if body.len() < 12 {
        return Ok(String::new());
    }
    // SAFETY: guarded by the length check above.
    let length = u16_from_le(&body[10..12]) as usize;
    let end = (12 + length).min(body.len());
    let (text_cow, _, _) = encoding_rs::GBK.decode(&body[12..end]);
    Ok(text_cow.trim_end_matches('\0').to_string())
}

// ============================================================
// Security count (get_security_count, 0x044E)
//
// Wire layout per pytdx `get_security_count.py` (live example in its
// docstring: SZ=6631 / SH=13115 as of the pytdx era) and injoyai/tdx
// `model_count.go` (same trailing mystery constant 75 c7 33 01).
// ============================================================

/// Wire prefix for `GetSecurityCount` (`0c 0c 18 6c 00 01 08 00 08 00 4e 04`).
const SECURITY_COUNT_PREFIX: [u8; 12] = [
    0x0C, 0x0C, 0x18, 0x6C, 0x00, 0x01, 0x08, 0x00, 0x08, 0x00, 0x4E, 0x04,
];

/// Trailing 4-byte constant of the security-count request (meaning unknown —
/// carried verbatim from pytdx / injoyai; both send `75 c7 33 01`).
const SECURITY_COUNT_TAIL: [u8; 4] = [0x75, 0xC7, 0x33, 0x01];

/// Build a `GetSecurityCount` request: total securities in one market.
///
/// This is the canonical termination condition for `GetSecurityList`
/// pagination (`0x0450`): page until `start + page_len >= count`. Total
/// packet = 12 prefix + market u16 + 4 tail = 18 bytes.
pub fn build_security_count_request(market: u16) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(18);
    pkg.extend_from_slice(&SECURITY_COUNT_PREFIX);
    pkg.extend_from_slice(&market.to_le_bytes());
    pkg.extend_from_slice(&SECURITY_COUNT_TAIL);
    pkg
}

/// Parse the `GetSecurityCount` response: a single u16 LE count.
pub fn parse_security_count_response(body: &[u8]) -> Result<u16> {
    if body.len() < 2 {
        return Err(anyhow!(
            "security-count body too short: {} bytes",
            body.len()
        ));
    }
    Ok(u16_from_le(&body[0..2]))
}

// ============================================================
// Call auction (集合竞价, 0x056A)
//
// Wire layout per injoyai/tdx (MIT) `protocol/model_call_auction.go` —
// the only open-source implementation of this command found (not in
// pytdx / mootdx / rustdx / tdxrs). Absorbed 2026-11-03; see
// docs/injoyai-comparison.md §4-A3.
// ============================================================

/// Wire prefix for the call-auction request (`0c 06 18 75 00 01 1e 00 1e 00 6a 05`).
///
/// Reconstructed from injoyai's generic `Frame.Bytes()` writer for
/// `Control01 + TypeCallAuction` (their captured example frame:
/// `0c 00000000 01 1e00 1e00 6a05 …`). Length field = 0x1e = 30 = 28 data
/// bytes + 2 type bytes.
const CALL_AUCTION_PREFIX: [u8; 12] = [
    0x0C, 0x06, 0x18, 0x75, 0x00, 0x01, 0x1E, 0x00, 0x1E, 0x00, 0x6A, 0x05,
];

/// Trailing 20 bytes of the call-auction request (carried verbatim from
/// injoyai `callAuction.Frame`; `f4 01` = 500 = max requested snapshots).
const CALL_AUCTION_TAIL: [u8; 20] = [
    0x00, 0x00, 0x00, 0x00, //
    0x03, 0x00, 0x00, 0x00, //
    0x00, 0x00, 0x00, 0x00, //
    0x00, 0x00, 0x00, 0x00, //
    0xF4, 0x01, 0x00, 0x00, //
];

/// Build a call-auction request (集合竞价快照) for one stock.
///
/// The server responds with the day's auction snapshots: opening auction
/// 09:15–09:25 (both markets) and closing auction 14:57–15:00 (SH observed
/// in injoyai captures). Total packet = 12 prefix + market u16 + code 6B +
/// 20 tail = 40 bytes.
pub fn build_call_auction_request(market: u8, code: &str) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(40);
    pkg.extend_from_slice(&CALL_AUCTION_PREFIX);
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    pkg.extend_from_slice(&pack_code(code));
    pkg.extend_from_slice(&CALL_AUCTION_TAIL);
    pkg
}

/// Parse the call-auction response: `num(u16)` + `num` rows of 16 bytes.
///
/// Row layout (injoyai `callAuction.Decode`, plus their 2026-08-06 signedness
/// fix): `time(u16, h*60+m)` + `price(f32 LE, 元)` + `matched(u32 LE, 手)` +
/// `unmatched(i32 LE, signed — positive = 买盘排队, negative = 卖盘排队)` +
/// `pad(1B)` + `second(1B)`. The unmatched field MUST be read as a full
/// signed i32: reading only the low 2 bytes flips the side for queues over
/// 32767 手 (injoyai's exact regression, e.g. +109912 = 0x0001AD58 whose
/// low half reads −21160).
pub fn parse_call_auction_response(body: &[u8]) -> Result<Vec<crate::types::CallAuctionBar>> {
    if body.len() < 2 {
        return Ok(Vec::new());
    }
    let num = u16_from_le(&body[0..2]) as usize;
    let mut pos = 2usize;
    let mut rows = Vec::with_capacity(num);

    for _ in 0..num {
        if pos + 16 > body.len() {
            break;
        }
        // SAFETY: bounds-checked immediately above.
        let minutes = u16_from_le(&body[pos..pos + 2]) as u32;
        // SAFETY: f32::from_le_bytes on a fixed 4-byte slice.
        let price = f32::from_le_bytes(body[pos + 2..pos + 6].try_into().unwrap()) as f64;
        let matched = u32::from_le_bytes(body[pos + 6..pos + 10].try_into().unwrap());
        let unmatched_raw = i32::from_le_bytes(body[pos + 10..pos + 14].try_into().unwrap());
        let second = body[pos + 15];

        rows.push(crate::types::CallAuctionBar {
            time: format!("{:02}:{:02}:{:02}", minutes / 60, minutes % 60, second),
            price,
            matched,
            unmatched: unmatched_raw.unsigned_abs(),
            unmatched_is_buy: unmatched_raw >= 0,
        });
        pos += 16;
    }

    Ok(rows)
}

// ---- Helper functions ----

#[inline]
fn u16_from_le(b: &[u8]) -> u16 {
    u16::from_le_bytes([b[0], b[1]])
}

#[inline]
fn u32_from_le(b: &[u8]) -> u32 {
    u32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

#[inline]
fn f32_from_le(b: &[u8]) -> f32 {
    f32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

/// Pack a stock code string into exactly 6 bytes (ASCII, zero-padded).
fn pack_code(code: &str) -> [u8; 6] {
    let mut buf = [0u8; 6];
    let bytes = code.as_bytes();
    let len = bytes.len().min(6);
    buf[..len].copy_from_slice(&bytes[..len]);
    buf
}

/// Zlib decompress data.
fn zlib_decompress(data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = ZlibDecoder::new(data);
    let mut decompressed = Vec::new();
    decoder.read_to_end(&mut decompressed)?;
    Ok(decompressed)
}

/// Determine price coefficient based on security type (matches tdxpy SECURITY_COEFFICIENT).
///
/// Used by the quotes parser and the 逐笔成交 parser (transaction prices are
/// cumulative varint deltas in the same coefficient units: 0.01 元 for stocks,
/// 0.001 元 for funds — cross-validated against injoyai/tdx `basePrice`).
pub(crate) fn security_coefficient(market: u8, code: &str) -> f64 {
    let prefix2 = if code.len() >= 2 { &code[0..2] } else { "" };
    if market == 0 {
        // SZ
        match prefix2 {
            "20" => 0.01,                               // SZ B stock
            "39" => 0.01,                               // SZ index
            "15" | "16" => 0.001,                       // SZ fund
            "10" | "11" | "12" | "13" | "14" => 0.0001, // SZ bond
            _ => 0.01,                                  // SZ A stock (00, 30)
        }
    } else {
        // SH
        match prefix2 {
            "90" => 0.001,                                            // SH B stock
            "00" | "88" | "99" => 0.01,                               // SH index
            "50" | "51" => 0.001,                                     // SH fund
            "01" | "10" | "11" | "12" | "13" | "14" | "20" => 0.0001, // SH bond
            _ => 0.01,                                                // SH A stock (60, 68)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Daily kline category = CAT_DAILY = 4 (see types.rs).
    const CAT_DAILY: u8 = 4;

    /// Regression for the original production panic: TDX server returned a
    /// 2-byte body (a malformed count) advertising N bars but providing no
    /// bar bytes. Before the bounds guard this indexed `body[2..6]` inside
    /// `get_datetime` and tore the process down.
    #[test]
    fn test_parse_kline_response_truncated_body_no_panic() {
        // 2-byte body claiming ret_count = 5 but offering zero bar bytes.
        let short = [5u8, 0];
        let r = parse_kline_response(&short, CAT_DAILY, false);
        assert!(r.is_ok(), "should not panic, got {:?}", r);
        assert!(r.unwrap().is_empty(), "truncated body should yield no bars");
    }

    /// Body that advertises 3 bars but only carries bytes for one. The guard
    /// must stop the loop after the first bar without indexing past the end.
    #[test]
    fn test_parse_kline_response_partial_body() {
        // Daily bar = 4B date + 4 prices (1B each since small) + 4B vol + 4B amount = 16B.
        // Construct: count=3, then a single well-formed bar (16B), then nothing.
        let mut buf = vec![3u8, 0]; // ret_count = 3
        // One daily bar: a packed date, four zero-diff prices, vol, amount.
        buf.extend_from_slice(&[0x21u8, 0x08, 0x07, 0xE6]); // date = 20260731 packed-ish
        buf.extend_from_slice(&[0u8; 12]); // remaining bar bytes
        let r = parse_kline_response(&buf, CAT_DAILY, false);
        assert!(r.is_ok(), "should not panic, got {:?}", r);
        // We only require "no panic" — the partial bars beyond the first may
        // be 0 or 1 depending on guard exactness, both acceptable.
    }

    /// A well-formed empty-body response parses cleanly (regression guard).
    #[test]
    fn test_parse_kline_response_empty() {
        let r = parse_kline_response(&[], CAT_DAILY, false);
        assert!(r.is_ok());
        assert!(r.unwrap().is_empty());
    }

    /// Index klines require the extra up/down count pair — verify the index
    /// path also bails on truncation instead of panicking.
    #[test]
    fn test_parse_kline_response_index_truncated() {
        let short = [1u8, 0]; // 1 index bar promised, none delivered
        let r = parse_kline_response(&short, CAT_DAILY, true);
        assert!(r.is_ok());
        assert!(r.unwrap().is_empty());
    }

    /// parse_quotes_response on a truncated body must not panic.
    #[test]
    fn test_parse_quotes_response_truncated_no_panic() {
        // 4-byte header (skip + num_stock=1) then a single byte body — far too short.
        let mut buf = vec![0xB1u8, 0xCB, 1u8, 0]; // marker + num_stock = 1
        buf.push(0); // only 1 byte of "bar"
        let r = parse_quotes_response(&buf);
        assert!(r.is_ok());
        assert!(r.unwrap().is_empty());
    }

    /// parse_xdxr_response on a body that promises many events but delivers none.
    #[test]
    fn test_parse_xdxr_response_truncated_no_panic() {
        // 11 bytes minimum to pass the len() < 11 check, then a num field at [9..11]
        // advertising 5 events but offering zero event bytes.
        let mut buf = vec![0u8; 9];
        buf.push(5);
        buf.push(0);
        let r = parse_xdxr_response(&buf);
        assert!(r.is_ok());
        assert!(r.unwrap().is_empty());
    }

    // -------------------------------------------------------------------------
    // 午休边界（2026-11-03 实测定案，见 parse_kline_response 内注释）
    // -------------------------------------------------------------------------

    /// 15m kline category = CAT_MIN15 = 1（见 types.rs）。
    const CAT_MIN15: u8 = 1;

    /// 构造一根 15m bar 的原始字节：4B datetime（zip_day + minutes）+ 4 个
    /// 单字节零价差 + 4B vol f32 + 4B amount f32 = 16B。
    fn minute_bar_bytes(zip_day: u16, minutes: u16) -> Vec<u8> {
        let mut b = Vec::with_capacity(16);
        b.extend_from_slice(&zip_day.to_le_bytes());
        b.extend_from_slice(&minutes.to_le_bytes());
        b.extend_from_slice(&[0u8; 4]); // open/close/high/low 零价差（单字节 VLQ）
        b.extend_from_slice(&0f32.to_le_bytes());
        b.extend_from_slice(&0f32.to_le_bytes());
        b
    }

    /// 2026-11-03 的 zip_day 编码（get_datetime 口径：(d>>11)+2004=年，
    /// d%2048=MMDD）。
    fn zip_day_2026_11_03() -> u16 {
        (22u16 << 11) + 11 * 100 + 3 // 2026-11-03
    }

    /// 午休边界三态锁定：11:15 保留、**13:00 伪影改写为 11:30**（它就是
    /// 11:15–11:30 那根上午尾 bar，丢弃会丢真实行情）、13:15 保留。
    #[test]
    fn test_minute_kline_lunch_boundary_stamp_remap() {
        let mut body = vec![3u8, 0]; // ret_count = 3
        body.extend(minute_bar_bytes(zip_day_2026_11_03(), 11 * 60 + 15)); // 11:15
        body.extend(minute_bar_bytes(zip_day_2026_11_03(), 13 * 60)); //     13:00 伪影
        body.extend(minute_bar_bytes(zip_day_2026_11_03(), 13 * 60 + 15)); // 13:15
        let bars = parse_kline_response(&body, CAT_MIN15, false).expect("parse");
        assert_eq!(bars.len(), 3);
        assert_eq!(bars[0].datetime, "2026-11-03 11:15");
        assert_eq!(
            bars[1].datetime, "2026-11-03 11:30",
            "13:00 伪影必须改写为 11:30"
        );
        assert_eq!(
            bars[2].datetime, "2026-11-03 13:15",
            "13:15 是合法下午收盘时刻，原样保留"
        );
    }

    /// 13:00 改写只作用于分钟 K：日线（category=4）的时间戳不走该分支。
    #[test]
    fn test_daily_kline_unaffected_by_lunch_remap() {
        // 日线 datetime 是 4B packed 日期（get_datetime 的非分钟分支），与
        // 13:00 无关；这里只验证分钟分支判定不会误伤日线路径——用分钟体
        // 构造的 13:00 在日线下本来也不会出现（category=4 走 packed 日期）。
        let mut body = vec![1u8, 0];
        // packed date 20261103（u32 LE）
        body.extend_from_slice(&20261103u32.to_le_bytes());
        body.extend_from_slice(&[0u8; 12]);
        let bars = parse_kline_response(&body, CAT_DAILY, false).expect("parse daily");
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].datetime, "2026-11-03");
    }

    // ---------------------------------------------------------------------
    // security count（0x044E）请求/响应布局锁定（pytdx get_security_count.py）
    // ---------------------------------------------------------------------

    #[test]
    fn test_build_security_count_request_layout() {
        let pkg = build_security_count_request(0);
        assert_eq!(pkg.len(), 18);
        assert_eq!(
            &pkg[..12],
            &[
                0x0C, 0x0C, 0x18, 0x6C, 0x00, 0x01, 0x08, 0x00, 0x08, 0x00, 0x4E, 0x04
            ]
        );
        assert_eq!(&pkg[12..14], &[0x00, 0x00], "SZ market=0");
        assert_eq!(&pkg[14..18], &[0x75, 0xC7, 0x33, 0x01]);
        // SH market=1
        assert_eq!(&build_security_count_request(1)[12..14], &[0x01, 0x00]);
    }

    #[test]
    fn test_parse_security_count_response() {
        // pytdx docstring 实抓样本：深市 6631 (0x19e7)、沪市 13115 (0x333b)。
        assert_eq!(parse_security_count_response(&[0xe7, 0x19]).unwrap(), 6631);
        assert_eq!(parse_security_count_response(&[0x3b, 0x33]).unwrap(), 13115);
        assert!(parse_security_count_response(&[0x01]).is_err());
    }

    // ---------------------------------------------------------------------
    // 集合竞价（0x056A）：布局 + injoyai 2026-08-06 实盘回归场景
    // ---------------------------------------------------------------------

    #[test]
    fn test_build_call_auction_request_layout() {
        let pkg = build_call_auction_request(0, "000001");
        assert_eq!(pkg.len(), 40);
        assert_eq!(&pkg[..12], &CALL_AUCTION_PREFIX);
        assert_eq!(&pkg[12..14], &[0x00, 0x00]);
        assert_eq!(&pkg[14..20], b"000001");
        assert_eq!(&pkg[20..40], &CALL_AUCTION_TAIL);
    }

    /// injoyai model_call_auction_test.go 的实盘回归用例移植：未匹配量必须
    /// 读满 4 字节有符号数（+109912 的低 16 位 0xAD58 = -21160 会翻转方向）。
    #[test]
    fn test_parse_call_auction_unmatched_side_and_width() {
        let rec = |minute: u16, price: f32, matched: u32, unmatched: i32, sec: u8| -> Vec<u8> {
            let mut b = vec![0u8; 16];
            b[0..2].copy_from_slice(&minute.to_le_bytes());
            b[2..6].copy_from_slice(&price.to_le_bytes());
            b[6..10].copy_from_slice(&matched.to_le_bytes());
            b[10..14].copy_from_slice(&unmatched.to_le_bytes());
            b[15] = sec;
            b
        };
        let mut body = vec![3u8, 0];
        body.extend(rec(9 * 60 + 15, 11.75, 725, -78604, 0)); // 卖盘排队，|值|>32767
        body.extend(rec(9 * 60 + 15, 11.70, 920, 414, 9)); //   买盘未匹配
        body.extend(rec(9 * 60 + 24, 16.34, 5401, 109912, 57)); // 涨停一字买盘排队

        let rows = parse_call_auction_response(&body).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].time, "09:15:00");
        assert!((rows[0].price - 11.75).abs() < 1e-6);
        assert_eq!(rows[0].matched, 725);
        assert_eq!(rows[0].unmatched, 78604);
        assert!(!rows[0].unmatched_is_buy, "负值=卖盘排队");
        assert!(rows[1].unmatched_is_buy);
        assert_eq!(rows[2].unmatched, 109912, "不得按 int16 截断");
        assert!(
            rows[2].unmatched_is_buy,
            "正值=买盘排队，不得按 int16 截断翻转方向"
        );
        assert_eq!(rows[2].time, "09:24:57");
    }

    #[test]
    fn test_parse_call_auction_truncated_no_panic() {
        let mut body = vec![5u8, 0];
        body.extend_from_slice(&[0u8; 10]); // 半条记录
        let rows = parse_call_auction_response(&body).unwrap();
        assert!(rows.is_empty());
        assert!(parse_call_auction_response(&[]).unwrap().is_empty());
    }

    // ---------------------------------------------------------------------
    // F10 请求布局（2026-11-03 修正后，与 pytdx `<H6sI` / `<H6sH80sIII` 对齐）
    // ---------------------------------------------------------------------

    #[test]
    fn test_build_company_info_category_request_layout() {
        let pkg = build_company_info_category_request(1, "600000");
        assert_eq!(pkg.len(), 24);
        assert_eq!(
            &pkg[..12],
            &[
                0x0C, 0x0F, 0x10, 0x9B, 0x00, 0x01, 0x0E, 0x00, 0x0E, 0x00, 0xCF, 0x02
            ]
        );
        assert_eq!(&pkg[12..14], &[0x01, 0x00], "market u16 LE");
        assert_eq!(&pkg[14..20], b"600000");
        assert_eq!(&pkg[20..24], &[0, 0, 0, 0], "trailing u32 zero");
    }

    #[test]
    fn test_build_company_info_content_request_layout() {
        let pkg = build_company_info_content_request(1, "600000", "zjbh.txt", 1024, 4096);
        assert_eq!(pkg.len(), 12 + 2 + 6 + 2 + 80 + 4 + 4 + 4);
        assert_eq!(
            &pkg[..12],
            &[
                0x0C, 0x07, 0x10, 0x9C, 0x00, 0x01, 0x68, 0x00, 0x68, 0x00, 0xD0, 0x02
            ]
        );
        assert_eq!(&pkg[12..14], &[0x01, 0x00], "market u16 LE");
        assert_eq!(&pkg[14..20], b"600000");
        assert_eq!(&pkg[20..22], &[0, 0]);
        let name = std::str::from_utf8(&pkg[22..30]).unwrap();
        assert_eq!(name, "zjbh.txt");
        assert!(pkg[30..102].iter().all(|&b| b == 0));
        assert_eq!(&pkg[102..106], &1024u32.to_le_bytes(), "start u32");
        assert_eq!(&pkg[106..110], &4096u32.to_le_bytes(), "length u32");
        assert_eq!(&pkg[110..114], &[0, 0, 0, 0]);
    }

    #[test]
    fn test_parse_company_info_content_slices_length_header() {
        // pytdx parseResponse: 跳 12B 头，[10..12] 为 u16 长度，内容 GBK。
        let gbk = {
            let (cow, _, _) = encoding_rs::GBK.encode("行业: 银行");
            cow.into_owned()
        };
        let mut body = vec![0u8; 12];
        body[10..12].copy_from_slice(&(gbk.len() as u16).to_le_bytes());
        body.extend_from_slice(&gbk);
        let text = parse_company_info_content_response(&body).unwrap();
        assert!(text.contains("银行"));
        // 短体（<12B）→ 空串不报错
        assert!(
            parse_company_info_content_response(&[0u8; 5])
                .unwrap()
                .is_empty()
        );
    }
}
