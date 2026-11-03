//! TDX 分时（intraday minute-time）协议模块 — ported from rustdx v1.7.0 (MIT).
//!
//! Source: <https://github.com/jackluo2012/rustdx> `src/tcp/stock/minute_time.rs`
//! and `src/tcp/stock/history_minute_time.rs` (crates.io `rustdx-complete`
//! 1.7.0, 2026-09-07). Adapted to liang-tdx conventions: pure `Vec`-returning
//! parsers (defensive-empty on any inconsistency instead of garbage), the
//! [`crate::client::TdxClient`] retry framework, and `MinuteBar` types. The
//! core algorithm (varint decode, forward-exhaustion data-block location,
//! 2026-09 format detection) is ported verbatim, including the two
//! live-captured 2026-09-07 hex regression samples embedded in the tests.
//!
//! Two endpoints:
//! - **当日分时** — pytdx `get_minute_time_data`, cmd head `0c 1b 08 00`.
//!   The response switched to a new format in 2026-09: an 11-byte header
//!   whose bytes 5..11 echo the requested code (format anchor) + a variable
//!   count (observed 29~32) of snapshot varints + `num × 3` data varints
//!   that must exhaust the response exactly. pytdx misparses that layout
//!   (symptom: first price 0.01 — re-observed 2026-11-02, see leigong task
//!   research/tdx-depth-probe.md §4); the legacy layout (count + skip2 +
//!   3 varints/point) is kept as the fallback path via the code anchor.
//! - **历史分时按日** — pytdx `get_history_minute_time_data`, cmd head
//!   `0c 01 30 00`. Layout stable since the pytdx era (count + skip4 +
//!   3 varints/point). Live depth reaches back to ~2000 or the listing
//!   date (deepest free minute source found; one request per stock per
//!   day). Non-trading days return empty — or the PREVIOUS session's data
//!   as an aliasing snapshot (observed on suspension days), so a non-empty
//!   result is not proof the requested date traded.

use crate::types::MinuteBar;

/// 当日分时请求包头（12B 固定，rustdx `MinuteTime::SEND`）。
const MINUTE_TIME_PREFIX: [u8; 12] = [
    0x0c, 0x1b, 0x08, 0x00, 0x01, 0x01, 0x0e, 0x00, 0x0e, 0x00, 0x1d, 0x05,
];

/// 历史分时请求包头（12B 固定，rustdx `HistoryMinuteTime::SEND`）。
const HISTORY_MINUTE_TIME_PREFIX: [u8; 12] = [
    0x0c, 0x01, 0x30, 0x00, 0x01, 0x01, 0x0d, 0x00, 0x0d, 0x00, 0xb4, 0x0f,
];

/// Build a 当日分时 request:
/// `prefix(12) + market(u16 LE) + code(6B) + 0(4B)` = 24 bytes.
pub fn build_minute_time_request(market: u8, code: &str) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(24);
    pkg.extend_from_slice(&MINUTE_TIME_PREFIX);
    pkg.extend_from_slice(&(market as u16).to_le_bytes());
    pkg.extend_from_slice(&pack_code(code));
    pkg.extend_from_slice(&[0u8; 4]);
    pkg
}

/// Build a 历史分时 request for one trading day:
/// `prefix(12) + date(u32 LE, YYYYMMDD) + market(u8) + code(6B)` = 23 bytes.
pub fn build_history_minute_time_request(market: u8, code: &str, date: u32) -> Vec<u8> {
    let mut pkg = Vec::with_capacity(23);
    pkg.extend_from_slice(&HISTORY_MINUTE_TIME_PREFIX);
    pkg.extend_from_slice(&date.to_le_bytes());
    pkg.push(market);
    pkg.extend_from_slice(&pack_code(code));
    pkg
}

/// Today as YYYYMMDD in local time (host TZ is Asia/Shanghai) — the date
/// [`crate::client::TdxClient::fetch_minute_time_data`] falls back to when
/// the 当日 endpoint comes back empty/undecodable.
pub(crate) fn today_ymd() -> u32 {
    chrono::Local::now()
        .format("%Y%m%d")
        .to_string()
        .parse()
        .unwrap_or(0)
}

/// Parse a 当日分时 response body (decompressed). Dual-path:
///
/// - **2026-09 new format** — detected by the code anchor
///   (`v[2..4] == [0,0] && v[5..11] == code`): head 11 bytes, then a
///   variable count of snapshot varints, then `num × 3` data varints that
///   must end exactly at the response end. The data block is located by
///   forward exhaustion ([`locate_data_block`]) because the varint encoding
///   is not self-synchronizing.
/// - **legacy format** — `num(u16) + skip(2) + num × 3` varints.
///
/// Any inconsistency (truncation, price out of range, block not exhausting)
/// yields an EMPTY vec — never garbage (defensive-empty convention).
pub fn parse_minute_time_response(body: &[u8], code: &str) -> Vec<MinuteBar> {
    if body.len() < 4 {
        return Vec::new();
    }
    let num = u16::from_le_bytes([body[0], body[1]]) as usize;

    let is_new = body.len() >= 11 && body[2..4] == [0, 0] && &body[5..11] == code.as_bytes();
    if is_new {
        return locate_data_block(body, num).unwrap_or_default();
    }

    match decode_points(body, 4, num) {
        Some((data, end)) if data.len() == num && end + 8 >= body.len() && prices_valid(&data) => {
            data
        }
        _ => Vec::new(),
    }
}

/// Parse a 历史分时 response body: `num(u16) + skip(4) + num × 3` varints.
/// Defensive-empty on any inconsistency (same convention as above).
pub fn parse_history_minute_time_response(body: &[u8]) -> Vec<MinuteBar> {
    if body.len() < 6 {
        return Vec::new();
    }
    let num = u16::from_le_bytes([body[0], body[1]]) as usize;
    match decode_points(body, 6, num) {
        Some((data, end)) if data.len() == num && end + 8 >= body.len() && prices_valid(&data) => {
            data
        }
        _ => Vec::new(),
    }
}

/// Sanity range for a decoded minute price (元): covers every A-share from
/// 1 分仙股 (defensive floor) to 100000 元. A decode landing outside means
/// the varint stream was cut at the wrong boundary → reject.
fn prices_valid(data: &[MinuteBar]) -> bool {
    data.iter().all(|d| (0.01..=100_000.0).contains(&d.price))
}

/// Varint decode, bounds-checked: first byte = 6 data bits + bit6 sign
/// (0 = positive) + bit7 continuation; each continuation byte adds 7 bits
/// (shifts 6, 13, 20, …). Returns `None` past the end of the buffer.
///
/// Wire-compatible with [`crate::protocol::get_price`] (same bit layout)
/// but `Option`-returning so the exhaustive locator can probe safely.
pub(crate) fn price_checked(arr: &[u8], pos: &mut usize) -> Option<i32> {
    let mut shl = 6;
    let mut bit = *arr.get(*pos)? as i32;
    let mut res = bit & 0x3f;
    let sign = (bit & 0x40) == 0;
    while (bit & 0x80) != 0 {
        *pos += 1;
        bit = *arr.get(*pos)? as i32;
        res += (bit & 0x7f) << shl;
        shl += 7;
    }
    *pos += 1;
    Some(if sign { res } else { -res })
}

/// Locate the minute data block inside a 2026-09 new-format response.
///
/// Response = 11-byte header + a variable count of head varints (snapshot
/// fields: last price, prev-close/open/high/low deltas, totals … observed
/// 29~32, content-dependent, NOT skippable by count) + `num × 3` data
/// varints, with the data block exhausting the response exactly.
///
/// The varint encoding is not self-synchronizing (a bit7=0 byte may be a
/// single varint OR the tail of a multi-byte one), so backward splitting
/// from the end is ambiguous — instead enumerate forward: collect every
/// varint start offset from 11, then for each candidate boundary require
/// `num × 3` varints decoding to valid prices and ending exactly at
/// `v.len()`. Verified unique across live SH/SZ samples (rustdx §2.3).
fn locate_data_block(v: &[u8], num_points: usize) -> Option<Vec<MinuteBar>> {
    // Collect the start offset of every varint from byte 11 onward.
    let mut starts = Vec::new();
    let mut pos = 11;
    while pos < v.len() {
        starts.push(pos);
        price_checked(v, &mut pos)?;
    }

    let need = num_points * 3;
    if need == 0 {
        return Some(Vec::new());
    }
    if starts.len() < need {
        return None;
    }
    for &start in &starts[..=starts.len() - need] {
        if let Some((data, end)) = decode_points(v, start, num_points)
            && end == v.len()
            && prices_valid(&data)
        {
            return Some(data);
        }
    }
    None
}

/// Decode `num` minute points from `pos`: 3 varints each (price delta /
/// reserved / volume), price reconstructed by accumulating deltas, scaled
/// by /100. Returns the points and the end position; `None` on any
/// out-of-bounds read.
fn decode_points(v: &[u8], pos: usize, num: usize) -> Option<(Vec<MinuteBar>, usize)> {
    let mut pos = pos;
    let mut out = Vec::with_capacity(num.min(241));
    let mut last_price = 0i32;
    for _ in 0..num {
        let price_raw = price_checked(v, &mut pos)?;
        let _reserved = price_checked(v, &mut pos)?;
        let vol = price_checked(v, &mut pos)?;
        last_price += price_raw;
        out.push(MinuteBar {
            price: last_price as f64 / 100.0,
            vol,
        });
    }
    Some((out, pos))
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

    fn hex_to_bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    // ── 请求构造（字节布局锁定，rustdx test_minute_time_send_bytes 同款） ──

    #[test]
    fn build_minute_time_request_layout() {
        let pkg = build_minute_time_request(0, "000001");
        assert_eq!(pkg.len(), 24);
        assert_eq!(&pkg[0..12], &MINUTE_TIME_PREFIX);
        assert_eq!(
            &pkg[0..12],
            &[
                0x0c, 0x1b, 0x08, 0x00, 0x01, 0x01, 0x0e, 0x00, 0x0e, 0x00, 0x1d, 0x05
            ]
        );
        assert_eq!(&pkg[12..14], &[0x00, 0x00], "SZ market=0 as u16 LE");
        assert_eq!(&pkg[14..20], b"000001");
        assert_eq!(&pkg[20..24], &[0, 0, 0, 0]);
        // SH market=1
        assert_eq!(
            &build_minute_time_request(1, "600000")[12..14],
            &[0x01, 0x00]
        );
    }

    #[test]
    fn build_history_minute_time_request_layout() {
        let pkg = build_history_minute_time_request(1, "600519", 20260902);
        assert_eq!(pkg.len(), 23);
        assert_eq!(
            &pkg[0..12],
            &[
                0x0c, 0x01, 0x30, 0x00, 0x01, 0x01, 0x0d, 0x00, 0x0d, 0x00, 0xb4, 0x0f
            ]
        );
        assert_eq!(&pkg[12..16], &20260902u32.to_le_bytes());
        assert_eq!(pkg[16], 1, "SH market=1 as u8");
        assert_eq!(&pkg[17..23], b"600519");
    }

    // ── 旧格式（pytdx 时代布局；validate_minute.rs 原临时实现同款字节模式） ──

    /// 旧协议：num=2 + skip(2)，点1 (+900,0,100) 点2 (+50,0,80) → 9.00/9.50 元。
    #[test]
    fn parse_minute_time_legacy_format() {
        let mut v = vec![0x02, 0x00, 0x00, 0x00];
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0xa4, 0x01]); // +900, 0, 100
        v.extend_from_slice(&[0x32, 0x00, 0x90, 0x01]); // +50, 0, 80
        let data = parse_minute_time_response(&v, "000001");
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].price, 9.0);
        assert_eq!(data[0].vol, 100);
        assert_eq!(data[1].price, 9.5);
        assert_eq!(data[1].vol, 80);
    }

    /// 历史分时旧格式：num=2 + skip(4)，价格累加还原。
    #[test]
    fn parse_history_legacy_format() {
        let mut v = vec![0x02, 0x00, 0x00, 0x00, 0x00, 0x00]; // num=2 + skip(4)
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0xa4, 0x01]); // +900, 0, 100
        v.extend_from_slice(&[0x32, 0x00, 0x90, 0x01]); // +50, 0, 80
        let data = parse_history_minute_time_response(&v);
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].price, 9.0);
        assert_eq!(data[0].vol, 100);
        assert_eq!(data[1].price, 9.5);
        assert_eq!(data[1].vol, 80);
    }

    /// 截断响应：num 声明 10 但只有 1 点 → 空（防御性约定，不产垃圾）。
    #[test]
    fn parse_truncated_returns_empty() {
        let mut v = vec![0x0a, 0x00, 0x00, 0x00];
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0x64]); // only 1 point-ish
        assert!(parse_minute_time_response(&v, "000001").is_empty());

        let mut h = vec![0x0a, 0x00, 0x00, 0x00, 0x00, 0x00];
        h.extend_from_slice(&[0x84, 0x0e, 0x00, 0xa4, 0x01]);
        assert!(parse_history_minute_time_response(&h).is_empty());
    }

    /// 价格越界（>100000 元）→ 校验失败返回空。
    #[test]
    fn parse_invalid_price_returns_empty() {
        // price = 20_000_000（即 200000 元）：varint = 80 b4 89 13
        let mut v = vec![0x01, 0x00, 0x00, 0x00];
        v.extend_from_slice(&[0x80, 0xb4, 0x89, 0x13, 0x00, 0xa4, 0x01]);
        assert!(parse_minute_time_response(&v, "000001").is_empty());
    }

    /// 过短响应（<4 / <6 字节）→ 空，不 panic。
    #[test]
    fn parse_short_body_no_panic() {
        assert!(parse_minute_time_response(&[], "000001").is_empty());
        assert!(parse_minute_time_response(&[0x01], "000001").is_empty());
        assert!(parse_history_minute_time_response(&[]).is_empty());
        assert!(parse_history_minute_time_response(&[0x01, 0x00, 0x00]).is_empty());
    }

    // ── 新格式定位算法（locate_data_block） ──

    /// 正向穷举定位：头部 2 个 varint（+100, -9）+ 数据 2 点 6 个 varint，
    /// 恰好耗尽到末尾 → 应解出 2 点。
    #[test]
    fn locate_data_block_finds_unique_start() {
        let mut v = vec![0u8; 11];
        v.extend_from_slice(&[0xe4, 0x00, 0x49]); // +100, -9
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0xa4, 0x01]); // +900, 0, 100
        v.extend_from_slice(&[0x32, 0x00, 0x90, 0x01]); // +50, 0, 80
        let data = locate_data_block(&v, 2).expect("should locate the data block");
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].price, 9.0);
        assert_eq!(data[0].vol, 100);
        assert_eq!(data[1].price, 9.5);
        assert_eq!(data[1].vol, 80);
    }

    /// 数据块未耗尽到响应末尾（尾部残留 varint）→ 无解返回 None。
    #[test]
    fn locate_data_block_requires_full_consumption() {
        let mut v = vec![0u8; 11];
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0x64]); // 1 point: +900, 0, 100
        v.extend_from_slice(&[0x32]); // leftover +50
        assert!(locate_data_block(&v, 1).is_none());
    }

    /// 点数声明超出实际 varint 数 → None。
    #[test]
    fn locate_data_block_insufficient_vars() {
        let mut v = vec![0u8; 11];
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0xa4, 0x01]); // 3 varints only
        assert!(locate_data_block(&v, 5).is_none());
    }

    /// num=0 的新格式响应 → Some(空)（合法：无数据日）。
    #[test]
    fn locate_data_block_zero_points() {
        let v = vec![0u8; 11];
        assert!(
            locate_data_block(&v, 0)
                .expect("zero points is decodable")
                .is_empty()
        );
    }

    /// code 锚点不匹配（伪造 code 头）→ 不走新协议路径；数据区过不了
    /// 旧协议校验 → 空。
    #[test]
    fn parse_new_protocol_code_mismatch_returns_empty() {
        let mut v = vec![0x02, 0x00, 0x00, 0x00, 0x00];
        v.extend_from_slice(b"999999");
        v.extend_from_slice(&[0x84, 0x0e, 0x00, 0xa4, 0x01, 0x32, 0x00, 0x90, 0x01]);
        assert!(parse_minute_time_response(&v, "000001").is_empty());
    }

    // ── varint 解码器 ──

    /// 单字节正/负值与多字节续接（与 protocol::get_price 同比特布局）。
    /// +100 = 100&0x3f(36)|0x80 → [0xa4, 0x01]（36 + 1<<6）；+900 → [0x84, 0x0e]。
    #[test]
    fn price_checked_round_trip() {
        let v = [0x49u8, 0x00, 0xa4, 0x01, 0x84, 0x0e];
        let mut pos = 0usize;
        assert_eq!(price_checked(&v, &mut pos), Some(-9)); // 9 | sign bit
        assert_eq!(pos, 1);
        assert_eq!(price_checked(&v, &mut pos), Some(0));
        assert_eq!(pos, 2);
        assert_eq!(price_checked(&v, &mut pos), Some(100));
        assert_eq!(pos, 4);
        assert_eq!(price_checked(&v, &mut pos), Some(900));
        assert_eq!(pos, 6);
        assert_eq!(price_checked(&v, &mut pos), None, "past end must be None");
    }

    // ── 2026-09-07 实盘抓包回归（rustdx v1.7.0 内嵌样本，原样搬运） ──

    /// 深市 000001 平安银行，盘中 195 点完整新协议响应：
    /// 头 11 字节（数量 0xc3=195 + 00 00 + market 0 + code）+ 可变头部
    /// varint + 195×3 数据 varint，数据块顶满响应末尾。
    #[test]
    fn parse_new_protocol_sz_000001() {
        let hex = "c300000000303030303031320f921213111245af9cbe0dd212bea973a801f933844e859b3dba8e3600b5ec08410090129a6b42018128901d43028b559a308c0fa2126c95d6034241a9d7020066a1e101415690b7010166a1d401415397b1010048ab6d41508ecc0141518c8a01015189a70101478285010041be5d0044a7700001bb7d004087320041be3a414785734149bc6b0245b85c0141b22e4141be360042a032434fb8ea0100459e4f43df01a098064272afd5020049b83e415a81b3010053b38301006a96b5024150968101015bb9dc01414dbd6441508b74014e9f6a4154899501025aa1f30101488a6d4146b7510044843b0145b34e014492424144833e4449b95c024c8a7b41478048415182a8010049895b0147a14a0148a86c414691500148bd634142931a0043b72a0148ad74014693694141801a00419e0e0144aa570042842043468a5a00429d1a0144bb34004dbdbd010042ac1c0041bc0e4142891c014c949d014142931d004386274254b3f3010044a02a0045aa3e0043a91e0148bf644246bd4300438325004d868801014bbe840100439c230042b9110145963d0042af194143992c01489f750041a414414187120143ac2d4244af2f0141961141469b470047964f4144a52f0144b82b4142a61b0049b46b0047ba4e0142a7160045a9440043b0234142bf1301429a150044ab2c01439d2c00428f234141870d004297230143be2b4244bc350043942a0141911000428f1f414190100242ab1f4243bd2742518dd201014695470142a7160042921500439623004ba096010145974a004398330144ad4600429d2542438a320042a5240042bc190047b964014385310041bb0c0042ac1f0141900d00438c44004395400046b37241418e120141841742418d17004182100045b44b4141b30e0042b02800429d1c0141981741449f3b01438a304141910f0046a36301418d160043903d014397304144a54e0042ab2b0041870c00418212414394380044ad3e004290280041b71600408608014485510041bb170041940d0041b3170141840d4140bb090041b2160143bc3c00418f1300419c0f00439a5501409d094140b7080141a80f0041a4130041b52300418e0e4141981300419a1f01438c4c00419e1a4141ad170244bc714242ae3701428f3741408c0a0142a22641439047004192270140b90c0041be1d014193244141a62a0140a004";
        let data = parse_minute_time_response(&hex_to_bytes(hex), "000001");
        assert_eq!(data.len(), 195, "must decode all 195 points");
        let prices: Vec<f64> = data.iter().map(|d| d.price).collect();
        let max = prices.iter().cloned().fold(0.0, f64::max);
        let min = prices.iter().cloned().fold(f64::INFINITY, f64::min);
        assert!(
            (9.0..=15.0).contains(&prices[0])
                && (9.0..=15.0).contains(&max)
                && (9.0..=15.0).contains(&min),
            "prices inside 平安银行 daily range: first={:.2} high={:.2} low={:.2}",
            prices[0],
            max,
            min
        );
        assert!(prices.iter().all(|p| *p > 0.0));
        // 样本时刻最新价 11.68 附近（rustdx 原断言）。
        assert!((prices[prices.len() - 1] - 11.68).abs() < 0.10);
        // vol 字段同步解出且非全零。
        assert!(data.iter().any(|d| d.vol != 0));
    }

    /// 沪市 600000 浦发银行，195 点新协议响应 — code 锚点同样成立。
    #[test]
    fn parse_new_protocol_sh_600000() {
        let hex = "c3000000013630303030308c0e9c0e13131645a5a0be0ddc0e92ef5d09dfa12a4e93ff2fbfef2d00918e0300018d03bf114102b81882234203a444be080d08ae0e58b1e30142a601a0d802027083a301435bb37a02629c7043e00190c2030255ab94010142b7514247966603028345010aa55001088630430dbd8b010303ab27000bb8554106b13f0002831a0002a11c010489300106bf34430bbf784243b2574149b98f014148bd544258b7ad014150a85e41529e6c004da946004ea34e006786c6014259b18a0100479b230063acb8010049ae2d004a9437425794760258a18101004aa3460047b131004d9b550045ac224143a217004eb85e44c1018ef302014fbd4f0048ad2a0048852c41738e9f02014d8852014bb454004fa7750149814c4145b629004baf6a03478a500347bd8a014142a33c0043bf4b4141931e4141b51a4143b2300141880e4142a3200142b71d0043ad2f41419a140042a01e004288160041920d424ab76e0149ad6100459a3e0141a5090043bc2f4141b70d4143a32501408f0400409c050043922a41519bb80101428f1701448c334141af0e0143ae3141428b2401409e064142971c0041a9114143a7234141810d0142b81b41429d190043851c0041ac054144af29004184090142b2130041900e0045bd350043a6240143a421004289140041a40b0041a2074142a11e0141800a0041900b0042a7154144903100429d1800408a050041af070042b1190040a70300428d15424bb27600418c0e01439c240041801000439d2144718ef703024e837b0046be3b004a916b00439b20424682370143981d0043aa1841498c5401459f3500419d090144b9300044972f0143ac1e4145983c0042a01c426087cc0201458a364149aa5b4141bd0b41638ccf020048904b0044a625005898d7010041af0d0044a92a0143ac204145ab3001418d0c0041a20a0042871c0146a44441458e39004a816b4141910c00439c1f4142ab140143a02301418d084143a4250141b8090042aa120043bb2901418d120043af270041aa0a0041a20800408205004680500142ba1d4141820d0141880e4142ac1a0141a2080141b51741418b0e0141b0090041b80d0040ae0700418f184142b7210140b1064142a4220041951500418b19004181164140b00301408d074141a0160141b3110040a40400419b1a0041bd100140b0054140ae01";
        let data = parse_minute_time_response(&hex_to_bytes(hex), "600000");
        assert_eq!(data.len(), 195, "must decode all 195 points");
        let prices: Vec<f64> = data.iter().map(|d| d.price).collect();
        assert!(prices.iter().all(|p| (8.0..=11.0).contains(p)));
    }

    /// 新格式重度截断：num 声明 2 但头部之后 varint 总数 < 2×3 → 定位失败
    /// → 空。注意任意"尾部少 N 字节"的轻度截断不保证空——正向穷举可能
    /// 找到另一个恰好耗尽的边界（该性质 rustdx 也未承诺），故截断用例
    /// 取 varint 总量不足这一保证成立的形态。
    #[test]
    fn parse_new_protocol_heavily_truncated_returns_empty() {
        // 合成新格式壳：num=2 + 00 00 + market 0 + code "000001" + 仅 2 个 varint。
        let mut v = vec![0x02, 0x00, 0x00, 0x00, 0x00];
        v.extend_from_slice(b"000001");
        v.extend_from_slice(&[0xa4, 0x01]);
        assert!(
            parse_minute_time_response(&v, "000001").is_empty(),
            "fewer varints than num×3 must be defensive-empty"
        );
    }
}
