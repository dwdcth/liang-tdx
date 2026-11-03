//! Regression fixtures captured from LIVE 2026-gen TDX servers on
//! 2026-11-03 (host 101.33.225.16, after the 2-packet handshake; captured
//! with `cargo run --example fixture_dump`). These are the first line of
//! defense against future server-side encoding changes — the 2026-09-10
//! f32 volume/amount switch would have been caught here had these existed.
//!
//! Each fixture is the DECOMPRESSED response body, hex-encoded. Assertions
//! pin shape (counts) AND economically-sane values (price magnitudes for
//! 600519 贵州茅台, IPO year, event categories) so an encoding change that
//! still "parses" but decodes garbage fails loudly.

use liang_tdx::protocol;

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex fixture"))
        .collect()
}

/// 600519 SH daily bars ×6 (tail of the most recent session at capture
/// time). Exercises the f32 volume/amount decoding + the date-u16 wire
/// format for daily category.
#[test]
fn fixture_kline_daily_600519() {
    let hex = "0600a32835018886a401b4bb0180cd01ee5b88046c4a4fc59b4fa4283501d80ee6fa0200fcf903b4d86c4a25989a4fa5283501a8ac02aa3eba5dccb802be33834a14cbac4fa6283501a88c01bac503a2da03e49c0132e2b64ad316f64fee2835019e9802acc60388c204c4ea01845afc4a55913050ef28350194aa01b0d403b0d403f4e801b032e24a13512150";
    let bars = protocol::parse_kline_response(&unhex(hex), 4, false).expect("parse kline");
    assert_eq!(bars.len(), 6, "6 daily bars requested");
    // Dates strictly ascending, daily format YYYY-MM-DD.
    let mut prev = String::new();
    for b in &bars {
        assert_eq!(b.datetime.len(), 10, "daily datetime: {}", b.datetime);
        assert!(
            b.datetime > prev,
            "ascending dates: {} > {}",
            b.datetime,
            prev
        );
        prev = b.datetime.clone();
        // 茅台 traded in the ~1400-1600 元 band across 2026; a decode
        // regression lands far outside this.
        assert!(b.close > 1000.0 && b.close < 2000.0, "close {}", b.close);
        assert!(b.high >= b.low && b.high >= b.open && b.high >= b.close);
        assert!(b.volume > 0.0 && b.amount > 0.0);
    }
}

/// Batch level-1 quotes: 600519 (SH) + 000001 (SZ). Exercises the
/// security-type price coefficient table and the 5-level book decode.
#[test]
fn fixture_quotes_600519_000001() {
    let hex = "010b0200013630303531391412a08812fa3ff82e00ca4689d1b90ee088128886099430135121508eb403bbd10500b486a4024100098e064e010101510302b3025404030168050232160e0000000007001412003030303030317b12991257550163a8abcf0ed9129a98850280a3029356144f86bf7794d98d010096a40c4100a404bd1a42019f17ad9a014302841699880244038b0989930345048c0c8c4696050000000009007b12";
    let quotes = protocol::parse_quotes_response(&unhex(hex)).expect("parse quotes");
    assert_eq!(quotes.len(), 2);
    assert_eq!(quotes[0].code, "600519");
    assert_eq!(quotes[0].market, 1, "SH");
    assert!(
        quotes[0].price > 1000.0 && quotes[0].price < 2000.0,
        "茅台 price"
    );
    assert_eq!(quotes[1].code, "000001");
    assert_eq!(quotes[1].market, 0, "SZ");
    assert!(
        quotes[1].price > 5.0 && quotes[1].price < 30.0,
        "平安银行 price"
    );
    for q in &quotes {
        assert!(q.bid1 > 0.0 && q.ask1 > 0.0);
        assert!(q.bid1 <= q.price + 1e-9 || q.price <= q.ask1 + 1e-9);
        assert!(q.volume > 0 && q.amount > 0.0);
    }
}

/// 600519 XDXR events (full history — 茅台 has paid a dividend most years).
/// Exercises category-1 event decode with f32 option fields.
#[test]
fn fixture_xdxr_600519() {
    let hex = "0100013630303531392d000136303035313900f57d3101010000c040000000000000803f000000000136303035313900f67d3101020070df450050c34600c8f54500d8d6460136303035313900faa431010100000040000000000000803f000000000136303035313900fba431010200c8f54500d8d646002e07460054ec460136303035313900fdcb310101000040400000000000004040000000000136303035313900fecb310102002e07460054ec46cdbb2f46009d1947013630303531390075f33101010000a040000000000000004000000000013630303531390078f3310102cdbb2f46009d19475ce15246005638470136303035313900671932010100004040000000000000204100000000013630303531390067193201095ce15246005638475ce1d2460056b84701363030353139006c19320101b81ebd40000000009a99993f0000000001363030353139006d193201055ce1d2460056b8479a2fec460056b84701363030353139006d1932010e6666f24100000000000080410000000001363030353139007d403201059a2fec460056b84719591f470056b847013630303531390039413201010000e04000000000000000000000000001363030353139008e6732010519591f470056b84719c831470056b8470136303035313900e8673201018fc2054100000000000000000000000001363030353139009d8e32010319c831470056b8470056b8470056b84701363030353139004d8f320101c3f53841000000000000000000000000013630303531390061b63201019a993d4100000000000000000000000001363030353139006ddd3201010000b841000000000000803f00000000013630303531390070dd3201020056b8470056b84700c5ca4700c5ca470136303035313900810433010148e11f4200000000000000000000000001363030353139002f2b3301014861804200000000000000000000000001363030353139005152330101c3f52e42000000000000803f000000000136303035313900525233010200c5ca4700c5ca47e60bdf47e60bdf470136303035313900bd79330101c3f52e42000000000000803f000000000136303035313900c079330102e60bdf47e60bdf47e459f547e459f5470136303035313900bda03301010ad776420000000000000000000000000136303035313900d3c733010171bd8742000000000000000000000000013630303531390087ee330101e1fadb420000000000000000000000000136303035313900a415340101d76311430000000000000000000000000136303035313900b03c34010100402a430000000000000000000000000136303035313900c16334010114ee40430000000000000000000000000136303035313900d68a34010100c0584300000000000000000000000001363030353139002b8d3401019a195b430000000000000000000000000136303035313900e6b1340101148e8143000000000000000000000000013630303531390034b43401015c0f3f430000000000000000000000000136303035313900ebd834010148619a43000000000000000000000000013630303531390044db340101ecd16e4300000000000000000000000001363030353139000200350101715d8a4300000000000000000000000001363030353139001501350105e459f547e459f5478395f4478395f44701363030353139005302350101ec916f430000000000000000000000000136303035313900b0263501058395f4478395f4471428f4471428f44701363030353139001227350101041f8c43000000000000000000000000";
    let events = protocol::parse_xdxr_response(&unhex(hex)).expect("parse xdxr");
    assert!(
        events.len() >= 30,
        "茅台 full XDXR history, got {}",
        events.len()
    );
    // IPO was 2001-08-27; the FIRST recorded XDXR event is the 2002-06
    // dividend pair (category 1 + its category-2 share-listing companion).
    assert_eq!(events[0].year, 2002, "first event year");
    // Most events are category 1 (除权除息) — the qfq pipeline's key.
    let cat1 = events.iter().filter(|e| e.category == 1).count();
    assert!(cat1 >= 20, "expected many dividend events, got {cat1}");
    // Sanity: a recent category-1 event carries a positive cash dividend.
    let with_fh = events
        .iter()
        .filter(|e| e.category == 1 && e.fenhong.unwrap_or(0.0) > 0.0)
        .count();
    assert!(with_fh >= 10, "events with positive fenhong: {with_fh}");
}

/// 600519 finance snapshot (30-field). Exercises the fixed-layout f32 table
/// and the header fields (code echo, IPO date).
#[test]
fn fixture_finance_600519() {
    let hex = "0100013630303531391428f4471d002500a72835014b5731011428f44700e097440e88764c8a01f54c0000000000000000b81e4e4294c7974de093804df077a64bb309024b80eb87481f210f4c6ca30c4b0020c5440c52814d8ecef94c9737504b49ffb14831b7a94c66e666436c54a04cbdb0844cf92f6a4ca8c9a94c76817e4c78ec754c8675514d33f3584300001041";
    let f = protocol::parse_finance_response(&unhex(hex)).expect("parse finance");
    assert_eq!(f.code, "600519");
    assert_eq!(f.ipo_date, 20010827, "茅台 IPO 2001-08-27");
    // 总股本 12.56 亿股 (f32 of ~1.256e9 lands here within rounding).
    assert!(
        f.zongguben > 1.0e9 && f.zongguben < 1.5e9,
        "total shares {}",
        f.zongguben
    );
    assert!(f.jinglirun != 0.0, "net profit nonzero");
    assert!(f.meigujingzichan > 100.0, "BPS > 100 元 for 茅台");
}

/// Report-file first chunk (zhb.zip @offset 0): u32 chunk length followed
/// by the ZIP payload. Locks the 0x06B9 chunk framing + the 100-byte
/// filename slot fix (a desync here returns garbage/short reads).
#[test]
fn fixture_report_chunk_zhb_zip() {
    let hex = "30750000504b0304140000000800d88a625d06bb428905450000731c01000b000000686b626c6f636b2e646174ac9c4daf6dc75186e748e75778c8a43f5657570f11131830e2172678100111ca87635f27268a13195f4b96af83a9b11210030f60800492";
    let chunk = protocol::parse_block_info_response(&unhex(hex)).expect("parse chunk");
    // Declared chunk length 0x7530 = 30000; this captured body was trimmed
    // to the first 64 bytes by the dump tool — assert the prefix shape only.
    assert!(
        chunk.starts_with(b"PK\x03\x04"),
        "ZIP magic: {:?}",
        &chunk[..4]
    );
    // "hkblock.dat" appears in the ZIP central-directory name table.
    let name_at = chunk
        .windows(11)
        .position(|w| w == b"hkblock.dat")
        .expect("zhb.zip contains hkblock.dat entry");
    assert!(name_at > 0);
}

/// Report-file first chunk (tdxhy.cfg @offset 0): the industry-mapping
/// table starts with the 平安银行 row.
#[test]
fn fixture_report_chunk_tdxhy_cfg() {
    let hex = "30750000307c3030303030317c54313030317c7c7c583530303130320d0a307c3030303030327c543131303230317c7c7c583533303130310d0a307c3030303030367c543131303230327c7c7c583533303130310d0a307c3030303030377c5430353031";
    let chunk = protocol::parse_block_info_response(&unhex(hex)).expect("parse chunk");
    let text = String::from_utf8_lossy(&chunk);
    assert!(
        text.starts_with("0|000001|T1001|||X500102"),
        "first tdxhy row: {text}"
    );
    let rows = liang_tdx::report_file::parse_tdxhy_cfg(chunk.as_slice());
    assert_eq!(rows.len(), 4, "4 complete rows in the trimmed capture");
    assert_eq!(rows[0].code, "000001");
    assert_eq!(rows[0].tdx_hy, "T1001");
}
