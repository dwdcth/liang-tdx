//! Integration tests for the new TDX block / company-info parsers.
//!
//! These exercise the protocol layer (`build_*` + `parse_*`) and the `.dat`
//! binary parser (`block_file::parse_block_dat`). They do NOT hit the network.

use liang_tdx::protocol::{
    BLOCK_DATA_CHUNK_SIZE, build_block_info_request, build_block_meta_request,
    build_company_info_category_request, build_company_info_content_request,
    parse_block_info_response, parse_block_meta_response, parse_company_info_category_response,
    parse_company_info_content_response,
};
use liang_tdx::{SectorEntry, SectorKind};

// ---------- builders ----------

#[test]
fn build_block_meta_request_packs_filename_in_40_byte_slot() {
    // Filename "block_gn.dat" must occupy a 40-byte slot right after the
    // 12-byte prefix. No category byte — the old "category 4" interpretation
    // was a misread of the wire format (verified against tdxrs
    // `direct_client.rs:442` `get_block_info_meta`). Total packet = 52 bytes.
    let pkg = build_block_meta_request("block_gn.dat");
    // Prefix bytes (matches tdxrs GetBlockInfoMeta wire bytes).
    assert_eq!(
        &pkg[..12],
        &[
            0x0C, 0x39, 0x18, 0x69, 0x00, 0x01, 0x2A, 0x00, 0x2A, 0x00, 0xC5, 0x02
        ]
    );
    // Filename follows immediately at offset 12, null-padded to 40 bytes.
    assert_eq!(&pkg[12..24], b"block_gn.dat");
    assert!(pkg[24..52].iter().all(|&b| b == 0));
    // Total packet size = 12 prefix + 40 filename slot = 52 bytes.
    assert_eq!(pkg.len(), 52);
}

#[test]
fn build_block_meta_request_truncates_overlong_filename() {
    // A 50-character filename must be truncated to fit the 40-byte slot
    // without panicking (matches tdxrs `name_buf[..len].copy_from_slice`).
    let long = "a".repeat(50);
    let pkg = build_block_meta_request(&long);
    assert_eq!(pkg.len(), 52);
    assert!(pkg[12..52].iter().all(|&b| b == b'a'));
}

#[test]
fn build_block_info_request_packs_offset_and_filename() {
    let pkg = build_block_info_request("block_gn.dat", 12_345);
    assert_eq!(
        &pkg[..12],
        &[
            0x0C, 0x37, 0x18, 0x6A, 0x00, 0x01, 0x6E, 0x00, 0x6E, 0x00, 0xB9, 0x06
        ]
    );
    let offset = u32::from_le_bytes([pkg[12], pkg[13], pkg[14], pkg[15]]);
    assert_eq!(offset, 12_345);
    let size = u32::from_le_bytes([pkg[16], pkg[17], pkg[18], pkg[19]]);
    assert_eq!(size, BLOCK_DATA_CHUNK_SIZE);
    let name = std::str::from_utf8(&pkg[20..20 + 12]).unwrap();
    assert_eq!(name.trim_end_matches('\0'), "block_gn.dat");
    // 12B prefix + offset(4) + size(4) + filename slot(100) = 120B total.
    // The 0x6E length fields mean a 108-byte body — the 100-byte name slot
    // is load-bearing: 104 bytes desyncs the server after every first
    // chunk (fixed 2026-11-03, see protocol::build_block_info_request).
    assert_eq!(pkg.len(), 12 + 4 + 4 + 100);
    // Canary: the declared frame length (prefix bytes 6..8) must equal
    // body_len + 2 — i.e. exactly 0x6E for this layout.
    let declared = u16::from_le_bytes([pkg[6], pkg[7]]) as usize;
    assert_eq!(declared, pkg.len() - 12 + 2);
}

#[test]
fn build_company_info_category_request_layout() {
    // pytdx wire layout (get_company_info_category.py): `<H6sI` after the
    // 12-byte prefix — market u16, code 6B, zero u32. The old liang-tdx
    // builder sent `market u8 + code + category u8`; fixed 2026-11-03
    // against pytdx + injoyai/tdx (neither sends a category selector).
    let pkg = build_company_info_category_request(1, "600000");
    assert_eq!(
        &pkg[..12],
        &[
            0x0C, 0x0F, 0x10, 0x9B, 0x00, 0x01, 0x0E, 0x00, 0x0E, 0x00, 0xCF, 0x02
        ]
    );
    assert_eq!(&pkg[12..14], &[0x01, 0x00]); // market u16 LE
    let code = std::str::from_utf8(&pkg[14..20]).unwrap();
    assert_eq!(code, "600000");
    assert_eq!(&pkg[20..24], &[0, 0, 0, 0]); // trailing u32 zero
}

#[test]
fn build_company_info_content_request_layout() {
    // pytdx wire layout (get_company_info_content.py): `<H6sH80sIII` —
    // market u16, code 6B, zero u16, filename 80B, start u32, length u32,
    // zero u32. The old builder omitted market/code and used u16 offsets;
    // fixed 2026-11-03.
    let pkg = build_company_info_content_request(1, "600000", "zjbh.txt", 1024, 4096);
    assert_eq!(
        &pkg[..12],
        &[
            0x0C, 0x07, 0x10, 0x9C, 0x00, 0x01, 0x68, 0x00, 0x68, 0x00, 0xD0, 0x02
        ]
    );
    assert_eq!(&pkg[12..14], &[0x01, 0x00]);
    assert_eq!(&pkg[14..20], b"600000");
    assert_eq!(&pkg[20..22], &[0, 0]);
    let name = std::str::from_utf8(&pkg[22..30]).unwrap();
    assert_eq!(name, "zjbh.txt");
    assert_eq!(&pkg[102..106], &1024u32.to_le_bytes());
    assert_eq!(&pkg[106..110], &4096u32.to_le_bytes());
    assert_eq!(pkg.len(), 114);
}

// ---------- parsers ----------

fn gbk_bytes(text: &str) -> Vec<u8> {
    let (cow, _, _) = encoding_rs::GBK.encode(text);
    cow.into_owned()
}

#[test]
fn parse_block_meta_response_single_row() {
    // tdxrs wire layout (parsers.rs:943 `parse_block_info_meta`):
    //   u32 size + 1B separator + 32B hash + 1B pad = 38 bytes total.
    // The server returns ONE meta row for the requested file (not a list);
    // the filename is NOT echoed and must be stamped by the caller.
    let mut body = Vec::new();
    body.extend_from_slice(&1024u32.to_le_bytes()); // size
    body.push(0x00); // 1B separator
    let hash_bytes: [u8; 32] = {
        let mut h = [0u8; 32];
        // deadbeef repeated, just for the test
        for (i, b) in [0xde, 0xad, 0xbe, 0xef].iter().cycle().take(32).enumerate() {
            h[i] = *b;
        }
        h
    };
    body.extend_from_slice(&hash_bytes);
    body.push(0x00); // 1B pad

    let meta = parse_block_meta_response(&body).unwrap();
    assert_eq!(meta.size, 1024);
    assert_eq!(
        meta.hash,
        "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
    );
    // Filename is empty from the parser — caller stamps it.
    assert_eq!(meta.filename, "");
}

#[test]
fn parse_block_meta_response_rejects_short_body() {
    // 37 bytes — one short of the required 38.
    let body = vec![0u8; 37];
    let err = parse_block_meta_response(&body).unwrap_err();
    assert!(err.to_string().contains("too short"));
}

#[test]
fn parse_block_info_response_strips_4_byte_header() {
    let mut body = Vec::new();
    body.extend_from_slice(&100u32.to_le_bytes()); // declared len
    body.extend_from_slice(b"hello-block-data");
    let out = parse_block_info_response(&body).unwrap();
    assert_eq!(out, b"hello-block-data");
}

#[test]
fn parse_block_info_response_empty_body() {
    let out = parse_block_info_response(&[]).unwrap();
    assert!(out.is_empty());
}

#[test]
fn parse_company_info_category_response_decodes_gbk() {
    // One row: name = "最新提示", filename = "zjbh.txt", start=0, length=1024
    let mut body = Vec::new();
    body.extend_from_slice(&1u16.to_le_bytes());
    let mut row = vec![0u8; 152];
    let name = gbk_bytes("最新提示");
    row[..name.len()].copy_from_slice(&name);
    let fname = b"zjbh.txt";
    row[64..64 + fname.len()].copy_from_slice(fname);
    row[144..148].copy_from_slice(&0u32.to_le_bytes());
    row[148..152].copy_from_slice(&1024u32.to_le_bytes());
    body.extend_from_slice(&row);

    let entries = parse_company_info_category_response(&body).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "最新提示");
    assert_eq!(entries[0].filename, "zjbh.txt");
    assert_eq!(entries[0].start, 0);
    assert_eq!(entries[0].length, 1024);
}

#[test]
fn parse_company_info_content_response_returns_decoded_text() {
    // pytdx layout: 12-byte header, u16 content length at [10..12], GBK
    // content from byte 12. (The old test fed a bare GBK body — the parser
    // was fixed 2026-11-03 to slice the header like pytdx/injoyai do.)
    let gbk_text = gbk_bytes("行业: 银行\n地域: 深圳");
    let mut body = vec![0u8; 12];
    body[10..12].copy_from_slice(&(gbk_text.len() as u16).to_le_bytes());
    body.extend_from_slice(&gbk_text);
    let out = parse_company_info_content_response(&body).unwrap();
    assert!(out.contains("银行"));
    assert!(out.contains("深圳"));
}

#[test]
fn parse_company_info_content_response_empty_is_ok() {
    let out = parse_company_info_content_response(&[]).unwrap();
    assert!(out.is_empty());
}

// ---------- block_file parser end-to-end ----------

fn build_record(name: &str, stock_count: u16, block_type: u16, codes: &[&str]) -> Vec<u8> {
    // Wave 8 P4：真实固定步长 2813 = 13B 记录头（name/count/type）+
    // 400 × 7B 代码槽（2800）。旧 2800 漏加记录头导致连续记录错位。
    let mut rec = vec![0u8; 2813];
    let (gbk, _, _) = encoding_rs::GBK.encode(name);
    let n = gbk.len().min(9);
    rec[..n].copy_from_slice(&gbk[..n]);
    rec[9..11].copy_from_slice(&stock_count.to_le_bytes());
    rec[11..13].copy_from_slice(&block_type.to_le_bytes());
    for (i, code) in codes.iter().enumerate() {
        let start = 13 + i * 7;
        let bytes = code.as_bytes();
        let m = bytes.len().min(6);
        rec[start..start + m].copy_from_slice(&bytes[..m]);
    }
    rec
}

fn build_dat(records: &[Vec<u8>]) -> Vec<u8> {
    let mut buf = vec![0u8; 384];
    buf.extend_from_slice(&(records.len() as u16).to_le_bytes());
    for rec in records {
        buf.extend_from_slice(rec);
    }
    buf
}

#[test]
fn parse_block_dat_concept_file() {
    let r1 = build_record("AI芯片", 3, 1, &["000001", "000002", "600519"]);
    let r2 = build_record("新能源", 2, 1, &["300750", "002594"]);
    let dat = build_dat(&[r1, r2]);

    let entries = parse_block_dat_helper(&dat, SectorKind::Concept);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].kind, SectorKind::Concept);
    assert_eq!(entries[0].name, "AI芯片");
    assert_eq!(entries[0].members.len(), 3);
    assert_eq!(
        entries[1].members,
        vec!["300750".to_string(), "002594".to_string()]
    );
}

#[test]
fn parse_block_dat_industry_with_region_rows() {
    let r1 = build_record("深圳股", 1, 2, &["000001"]);
    let r2 = build_record("银行", 1, 0, &["600036"]);
    let dat = build_dat(&[r1, r2]);

    let entries = parse_block_dat_helper(&dat, SectorKind::Industry);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].kind, SectorKind::Region);
    assert_eq!(entries[1].kind, SectorKind::Industry);
}

#[test]
fn parse_block_dat_rejects_short_header() {
    let short = vec![0u8; 10];
    let err = parse_block_dat_helper_err(&short, SectorKind::Concept);
    assert!(err.contains("too short"));
}

fn parse_block_dat_helper(dat: &[u8], kind: SectorKind) -> Vec<SectorEntry> {
    liang_tdx::block_file::parse_block_dat(dat, kind).expect("parse should succeed")
}

fn parse_block_dat_helper_err(dat: &[u8], kind: SectorKind) -> String {
    liang_tdx::block_file::parse_block_dat(dat, kind)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default()
}
