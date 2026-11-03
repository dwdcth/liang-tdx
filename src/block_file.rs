//! `.dat` block-file parser (TDX HQ format).
//!
//! Binary layout (matches pytdx `reader/block_reader.py:17-72`):
//!
//! ```text
//! offset 0    : 384-byte header (reserved)
//! offset 384  : u16 num_blocks
//! loop num_blocks times:
//!     +0   : [u8; 9]  block_name  (GBK, nul-terminated within 9 bytes)
//!     +9   : u16 stock_count
//!     +11  : u16 block_type    (0 = system / industry / region, 1 = concept)
//!     +13  : [u8; 7] × stock_count   (6-digit ASCII codes + trailing NUL)
//!     padding to 2800 bytes per block record
//! ```
//!
//! See `research/tdx-sector-capability.md` §4 for the field-by-field spec.

use anyhow::{Result, anyhow};

use crate::types::{SectorEntry, SectorKind};

/// Reserved header length (offset of `num_blocks` field).
const HEADER_LEN: usize = 384;
/// Fixed per-block record length.
const BLOCK_RECORD_LEN: usize = 2800;
/// Fixed length of the stock-code slot (6 ASCII digits + trailing NUL).
const STOCK_CODE_LEN: usize = 7;

/// Parse a `block_gn.dat` / `block.dat` / `block_fg.dat` payload.
///
/// `kind` is supplied by the caller based on which file is being parsed
/// (see [`crate::block_file::SectorKind`] mapping at the top of the module):
/// - `block_gn.dat` → [`SectorKind::Concept`]
/// - `block.dat`    → [`SectorKind::Industry`] (with interleaved region rows)
/// - `block_fg.dat` → [`SectorKind::Style`]
///
/// Returns one [`SectorEntry`] per block record. Region rows detected inside
/// `block.dat` (where `name` matches a known region keyword) are tagged as
/// [`SectorKind::Region`] instead of `Industry`.
pub fn parse_block_dat(data: &[u8], kind: SectorKind) -> Result<Vec<SectorEntry>> {
    if data.len() < HEADER_LEN + 2 {
        return Err(anyhow!(
            "Block file too short: {} bytes (need >= {})",
            data.len(),
            HEADER_LEN + 2
        ));
    }

    let num_blocks = u16::from_le_bytes([data[HEADER_LEN], data[HEADER_LEN + 1]]) as usize;
    let mut pos = HEADER_LEN + 2;
    let mut entries = Vec::with_capacity(num_blocks);

    for _ in 0..num_blocks {
        if pos + BLOCK_RECORD_LEN > data.len() {
            break;
        }

        let record = &data[pos..pos + BLOCK_RECORD_LEN];
        let entry = parse_record(record, kind)?;
        // Bug fix (2026-08-10): drop phantom / padding records. The TDX
        // `num_blocks` header occasionally overcounts the real records
        // (or the file is padded with zero bytes), causing the parser to
        // emit entries whose `name` + `code` are both empty. These would
        // flow downstream as e.g. `InSector { Concept, "" }` universal
        // wildcards. Skip them at the source.
        if entry.name.trim().is_empty() && entry.code.trim().is_empty() {
            pos += BLOCK_RECORD_LEN;
            continue;
        }
        entries.push(entry);
        pos += BLOCK_RECORD_LEN;
    }

    Ok(entries)
}

fn parse_record(record: &[u8], default_kind: SectorKind) -> Result<SectorEntry> {
    // name: 9 bytes GBK
    let (name_cow, _, _) = encoding_rs::GBK.decode(&record[..9]);
    let name = name_cow.trim_end_matches('\0').trim().to_string();

    let stock_count = u16::from_le_bytes([record[9], record[10]]) as usize;
    let block_type = u16::from_le_bytes([record[11], record[12]]);

    // code field is not present in the .dat record for older block files;
    // pytdx uses the block_name as the logical code. We mirror that.
    let code = name.clone();

    let mut members = Vec::with_capacity(stock_count);
    let code_area_start = 13;
    for i in 0..stock_count {
        let slot_start = code_area_start + i * STOCK_CODE_LEN;
        if slot_start + STOCK_CODE_LEN > record.len() {
            break;
        }
        let slot = &record[slot_start..slot_start + STOCK_CODE_LEN];
        // 6 ASCII digits, strip trailing NUL.
        let raw = std::str::from_utf8(&slot[..6]).unwrap_or("");
        let trimmed = raw.trim_end_matches('\0').trim();
        if !trimmed.is_empty() {
            members.push(trimmed.to_string());
        }
    }

    // Resolve the final kind: caller-provided default, refined per-block.
    let kind = refine_kind(default_kind, block_type, &name);

    Ok(SectorEntry {
        kind,
        code,
        name,
        members,
    })
}

/// Refine the [`SectorKind`] for a single record.
///
/// The TDX `block_type` field is not authoritative (different builds use it
/// inconsistently, see `research/tdx-sector-capability.md` Caveats). We treat
/// `block_type == 1` as a hint toward [`SectorKind::Concept`] when the caller
/// has not already committed to a more specific kind, and rely on the file
/// context (passed as `default_kind`) for the rest.
fn refine_kind(default_kind: SectorKind, block_type: u16, name: &str) -> SectorKind {
    // In `block.dat` the region rows are typically tagged block_type == 2 or 3.
    if matches!(default_kind, SectorKind::Industry) && (block_type == 2 || block_type == 3) {
        return SectorKind::Region;
    }

    // Inside block.dat, common region keywords also appear with block_type == 0.
    if matches!(default_kind, SectorKind::Industry) && is_region_name(name) {
        return SectorKind::Region;
    }

    // In block_gn.dat the tag is reliably 1 for concept rows.
    if matches!(default_kind, SectorKind::Concept) && block_type == 0 {
        // Some .dat builds put system-level concepts here; keep Concept tag.
        return SectorKind::Concept;
    }

    default_kind
}

fn is_region_name(name: &str) -> bool {
    // Heuristic: TDX region blocks are like "深圳股" / "上海股" / "广东板块".
    name.ends_with('股') || name.ends_with("板块") || name.ends_with("地区")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_record(name: &str, stock_count: u16, block_type: u16, codes: &[&str]) -> Vec<u8> {
        let mut rec = vec![0u8; BLOCK_RECORD_LEN];
        // name (9 bytes, GBK)
        let (gbk, _, _) = encoding_rs::GBK.encode(name);
        let nb = gbk.len().min(9);
        rec[..nb].copy_from_slice(&gbk[..nb]);
        // stock_count
        rec[9..11].copy_from_slice(&stock_count.to_le_bytes());
        // block_type
        rec[11..13].copy_from_slice(&block_type.to_le_bytes());
        // codes
        for (i, code) in codes.iter().enumerate() {
            let start = 13 + i * STOCK_CODE_LEN;
            let bytes = code.as_bytes();
            let n = bytes.len().min(6);
            rec[start..start + n].copy_from_slice(&bytes[..n]);
        }
        rec
    }

    fn build_dat(records: &[Vec<u8>]) -> Vec<u8> {
        let mut buf = vec![0u8; HEADER_LEN];
        buf.extend_from_slice(&(records.len() as u16).to_le_bytes());
        for rec in records {
            buf.extend_from_slice(rec);
        }
        buf
    }

    #[test]
    fn parses_one_concept_block() {
        let r1 = build_record("AI芯片", 2, 1, &["000001", "600519"]);
        let dat = build_dat(&[r1]);
        let entries = parse_block_dat(&dat, SectorKind::Concept).unwrap();
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.kind, SectorKind::Concept);
        assert_eq!(e.name, "AI芯片");
        assert_eq!(e.members, vec!["000001".to_string(), "600519".to_string()]);
    }

    #[test]
    fn handles_region_in_block_dat() {
        let r1 = build_record("深圳股", 1, 2, &["000001"]);
        let r2 = build_record("银行", 1, 0, &["600036"]);
        let dat = build_dat(&[r1, r2]);
        let entries = parse_block_dat(&dat, SectorKind::Industry).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].kind, SectorKind::Region);
        assert_eq!(entries[1].kind, SectorKind::Industry);
    }

    #[test]
    fn rejects_truncated_header() {
        let short = vec![0u8; 10];
        let err = parse_block_dat(&short, SectorKind::Concept).unwrap_err();
        assert!(err.to_string().contains("too short"));
    }

    #[test]
    fn empty_member_list_is_skipped_cleanly() {
        let r1 = build_record("空", 0, 1, &[]);
        let dat = build_dat(&[r1]);
        let entries = parse_block_dat(&dat, SectorKind::Concept).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].members.is_empty());
    }

    /// Regression test (2026-08-10): when the TDX `num_blocks` header
    /// overcounts the real records (or the file is padded with zero bytes),
    /// the parser must drop the phantom entries whose name + code are both
    /// empty. Otherwise they leak downstream as universal wildcards
    /// (e.g. `InSector { Concept, "" }`).
    #[test]
    fn phantom_empty_records_are_dropped() {
        let r1 = build_record("猪肉", 2, 1, &["000001", "600000"]);
        let r2 = build_record("光模块", 1, 1, &["002281"]);
        let r3 = build_record("银行", 1, 0, &["600036"]);
        // 3 real records + 5 all-zero padding records. The padding records
        // are full BLOCK_RECORD_LEN wide but contain only NUL bytes, which
        // decode to empty `name` + empty `code` + 0 stock_count.
        let mut padding_records: Vec<Vec<u8>> = Vec::new();
        for _ in 0..5 {
            padding_records.push(vec![0u8; BLOCK_RECORD_LEN]);
        }
        let mut all_records = vec![r1, r2, r3];
        all_records.extend(padding_records);
        let dat = build_dat(&all_records);
        let entries = parse_block_dat(&dat, SectorKind::Concept).unwrap();
        // Only the 3 real records should come back — phantom entries dropped.
        assert_eq!(entries.len(), 3, "phantom padding records must be dropped");
        assert_eq!(entries[0].name, "猪肉");
        assert_eq!(entries[1].name, "光模块");
        assert_eq!(entries[2].name, "银行");
        // Defensive: no entry has an empty name.
        for e in &entries {
            assert!(!e.name.trim().is_empty(), "no empty names allowed");
            assert!(!e.code.trim().is_empty(), "no empty codes allowed");
        }
    }
}
