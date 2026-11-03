//! zhb.zip report-bundle parsers (报表族解析层) — injoyai `GetZHBFiles` parity.
//!
//! [`zhb.zip`](crate::report_file::filenames::ZHB_ZIP) is TDX's post-close
//! config/statistics总包: a ZIP archive fetched over the `0x06B9` report-file
//! command (see [`crate::report_file`]). This module unpacks it and parses the
//! seven SH/SZ datasets it carries (2026-11-03 live capture: 47 entries, 7 of
//! them parsed here; the rest — HK/BJ configs, broker tables, UI strings —
//! stay available as raw bytes in [`ZhbReports::files`]):
//!
//! | file | rows (live) | dataset |
//! |---|---|---|
//! | `tdxzs.cfg` | 604 | sector/block index defs: name ↔ index code (880xxx concept/industry, 881xxx region) |
//! | `tdxzs3.cfg` | 1071 | same format, extended set |
//! | `tdxbk.cfg` | 58 | concept-sector short ↔ full-name aliases |
//! | `tdxstat.cfg` | 8107 | per-stock comprehensive stats (35 pipe fields) |
//! | `tdxstat2.cfg` | 8107 | per-stock money-flow + block membership (21 fields) |
//! | `xgsg.cfg` | 10 | new-stock subscription (IPO) entries (18 fields) |
//! | `spblock.dat` | 36 blocks / 35362 members | special blocks incl. 中证2000/国证2000 (no 400-member cap) |
//!
//! All payloads are GBK text, `|`-separated (spblock: `#` section headers +
//! 7-digit member lines). Wire semantics cross-checked against injoyai/tdx
//! (MIT) `model_block.go` / `model_stat.go` / `model_xgsg.go` /
//! `model_spblock.go`; field-level provenance for the *named* numeric fields
//! is documented per struct (fields verified by injoyai against live quotes
//! are marked, everything unverified stays in `fields`).
//!
//! Verified-field discipline: named numeric fields are conveniences mapped at
//! the SAME index injoyai validated; when injoyai's own docs mark a field as
//! inferred-only, it is NOT promoted to a named field here.

use std::collections::BTreeMap;

use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};

/// Inner filenames of [`zhb.zip`](crate::report_file::filenames::ZHB_ZIP)
/// parsed by this module (naming cross-checked against injoyai `model_block.go`
/// / `model_stat.go` / `model_xgsg.go` / `model_spblock.go`).
pub mod filenames {
    /// Sector/block index definitions (板块指数配置): name ↔ index code ↔
    /// type/subtype. Serves as the name→880xxx/881xxx-id bridge that
    /// `block_*.dat` files lack.
    pub const TDXZS_CFG: &str = "tdxzs.cfg";
    /// Extended sector index definitions — identical format to
    /// [`TDXZS_CFG`], a superset delivered alongside it.
    pub const TDXZS3_CFG: &str = "tdxzs3.cfg";
    /// Concept-sector short ↔ full-name aliases (概念板块简称↔全称).
    pub const TDXBK_CFG: &str = "tdxbk.cfg";
    /// Per-stock comprehensive statistics (个股综合统计, 35 pipe fields).
    pub const TDXSTAT_CFG: &str = "tdxstat.cfg";
    /// Per-stock money-flow + block membership (资金流向+板块归属, 21 fields).
    pub const TDXSTAT2_CFG: &str = "tdxstat2.cfg";
    /// New-stock subscription list (新股申购, 18 fields).
    pub const XGSG_CFG: &str = "xgsg.cfg";
    /// Special/professional blocks (专业板块, GBK text — unlike the
    /// binary `block_*.dat` there is NO 400-member cap, so it carries the
    /// big index constituents: 中证2000/中证1000/国证2000/中证A500…).
    pub const SPBLOCK_DAT: &str = "spblock.dat";
}

/// Decode GBK bytes and split into `\n` lines with trailing `\r` stripped.
fn gbk_lines(data: &[u8]) -> Vec<String> {
    let (text, _, _) = encoding_rs::GBK.decode(data);
    text.split('\n')
        .map(|l| l.trim_end_matches('\r').to_string())
        .collect()
}

/// Parse pipe field `i` as `T`; missing/empty/malformed fields yield `T::default()`
/// (mirrors injoyai `Float64FromStr`/`IntFromStr` leniency — server files
/// contain genuinely empty slots).
fn field_num<T: std::str::FromStr + Default>(f: &[&str], i: usize) -> T {
    f.get(i)
        .and_then(|s| s.trim().parse::<T>().ok())
        .unwrap_or_default()
}

/// Pipe field `i` as an owned string; out-of-range yields `""`.
fn field_str(f: &[&str], i: usize) -> String {
    f.get(i).unwrap_or(&"").to_string()
}

/// A sector/block index definition — one `tdxzs.cfg` / `tdxzs3.cfg` row.
///
/// `block_*.dat` sector files name their blocks but carry no index id; this
/// table maps the name to the TDX block-index code quoted as an index
/// (880xxx = industry/concept, 881xxx = region).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectorIndexDef {
    /// Block name as used by `block_*.dat` (GBK-decoded), e.g. `黑龙江`.
    pub name: String,
    /// Block index code (id), e.g. `880081`, `881478`.
    pub code: String,
    /// Block type code (observed values 2/3/5/12; TDX-internal, no public doc).
    pub kind: u16,
    /// Block sub-type code (observed 1/2; TDX-internal).
    pub sub_kind: u16,
    /// Constituent reference — a member-file ordinal (`1`, `2`, … for region
    /// blocks) or a name (`轮动趋势`, `T12`); TDX-internal.
    pub ref_id: String,
}

/// Parse `tdxzs.cfg` / `tdxzs3.cfg` (板块指数配置) into [`SectorIndexDef`] rows.
///
/// Each non-empty, non-`#` line is `名称|指数代码|类型|子类型|flag|成分标识`,
/// e.g. `轮动趋势|880081|5|2|0|轮动趋势` / `黑龙江|880201|3|1|0|1` (real
/// 2026-11-03 capture). Rows with a missing name or code are skipped.
pub fn parse_zhb_tdxzs(data: &[u8]) -> Vec<SectorIndexDef> {
    let mut out = Vec::new();
    for ln in gbk_lines(data) {
        if ln.is_empty() || ln.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = ln.split('|').collect();
        if f.len() < 2 || f[0].is_empty() || f[1].is_empty() {
            continue;
        }
        out.push(SectorIndexDef {
            name: f[0].to_string(),
            code: f[1].to_string(),
            kind: field_num(&f, 2),
            sub_kind: field_num(&f, 3),
            ref_id: field_str(&f, 5),
        });
    }
    out
}

/// A concept-sector alias — one `tdxbk.cfg` row.
///
/// `block_gn.dat` uses the short name (`锂电池`) while `tdxzs.cfg` indexes
/// the full name (`锂电池概念`); this table bridges the two so sector
/// entries can be matched to their block index code in two hops.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectorAlias {
    /// Short name as used inside `block_gn.dat`, e.g. `锂电池`.
    pub short: String,
    /// Full name as used inside `tdxzs.cfg`, e.g. `锂电池概念`.
    pub full: String,
}

/// Parse `tdxbk.cfg` (概念板块简称↔全称) into [`SectorAlias`] rows.
///
/// Each non-empty, non-`#` line is `flag|简称|全称|flag2`, e.g.
/// `1|锂电池|锂电池概念|0` (real capture; the `flag`/`flag2` bookends are
/// undocumented TDX-internal values and are dropped). Requires ≥3 fields
/// with non-empty short AND full names — real files contain rows with an
/// empty trailing flag2.
pub fn parse_zhb_tdxbk(data: &[u8]) -> Vec<SectorAlias> {
    let mut out = Vec::new();
    for ln in gbk_lines(data) {
        if ln.is_empty() || ln.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = ln.split('|').collect();
        if f.len() < 3 || f[1].is_empty() || f[2].is_empty() {
            continue;
        }
        out.push(SectorAlias {
            short: f[1].to_string(),
            full: f[2].to_string(),
        });
    }
    out
}

/// Per-stock comprehensive statistics — one `tdxstat.cfg` row (35 fields).
///
/// Named fields below are the ones injoyai verified against live quotes and
/// same-source daily bars (10 large caps, 2026); the full raw row is kept in
/// [`Self::fields`] because the remaining ~20 columns are TDX-internal with
/// no public semantics. Index comments are 0-based `fields` offsets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StockStat {
    /// Market digit: 0=SZ, 1=SH, 2=BJ (BJ rows appear in the live file;
    /// this crate serves SH/SZ quotes but keeps the raw digit rather than
    /// dropping rows).
    pub market: u8,
    /// 6-digit security code.
    pub code: String,
    /// Data date `YYYYMMDD` (file lags one trading day — live capture on
    /// 2026-11-03 carries 20261102).
    pub date: String,
    /// PE (TTM) — \[3\], verified 10/10 against live quotes.
    pub pe_ttm: f64,
    /// Consecutive up/down days, negative = down streak — \[5\], exact vs
    /// same-source daily bars.
    pub trend_days: i64,
    /// Day change % — \[6\], verified 10/10 (cross-consistent with
    /// [`StockMoneyFlow::change_pct`]).
    pub change_pct: f64,
    /// Static PE — \[9\], verified 10/10.
    pub pe_static: f64,
    /// Dividend yield % (TDX口径) — \[10\], verified 10/10.
    pub div_yield_pct: f64,
    /// 5-day change % — \[28\], exact vs 130-day same-source dailies.
    pub chg_5d_pct: f64,
    /// 10-day change % — \[30\], exact.
    pub chg_10d_pct: f64,
    /// 20-day change % — \[18\], MAE 0.23pp vs dailies.
    pub chg_20d_pct: f64,
    /// 60-day change % — \[20\], exact.
    pub chg_60d_pct: f64,
    /// Year-to-date change % (base = prior-year close) — \[21\], MAE 0.73pp
    /// (dividend-adjustment口径 differences remain).
    pub chg_ytd_pct: f64,
    /// All 35 raw pipe fields (0-based), unmapped columns included.
    pub fields: Vec<String>,
}

/// Parse `tdxstat.cfg` (个股综合统计) into [`StockStat`] rows.
///
/// One row per security, market-wide (8107 rows in the 2026-11-03 capture,
/// SH+SZ+BJ). Lines are GBK `|`-separated; rows need ≥5 fields and a code.
pub fn parse_zhb_tdxstat(data: &[u8]) -> Vec<StockStat> {
    let mut out = Vec::new();
    for ln in gbk_lines(data) {
        if ln.is_empty() || ln.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = ln.split('|').collect();
        if f.len() < 5 || f[1].is_empty() {
            continue;
        }
        out.push(StockStat {
            market: field_num(&f, 0),
            code: f[1].to_string(),
            date: field_str(&f, 4),
            pe_ttm: field_num(&f, 3),
            trend_days: field_num(&f, 5),
            change_pct: field_num(&f, 6),
            pe_static: field_num(&f, 9),
            div_yield_pct: field_num(&f, 10),
            chg_5d_pct: field_num(&f, 28),
            chg_10d_pct: field_num(&f, 30),
            chg_20d_pct: field_num(&f, 18),
            chg_60d_pct: field_num(&f, 20),
            chg_ytd_pct: field_num(&f, 21),
            fields: f.iter().map(|s| s.to_string()).collect(),
        });
    }
    out
}

/// Per-stock money-flow + block membership — one `tdxstat2.cfg` row (21 fields).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StockMoneyFlow {
    /// Market digit: 0=SZ, 1=SH, 2=BJ.
    pub market: u8,
    /// 6-digit security code.
    pub code: String,
    /// Data date `YYYYMMDD`.
    pub date: String,
    /// Today's turnover in 万元 — \[3\], exact vs Eastmoney live.
    pub amount_wan: f64,
    /// Previous day's turnover in 万元 — \[5\], exact.
    pub amount_prev_wan: f64,
    /// Owning/leading block index code — \[13\] (880xxx industry/concept,
    /// 881xxx region); the name→code-free reverse of `block_*.dat`
    /// membership. May be empty.
    pub block_index: String,
    /// IPO issue price in 元 — \[16\], 10/10 verified.
    pub ipo_price: f64,
    /// 52-week high in 元 — \[17\].
    pub high_52w: f64,
    /// 52-week low in 元 — \[18\].
    pub low_52w: f64,
    /// Day change % — \[11\], cross-consistent with [`StockStat::change_pct`].
    pub change_pct: f64,
    /// All 21 raw pipe fields (0-based); the per-tier fund-flow splits are
    /// injoyai-inferred and stay unnamed here.
    pub fields: Vec<String>,
}

/// Parse `tdxstat2.cfg` (资金流向+板块归属) into [`StockMoneyFlow`] rows.
///
/// Row layout mirrors [`parse_zhb_tdxstat`]; rows need ≥14 fields and a code.
pub fn parse_zhb_tdxstat2(data: &[u8]) -> Vec<StockMoneyFlow> {
    let mut out = Vec::new();
    for ln in gbk_lines(data) {
        if ln.is_empty() || ln.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = ln.split('|').collect();
        if f.len() < 14 || f[1].is_empty() {
            continue;
        }
        out.push(StockMoneyFlow {
            market: field_num(&f, 0),
            code: f[1].to_string(),
            date: field_str(&f, 2),
            amount_wan: field_num(&f, 3),
            amount_prev_wan: field_num(&f, 5),
            block_index: field_str(&f, 13),
            ipo_price: field_num(&f, 16),
            high_52w: field_num(&f, 17),
            low_52w: field_num(&f, 18),
            change_pct: field_num(&f, 11),
            fields: f.iter().map(|s| s.to_string()).collect(),
        });
    }
    out
}

/// A new-stock subscription (IPO) entry — one `xgsg.cfg` row (18 fields).
///
/// Only `market`/`code`/`apply_date`/`issue_price`/`name` are semantically
/// confirmed; the remaining columns (发行量/中签率/募资额/上市日期…) are
/// injoyai-inferred and remain in [`Self::fields`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IpoEntry {
    /// Market digit: 0=SZ, 1=SH, 2=BJ.
    pub market: u8,
    /// Subscription code (申购代码), 6 digits.
    pub code: String,
    /// Subscription date `YYYYMMDD` — \[2\].
    pub apply_date: String,
    /// Issue price in 元 — \[3\].
    pub issue_price: f64,
    /// Security short name (GBK-decoded) — \[14\], e.g. `钶锐锶`.
    pub name: String,
    /// All 18 raw pipe fields (0-based).
    pub fields: Vec<String>,
}

/// Parse `xgsg.cfg` (新股申购) into [`IpoEntry`] rows.
///
/// Live capture carries ~10 recent/pending IPOs; rows need ≥15 fields.
pub fn parse_zhb_xgsg(data: &[u8]) -> Vec<IpoEntry> {
    let mut out = Vec::new();
    for ln in gbk_lines(data) {
        if ln.is_empty() || ln.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = ln.split('|').collect();
        if f.len() < 15 || f[1].is_empty() {
            continue;
        }
        out.push(IpoEntry {
            market: field_num(&f, 0),
            code: f[1].to_string(),
            apply_date: field_str(&f, 2),
            issue_price: field_num(&f, 3),
            name: field_str(&f, 14),
            fields: f.iter().map(|s| s.to_string()).collect(),
        });
    }
    out
}

/// A special/professional block from `spblock.dat` — name + members.
///
/// Unlike the binary `block_*.dat` records (fixed 400-member cap), spblock is
/// GBK text with no member limit, which is why the big index constituents
/// (中证2000 = 2000 members, 融资融券 = 4490 in the live capture) live here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecialBlock {
    /// Block name with the leading `#` stripped, e.g. `中证2000`.
    pub name: String,
    /// Member codes, 7 chars each: market digit (`0`=SZ `1`=SH `2`=BJ)
    /// followed by the 6-digit code, e.g. `0000001` (SZ 000001).
    pub codes: Vec<String>,
}

/// Parse `spblock.dat` (专业板块) into [`SpecialBlock`] rows.
///
/// Format: `#板块名` section headers followed by 7-digit member lines
/// (CRLF-separated, NUL-padded trailing bytes tolerated). Member lines
/// before the first header, blank lines and anything that is not a 7-digit
/// run are ignored.
pub fn parse_zhb_spblock(data: &[u8]) -> Vec<SpecialBlock> {
    let mut out: Vec<SpecialBlock> = Vec::new();
    for ln in gbk_lines(data) {
        let ln = ln.trim_matches('\u{0}').trim();
        if ln.is_empty() {
            continue;
        }
        if let Some(name) = ln.strip_prefix('#') {
            out.push(SpecialBlock {
                name: name.trim().to_string(),
                codes: Vec::new(),
            });
            continue;
        }
        let is_member = ln.len() == 7 && ln.bytes().all(|b| b.is_ascii_digit());
        if is_member && let Some(cur) = out.last_mut() {
            cur.codes.push(ln.to_string());
        }
    }
    out
}

/// Unpack a raw `zhb.zip` payload into `filename → bytes`.
///
/// All archive entries are extracted (stored and deflate methods). The map
/// keys are the archive's inner names as-is (`tdxzs.cfg`, `spblock.dat`, …),
/// ready for the `parse_zhb_*` functions or [`parse_zhb_reports`].
pub fn unpack_zhb(raw: &[u8]) -> Result<BTreeMap<String, Vec<u8>>> {
    if raw.is_empty() {
        return Err(anyhow!("zhb.zip payload is empty"));
    }
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(raw))
        .map_err(|e| anyhow!("zhb.zip is not a valid ZIP archive: {e}"))?;
    let mut out = BTreeMap::new();
    for i in 0..archive.len() {
        let mut entry = archive
            .by_index(i)
            .map_err(|e| anyhow!("zhb.zip entry {i} unreadable: {e}"))?;
        if entry.is_dir() {
            continue;
        }
        let mut buf = Vec::with_capacity(entry.size() as usize);
        std::io::Read::read_to_end(&mut entry, &mut buf)
            .map_err(|e| anyhow!("zhb.zip entry {} corrupt: {e}", entry.name()))?;
        out.insert(entry.name().to_string(), buf);
    }
    Ok(out)
}

/// Every parsed dataset of one `zhb.zip` download, plus the raw entries.
///
/// Built by [`parse_zhb_reports`] (pure/idempotent — safe to re-run over the
/// same unpacked map) or fetched wholesale via
/// [`crate::client::TdxClient::fetch_zhb_reports`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ZhbReports {
    /// All raw archive entries by inner filename (includes the ~40 files this
    /// module does not parse: HK/BJ configs, broker tables, UI strings…).
    pub files: BTreeMap<String, Vec<u8>>,
    /// `tdxzs.cfg` — sector index definitions (604 rows live).
    pub sector_indices: Vec<SectorIndexDef>,
    /// `tdxzs3.cfg` — extended sector index definitions (1071 rows live).
    pub sector_indices_ext: Vec<SectorIndexDef>,
    /// `tdxbk.cfg` — concept-sector short↔full aliases (58 rows live).
    pub sector_aliases: Vec<SectorAlias>,
    /// `tdxstat.cfg` — per-stock comprehensive stats (8107 rows live).
    pub stock_stats: Vec<StockStat>,
    /// `tdxstat2.cfg` — per-stock money-flow + block membership (8107 rows live).
    pub money_flows: Vec<StockMoneyFlow>,
    /// `xgsg.cfg` — new-stock subscription entries (10 rows live).
    pub ipos: Vec<IpoEntry>,
    /// `spblock.dat` — special blocks (36 blocks / 35362 members live).
    pub special_blocks: Vec<SpecialBlock>,
}

/// Parse every known dataset from an unpacked zhb map — pure and idempotent.
///
/// Missing inner files yield an empty Vec for that dataset (the zip is
/// server-maintained; e.g. `xgsg.cfg` may legitimately disappear when no
/// IPO is pending) — callers wanting strictness can check
/// [`ZhbReports::files`] for the exact key set.
pub fn parse_zhb_reports(files: &BTreeMap<String, Vec<u8>>) -> ZhbReports {
    let get = |name: &str| -> Vec<u8> { files.get(name).cloned().unwrap_or_default() };
    ZhbReports {
        sector_indices: parse_zhb_tdxzs(&get(filenames::TDXZS_CFG)),
        sector_indices_ext: parse_zhb_tdxzs(&get(filenames::TDXZS3_CFG)),
        sector_aliases: parse_zhb_tdxbk(&get(filenames::TDXBK_CFG)),
        stock_stats: parse_zhb_tdxstat(&get(filenames::TDXSTAT_CFG)),
        money_flows: parse_zhb_tdxstat2(&get(filenames::TDXSTAT2_CFG)),
        ipos: parse_zhb_xgsg(&get(filenames::XGSG_CFG)),
        special_blocks: parse_zhb_spblock(&get(filenames::SPBLOCK_DAT)),
        files: files.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fixtures below are VERBATIM bytes captured from a live zhb.zip download
    // on 2026-11-03 (data date 20261102) — GBK-encoded, CRLF line endings,
    // empty trailing flag fields included. See examples/zhb_reports_smoke.rs
    // for the live-refresh path.

    /// Fixtures are `&[&[u8]]` chunks (byte-string literals cannot span
    /// lines); [`cat`] stitches the verbatim capture back together.
    fn cat(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        for p in parts {
            out.extend_from_slice(p);
        }
        out
    }

    /// tdxzs.cfg: rows 1/3 (概念) + region row + the `TDX 综企` tail row
    /// (name contains a space — must survive trimming).
    const FIXTURE_TDXZS: &[&[u8]] = &[
        b"\xc2\xd6\xb6\xaf\xc7\xf7\xca\xc6\x7c\x38\x38\x30\x30\x38\x31\x7c\x35\x7c\x32\x7c\x30\x7c\xc2\xd6\xb6",
        b"\xaf\xc7\xf7\xca\xc6\x0d\x0a\xba\xda\xc1\xfa\xbd\xad\x7c\x38\x38\x30\x32\x30\x31\x7c\x33\x7c\x31",
        b"\x7c\x30\x7c\x31\x0d\x0a\x54\x44\x58\x20\xd7\xdb\xc6\xf3\x7c\x38\x38\x30\x39\x39\x33\x7c\x32\x7c",
        b"\x31\x7c\x30\x7c\x54\x31\x33\x0d",
    ];

    /// tdxbk.cfg: alias row with flag2=0 and a real row with EMPTY flag2.
    const FIXTURE_TDXBK: &[&[u8]] = &[
        b"\x31\x7c\xef\xae\xb5\xe7\xb3\xd8\x7c\xef\xae\xb5\xe7\xb3\xd8\xb8\xc5\xc4\xee\x7c\x30\x0d\x0a\x31\x7c",
        b"\xcc\xbc\xcf\xcb\xce\xac\x7c\xcc\xbc\xcf\xcb\xce\xac\xb8\xc5\xc4\xee\x7c\x0d",
    ];

    /// tdxstat.cfg: the full 35-field 000001 (平安银行) row, data 20261102.
    const FIXTURE_TDXSTAT: &[&[u8]] = &[
        b"\x30\x7c\x30\x30\x30\x30\x30\x31\x7c\x2d\x30\x2e\x32\x39\x37\x34\x7c\x35\x2e\x31\x35\x7c\x32\x30\x32",
        b"\x36\x31\x31\x30\x32\x7c\x2d\x31\x7c\x2d\x30\x2e\x38\x36\x7c\x30\x2e\x38\x37\x7c\x32\x2e\x30\x33",
        b"\x7c\x35\x2e\x32\x35\x32\x38\x7c\x35\x2e\x32\x38\x7c\x38\x31\x36\x30\x35\x36\x2e\x35\x36\x7c\x7c",
        b"\x7c\x33\x39\x31\x32\x34\x30\x30\x2e\x30\x30\x7c\x34\x31\x36\x39\x38\x7c\x7c\x31\x2e\x36\x37\x7c",
        b"\x32\x2e\x31\x32\x7c\x31\x2e\x35\x30\x7c\x31\x2e\x34\x31\x7c\x36\x2e\x38\x35\x7c\x38\x31\x32\x30",
        b"\x32\x7c\x35\x32\x7c\x34\x31\x35\x39\x36\x31\x30\x30\x2e\x30\x30\x7c\x7c\x30\x7c\x30\x2e\x36\x31",
        b"\x7c\x32\x2e\x31\x32\x7c\x30\x2e\x38\x37\x7c\x2d\x30\x2e\x39\x34\x7c\x7c\x7c\x7c\x38\x30\x30\x30",
        b"\x30\x30\x30\x2e\x30\x30\x0d",
    ];

    /// tdxstat2.cfg: the full 21-field 000001 row.
    const FIXTURE_TDXSTAT2: &[&[u8]] = &[
        b"\x30\x7c\x30\x30\x30\x30\x30\x31\x7c\x32\x30\x32\x36\x31\x31\x30\x32\x7c\x31\x38\x35\x30\x33\x31\x2e",
        b"\x31\x33\x7c\x7c\x32\x31\x35\x32\x33\x39\x2e\x34\x30\x7c\x7c\x32\x32\x38\x33\x38\x39\x2e\x39\x36",
        b"\x7c\x7c\x31\x36\x33\x39\x38\x7c\x31\x31\x35\x32\x33\x7c\x2d\x30\x2e\x38\x36\x7c\x37\x2e\x37\x35",
        b"\x7c\x38\x38\x30\x38\x34\x35\x7c\x31\x39\x30\x32\x2e\x31\x37\x7c\x31\x33\x32\x38\x2e\x36\x30\x7c",
        b"\x34\x30\x2e\x30\x30\x30\x7c\x31\x31\x2e\x38\x39\x30\x7c\x39\x2e\x37\x34\x30\x7c\x2d\x30\x2e\x35",
        b"\x32\x7c\x30\x2e\x34\x34\x0d",
    ];

    /// xgsg.cfg: the 688827 (钶锐锶) row, 18 fields.
    const FIXTURE_XGSG: &[&[u8]] = &[
        b"\x31\x7c\x36\x38\x38\x38\x32\x37\x7c\x32\x30\x32\x36\x31\x30\x32\x39\x7c\x34\x35\x2e\x33\x37\x30\x7c",
        b"\x31\x37\x31\x32\x2e\x38\x36\x30\x30\x7c\x35\x34\x38\x2e\x31\x30\x30\x30\x7c\x34\x31\x2e\x38\x36",
        b"\x30\x7c\x7c\x7c\x30\x2e\x30\x32\x31\x31\x36\x32\x39\x31\x7c\x37\x38\x37\x38\x32\x37\x7c\x30\x2e",
        b"\x34\x30\x30\x30\x7c\x32\x30\x32\x36\x31\x31\x30\x32\x7c\x31\x31\x37\x35\x30\x2e\x34\x31\x36\x30",
        b"\x7c\xee\xdd\xc8\xf1\xef\xc8\x7c\x34\x35\x2e\x33\x37\x7c\x30\x2e\x34\x30\x7c\x34\x31\x2e\x38\x36",
        b"\x0d",
    ];

    /// spblock.dat: `#融资融券` header + first three members (SZ 000001/2/6).
    const FIXTURE_SPBLOCK: &[&[u8]] = &[
        b"\x23\xc8\xda\xd7\xca\xc8\xda\xc8\xaf\x0d\x0a\x30\x30\x30\x30\x30\x30\x31\x0d\x0a\x30\x30\x30\x30\x30\x30\x32",
        b"\x0d\x0a\x30\x30\x30\x30\x30\x30\x36\x0d\x0a",
    ];

    #[test]
    fn test_parse_zhb_tdxzs_fixture() {
        let rows = parse_zhb_tdxzs(&cat(FIXTURE_TDXZS));
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].name, "轮动趋势");
        assert_eq!(rows[0].code, "880081");
        assert_eq!((rows[0].kind, rows[0].sub_kind), (5, 2));
        assert_eq!(rows[0].ref_id, "轮动趋势");
        // Region block: numeric constituent-file ordinal.
        assert_eq!(rows[1].name, "黑龙江");
        assert_eq!(rows[1].code, "880201");
        assert_eq!(rows[1].ref_id, "1");
        // Name with an embedded space must survive intact.
        assert_eq!(rows[2].name, "TDX 综企");
        assert_eq!(rows[2].code, "880993");
        assert_eq!(rows[2].ref_id, "T13");
    }

    #[test]
    fn test_parse_zhb_tdxbk_fixture() {
        let rows = parse_zhb_tdxbk(&cat(FIXTURE_TDXBK));
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].short, "锂电池");
        assert_eq!(rows[0].full, "锂电池概念");
        // Real capture: flag2 slot empty — row must still parse.
        assert_eq!(rows[1].short, "碳纤维");
        assert_eq!(rows[1].full, "碳纤维概念");
    }

    #[test]
    fn test_parse_zhb_tdxstat_fixture() {
        let rows = parse_zhb_tdxstat(&cat(FIXTURE_TDXSTAT));
        assert_eq!(rows.len(), 1);
        let s = &rows[0];
        assert_eq!(
            (s.market, s.code.as_str(), s.date.as_str()),
            (0, "000001", "20261102")
        );
        assert_eq!(s.fields.len(), 35);
        // Verified-field mapping (indices per injoyai model_stat.go).
        assert_eq!(s.pe_ttm, 5.15);
        assert_eq!(s.trend_days, -1);
        assert_eq!(s.change_pct, -0.86);
        assert_eq!(s.pe_static, 5.2528);
        assert_eq!(s.div_yield_pct, 5.28);
        assert_eq!(s.chg_5d_pct, 2.12); // fields[28]
        assert_eq!(s.chg_10d_pct, -0.94); // fields[30]
        assert_eq!(s.chg_20d_pct, 2.12); // fields[18]
        assert_eq!(s.chg_60d_pct, 1.41); // fields[20]
        assert_eq!(s.chg_ytd_pct, 6.85); // fields[21]
    }

    #[test]
    fn test_parse_zhb_tdxstat2_fixture() {
        let rows = parse_zhb_tdxstat2(&cat(FIXTURE_TDXSTAT2));
        assert_eq!(rows.len(), 1);
        let s = &rows[0];
        assert_eq!(
            (s.market, s.code.as_str(), s.date.as_str()),
            (0, "000001", "20261102")
        );
        assert_eq!(s.fields.len(), 21);
        assert_eq!(s.amount_wan, 185031.13);
        assert_eq!(s.amount_prev_wan, 215239.40);
        assert_eq!(s.change_pct, -0.86);
        assert_eq!(s.block_index, "880845");
        assert_eq!(s.ipo_price, 40.0);
        assert_eq!(s.high_52w, 11.89);
        assert_eq!(s.low_52w, 9.74);
    }

    #[test]
    fn test_parse_zhb_xgsg_fixture() {
        let rows = parse_zhb_xgsg(&cat(FIXTURE_XGSG));
        assert_eq!(rows.len(), 1);
        let s = &rows[0];
        assert_eq!((s.market, s.code.as_str()), (1, "688827"));
        assert_eq!(s.apply_date, "20261029");
        assert_eq!(s.issue_price, 45.37);
        assert_eq!(s.name, "钶锐锶");
        assert_eq!(s.fields.len(), 18);
    }

    #[test]
    fn test_parse_zhb_spblock_fixture() {
        let blocks = parse_zhb_spblock(&cat(FIXTURE_SPBLOCK));
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].name, "融资融券");
        assert_eq!(blocks[0].codes, vec!["0000001", "0000002", "0000006"]);
    }

    /// Malformed input discipline: comments, blanks, short rows, member lines
    /// before any header are all skipped without error.
    #[test]
    fn test_parsers_skip_garbage() {
        assert!(parse_zhb_tdxzs(b"# comment\r\n\r\nonlyonefield\n").is_empty());
        // tdxbk: <3 fields, empty short, empty full — all skipped.
        assert!(parse_zhb_tdxbk(b"1|no-full\n1||full|x\n1|short||x\n").is_empty());
        assert!(parse_zhb_tdxstat(b"0\n\n0|000001\n").is_empty()); // <5 fields
        assert!(parse_zhb_tdxstat2(b"0|000001|20261102\n").is_empty()); // <14 fields
        assert!(parse_zhb_xgsg(b"1|688827|20261029\n").is_empty()); // <15 fields
        // spblock: member before header ignored; non-digit line ignored.
        let blocks = parse_zhb_spblock(b"0000001\r\n#A\r\n12345\r\n1234567890\r\n0000002\r\n");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].name, "A");
        assert_eq!(blocks[0].codes, vec!["0000002"]);
        // Empty numeric fields parse as 0 (real files have empty slots).
        let rows = parse_zhb_tdxstat(b"0|000001|||||||||||||||||||||||||||||||||||");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].pe_ttm, 0.0);
    }

    /// unpack_zhb + parse_zhb_reports round-trip over an in-memory archive
    /// (one stored + one deflate entry, matching the live zip's method mix).
    #[test]
    fn test_unpack_and_parse_zhb_reports() {
        use std::io::Write as _;

        let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let stored = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        let deflated = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        w.start_file(filenames::TDXBK_CFG, stored).unwrap();
        w.write_all(&cat(FIXTURE_TDXBK)).unwrap();
        w.start_file(filenames::SPBLOCK_DAT, deflated).unwrap();
        w.write_all(&cat(FIXTURE_SPBLOCK)).unwrap();
        let zipped = w.finish().unwrap().into_inner();

        let files = unpack_zhb(&zipped).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(
            files.get(filenames::TDXBK_CFG).unwrap(),
            &cat(FIXTURE_TDXBK)
        );

        let reports = parse_zhb_reports(&files);
        assert_eq!(reports.sector_aliases.len(), 2);
        assert_eq!(reports.special_blocks.len(), 1);
        // Missing datasets degrade to empty (documented leniency)…
        assert!(reports.stock_stats.is_empty());
        assert!(reports.ipos.is_empty());
        // …while the raw map keeps every entry for the caller.
        assert_eq!(reports.files.len(), 2);
        // Idempotent: re-parse over the same map yields the identical value.
        assert_eq!(parse_zhb_reports(&files), reports);
    }

    /// unpack_zhb rejects an empty payload outright.
    #[test]
    fn test_unpack_zhb_empty() {
        assert!(unpack_zhb(b"").is_err());
        assert!(unpack_zhb(b"PK\x03\x04truncated").is_err());
    }
}
