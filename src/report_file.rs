//! Report-file download (报表/配置文件下载) — pytdx `get_report_file` parity.
//!
//! TDX hosts expose arbitrary data/config files (e.g. `zhb.zip`, `tdxhy.cfg`,
//! `block_*.dat`) over the SAME `0x06B9` chunked-download command used for
//! sector files. Unlike sector files there is no `0x02C5` meta query to learn
//! the size up front, so the loop paginates by chunk size until the server
//! returns a short or empty chunk.
//!
//! Two wire variants exist in the wild:
//!
//! - **HQ-server variant** (implemented here, production shape in injoyai/tdx
//!   `client.go GetReportFile` and byte-identical to our block-file frame):
//!   the standard `0c 37 18 6a …b9 06` request with `offset u32 + chunk u32 +
//!   filename` — works on the regular hq servers we already connect to.
//! - **calc-server variant** (pytdx `get_report_file.py`): a different outer
//!   header (`0C 12 34 00 00 00` + double length prefix wrapping the same
//!   `0x06B9` body) sent to the dedicated report hosts (`calc.tdx.com.cn`)
//!   with no setup handshake. Used for the `tdxfin/gpcw*` financial-report
//!   archives; intentionally NOT implemented — gpcw backfill is served by
//!   baostock in the liang stack (see docs/injoyai-comparison.md §3).
//!
//! `fetch_report_file` therefore fulfils the pytdx command-matrix slot
//! "get_report_file" (download a named file from a TDX server) on the
//! HQ-server path, matching injoyai's documented alignment ("对齐 pytdx
//! GetReportFile / mitdx get_report_file").

use crate::types::IndustryMapping;

/// Well-known report filenames served by the `0x06B9` download command.
///
/// Naming and semantics cross-checked against injoyai/tdx (MIT)
/// `protocol/model_block.go` const block.
pub mod filenames {
    /// Post-close sector/config bundle (板块/配置数据总包). A ZIP archive —
    /// this crate downloads it raw; unpacking is left to the caller
    /// (intentionally no `zip` dependency in the library).
    pub const ZHB_ZIP: &str = "zhb.zip";
    /// Per-stock industry classification (行业归属): market|code|TDX-industry|
    /// |SW-industry, GBK text. See [`crate::report_file::parse_tdxhy_cfg`].
    pub const TDXHY_CFG: &str = "tdxhy.cfg";
}

/// Safety cap for a single report-file download (loop guard against a server
/// that keeps returning full chunks forever). zhb.zip observed in the wild is
/// a few MB; 128 MB is two orders of magnitude above that.
pub const REPORT_FILE_MAX_BYTES: usize = 128 * 1024 * 1024;

/// Download a whole report file by repeatedly invoking `fetch_chunk`.
///
/// `fetch_chunk(offset)` must return the raw bytes of the chunk starting at
/// `offset` (empty = EOF). The loop stops at the first short chunk (a chunk
/// smaller than the requested size is the final one, per injoyai semantics)
/// or empty chunk. Errors from `fetch_chunk` abort the download.
///
/// Exposed as a free function so the pagination semantics are unit-testable
/// without a live connection; [`crate::client::TdxClient::fetch_report_file`]
/// is the thin I/O wrapper.
pub fn download_report_file(
    chunk_size: u32,
    mut fetch_chunk: impl FnMut(u32) -> anyhow::Result<Vec<u8>>,
) -> anyhow::Result<Vec<u8>> {
    let mut out: Vec<u8> = Vec::new();
    let mut offset: u32 = 0;
    loop {
        let chunk = fetch_chunk(offset)?;
        if chunk.is_empty() {
            break;
        }
        let len = chunk.len();
        out.extend_from_slice(&chunk);
        if len < chunk_size as usize {
            break;
        }
        offset = offset.saturating_add(len as u32);
        if out.len() > REPORT_FILE_MAX_BYTES {
            return Err(anyhow::anyhow!(
                "report file exceeded {REPORT_FILE_MAX_BYTES} byte safety cap"
            ));
        }
    }
    Ok(out)
}

/// Parse `tdxhy.cfg` (per-stock industry classification, GBK text) into
/// [`IndustryMapping`] rows.
///
/// Each non-empty line is `market|code|tdx_industry|||sw_industry` (pipe
/// separated; injoyai/tdx `ParseTdxHy`): market is a single digit (`0`=SZ,
/// `1`=SH), the TDX industry code carries a `T` prefix and the Shenwan
/// (申万) industry code an `X` prefix. Malformed lines are skipped silently —
/// the file is server-maintained and has shown trailing blank lines.
pub fn parse_tdxhy_cfg(data: &[u8]) -> Vec<IndustryMapping> {
    let (text, _, _) = encoding_rs::GBK.decode(data);
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim_end_matches('\r').trim();
        if line.is_empty() {
            continue;
        }
        let f: Vec<&str> = line.split('|').collect();
        if f.len() < 3 || f[0].is_empty() {
            continue;
        }
        let market = match f[0].as_bytes()[0] {
            b'0' => crate::types::Market::SZ,
            b'1' => crate::types::Market::SH,
            _ => continue,
        };
        let sw_hy = if f.len() >= 6 {
            f[5].to_string()
        } else {
            f[f.len() - 1].to_string()
        };
        out.push(IndustryMapping {
            market,
            code: f[1].to_string(),
            tdx_hy: f[2].to_string(),
            sw_hy,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pagination loop terminates on a short final chunk and concatenates
    /// in order (injoyai semantics: a chunk smaller than requested = last).
    #[test]
    fn test_download_loop_short_final_chunk() {
        let mut calls: Vec<u32> = Vec::new();
        let data = download_report_file(4, |off| {
            calls.push(off);
            match off {
                0 => Ok(vec![1, 2, 3, 4]),
                4 => Ok(vec![5, 6]),
                _ => Ok(vec![]),
            }
        })
        .unwrap();
        assert_eq!(data, vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(calls, vec![0, 4]);
    }

    /// Empty chunk = EOF (pytdx by_size with filesize=0 semantics).
    #[test]
    fn test_download_loop_empty_chunk_eof() {
        let data = download_report_file(4, |off| {
            if off == 0 {
                Ok(vec![9, 9, 9, 9])
            } else {
                Ok(vec![])
            }
        })
        .unwrap();
        assert_eq!(data, vec![9, 9, 9, 9]);
    }

    /// A server that always returns full chunks must hit the safety cap and
    /// error out instead of looping forever.
    #[test]
    fn test_download_loop_safety_cap() {
        let full = vec![0u8; 4096];
        let err = download_report_file(4096, |_| Ok(full.clone())).unwrap_err();
        assert!(err.to_string().contains("safety cap"));
    }

    /// Zero-length file (first chunk empty) yields empty output, not an error.
    #[test]
    fn test_download_loop_zero_length_file() {
        let data = download_report_file(30000, |_| Ok(vec![])).unwrap();
        assert!(data.is_empty());
    }

    /// tdxhy.cfg parsing: field extraction, GBK decoding of Chinese industry
    /// names, CRLF tolerance, blank/garbage line skipping.
    #[test]
    fn test_parse_tdxhy_cfg() {
        let mut raw: Vec<u8> = Vec::new();
        // market|code|TDX-hy|||SW-hy — with a GBK Chinese SW industry name.
        let (gbk_name, _, _) = encoding_rs::GBK.encode("白酒");
        let mut line3 = "1|600519|T0130|||".as_bytes().to_vec();
        line3.extend_from_slice(&gbk_name);
        raw.extend_from_slice(b"0|000001|T0430|||X0120\r\n");
        raw.extend_from_slice(b"\r\n"); // blank line (CRLF)
        raw.extend_from_slice(&line3);
        raw.extend_from_slice(b"\n");
        raw.extend_from_slice(b"garbage-no-pipes\n"); // skipped (<3 fields)
        raw.extend_from_slice(b"9|600000|T0130|||X0110\n"); // bad market digit

        let rows = parse_tdxhy_cfg(&raw);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].market, crate::types::Market::SZ);
        assert_eq!(rows[0].code, "000001");
        assert_eq!(rows[0].tdx_hy, "T0430");
        assert_eq!(rows[0].sw_hy, "X0120");
        assert_eq!(rows[1].market, crate::types::Market::SH);
        assert_eq!(rows[1].code, "600519");
        assert_eq!(rows[1].sw_hy, "白酒");
    }

    /// Short rows (<6 fields) fall back to the LAST field for the SW industry,
    /// mirroring injoyai `ParseTdxHy`.
    #[test]
    fn test_parse_tdxhy_cfg_short_row_fallback() {
        let rows = parse_tdxhy_cfg(b"1|601398|T4101|X0001\n");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tdx_hy, "T4101");
        assert_eq!(rows[0].sw_hy, "X0001");
    }
}
