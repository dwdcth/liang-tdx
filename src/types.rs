//! Public data types shared across the crate: markets, k-line categories
//! and the wire-derived records returned by the `fetch_*` API.
//!
//! Field-level wire notes (units, unadjusted/qfq caveats, per-endpoint
//! quirks) live on each struct; pinyin field names follow the pytdx/rustdx
//! convention where a type mirrors those parsers one-to-one
//! (e.g. [`FinanceInfo`], [`XdxrEvent`]).

/// Market exchange identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Market {
    /// Shenzhen Stock Exchange (protocol market id 0).
    SZ = 0,
    /// Shanghai Stock Exchange (protocol market id 1).
    SH = 1,
}

/// K-line category types (matching TDX protocol).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KlineType {
    /// 5-minute bars.
    Min5 = 0,
    /// 15-minute bars.
    Min15 = 1,
    /// 30-minute bars.
    Min30 = 2,
    /// 60-minute (hourly) bars.
    Hour1 = 3,
    /// Daily bars.
    Daily = 4,
    /// Weekly bars.
    Weekly = 5,
    /// Monthly bars.
    Monthly = 6,
    /// 1-minute bars, "extended" slot (pytdx cat 7).
    Min1Ex = 7,
    /// 1-minute bars (pytdx cat 8).
    Min1 = 8,
    /// Daily bars, alternate slot (pytdx cat 9).
    DailyAlt = 9,
    /// Quarterly bars.
    Quarterly = 10,
    /// Yearly bars.
    Yearly = 11,
}

impl KlineType {
    /// Map a frequency string (e.g. "daily", "5m", "1h") to KlineType.
    pub fn from_frequency(freq: &str) -> Option<Self> {
        match freq {
            "1m" => Some(KlineType::Min1),
            "5m" => Some(KlineType::Min5),
            "15m" => Some(KlineType::Min15),
            "30m" => Some(KlineType::Min30),
            "1h" => Some(KlineType::Hour1),
            "daily" | "day" => Some(KlineType::Daily),
            "week" => Some(KlineType::Weekly),
            "month" => Some(KlineType::Monthly),
            _ => None,
        }
    }

    /// Returns true if this is a minute-level kline (uses different datetime encoding).
    pub fn is_minute(&self) -> bool {
        matches!(
            self,
            KlineType::Min5
                | KlineType::Min15
                | KlineType::Min30
                | KlineType::Hour1
                | KlineType::Min1Ex
                | KlineType::Min1
        )
    }
}

/// A single K-line bar.
#[derive(Debug, Clone)]
pub struct KlineBar {
    /// Bar timestamp: `"YYYY-MM-DD HH:MM"` for minute bars, `"YYYY-MM-DD"`
    /// for daily and above (protocol stores minute bars as a date u16 +
    /// minute-offset u16 and daily bars as a raw date word).
    pub datetime: String,
    /// Open price (元).
    pub open: f64,
    /// High price (元).
    pub high: f64,
    /// Low price (元).
    pub low: f64,
    /// Close price (元).
    pub close: f64,
    /// Volume (shares; note TDX k-lines report 股, not 手).
    pub volume: f64,
    /// Turnover amount (元) — f32 on the wire since the 2026-09 encoding.
    pub amount: f64,
    /// Up-count (index klines only).
    pub up_count: Option<u16>,
    /// Down-count (index klines only).
    pub down_count: Option<u16>,
}

/// A single intraday minute-time point (分时, one per trading minute).
///
/// No OHLC: `price` is the price at that minute's end (cumulative varint
/// delta / 100, unadjusted). Aggregating these into 15m/60m bars yields
/// O=first-minute price / C=last-minute price / H/L=extrema of the minute
/// prices — the H/L understates true intrabar extremes (validated in the
/// leigong task research, data-validation-report-v2.md).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MinuteBar {
    /// Price at minute end (元).
    pub price: f64,
    /// Volume in this minute (手).
    pub vol: i32,
}

/// A single tick-level transaction record (逐笔成交).
///
/// Ported from rustdx v1.7.0 (MIT) `transaction.rs` / `history_transaction.rs`,
/// cross-checked against pytdx and injoyai/tdx (see `docs/injoyai-comparison.md`).
///
/// - `price` is reconstructed from cumulative varint deltas, scaled by the
///   per-security price coefficient (A 股股票 0.01 元, 基金/ETF 0.001 元) —
///   the same coefficient table the quotes parser uses.
/// - `vol` is in 手 (lots of 100 shares).
/// - `num` (成交单数) only exists on the 当日 endpoint; history responses
///   carry no such field and report 0.
/// - `buy_or_sell`: 0 = 买盘, 1 = 卖盘, 2 = 中性/汇总. ⚠️ 2026-09 实测历史
///   逐笔中还会出现 5、8 等值（疑似集合竞价/特殊成交标记），服务器语义
///   未公开——消费方应以 0/1 区分主买卖，其余值单独处理。
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct TransactionBar {
    /// Time "HH:MM" (minute resolution — the protocol carries no seconds).
    pub time: String,
    /// Price (元).
    pub price: f64,
    /// Volume (手).
    pub vol: i32,
    /// 成交单数 (当日逐笔 only; history = 0).
    pub num: i32,
    /// 0=买盘, 1=卖盘, 2=中性盘 (see struct doc for anomalies).
    pub buy_or_sell: i32,
}

/// One call-auction snapshot record (集合竞价, cmd 0x056A).
///
/// Wire semantics cross-checked against injoyai/tdx (MIT) `model_call_auction.go`:
/// during 09:15–09:25 (opening) and 14:57–15:00 (SH closing) the server emits
/// periodic snapshots of the indicative auction.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct CallAuctionBar {
    /// Time "HH:MM:SS" (second field lives in the record's last byte).
    pub time: String,
    /// Indicative matched price (元).
    pub price: f64,
    /// Matched volume at this price (手).
    pub matched: u32,
    /// Unmatched queue volume (手, absolute value).
    pub unmatched: u32,
    /// Side of the unmatched queue: `true` = 买盘排队 (bid surplus),
    /// `false` = 卖盘排队 (ask surplus). The wire value is a signed i32;
    /// negative means sell queue.
    pub unmatched_is_buy: bool,
}

/// Stock info from the stock list API.
#[derive(Debug, Clone)]
pub struct StockInfo {
    /// 6-digit stock code.
    pub code: String,
    /// GBK-decoded display name (e.g. "平安银行").
    pub name: String,
    /// Volume unit (手 multiplier, typically 100 for A-shares).
    pub vol_unit: u16,
    /// Price decimal places (2 for A-shares, 3 for funds).
    pub decimal_point: u8,
    /// Previous close (元).
    pub pre_close: f64,
}

/// A single real-time quote.
#[derive(Debug, Clone)]
pub struct Quote {
    /// Protocol market id (0 = SZ, 1 = SH).
    pub market: u8,
    /// 6-digit stock code.
    pub code: String,
    /// Latest price (元).
    pub price: f64,
    /// Previous close (元).
    pub last_close: f64,
    /// Today's open (元).
    pub open: f64,
    /// Today's high (元).
    pub high: f64,
    /// Today's low (元).
    pub low: f64,
    /// Cumulative volume (股).
    pub volume: i64,
    /// Cumulative turnover (元).
    pub amount: f64,
    /// Level-1 bid price (元).
    pub bid1: f64,
    /// Level-1 ask price (元).
    pub ask1: f64,
    /// Level-1 bid volume (股).
    pub bid_vol1: i64,
    /// Level-1 ask volume (股).
    pub ask_vol1: i64,
    /// Level-2 bid price (元).
    pub bid2: f64,
    /// Level-2 ask price (元).
    pub ask2: f64,
    /// Level-2 bid volume (股).
    pub bid_vol2: i64,
    /// Level-2 ask volume (股).
    pub ask_vol2: i64,
    /// Level-3 bid price (元).
    pub bid3: f64,
    /// Level-3 ask price (元).
    pub ask3: f64,
    /// Level-3 bid volume (股).
    pub bid_vol3: i64,
    /// Level-3 ask volume (股).
    pub ask_vol3: i64,
    /// Level-4 bid price (元).
    pub bid4: f64,
    /// Level-4 ask price (元).
    pub ask4: f64,
    /// Level-4 bid volume (股).
    pub bid_vol4: i64,
    /// Level-4 ask volume (股).
    pub ask_vol4: i64,
    /// Level-5 bid price (元).
    pub bid5: f64,
    /// Level-5 ask price (元).
    pub ask5: f64,
    /// Level-5 bid volume (股).
    pub bid_vol5: i64,
    /// Level-5 ask volume (股).
    pub ask_vol5: i64,
    /// `Some(true)` when this quote was served from the `quotes_history`
    /// fallback cache because live TDX HQ was unreachable. `None` (default)
    /// for fresh real-time quotes. The orchestrator stamps this field;
    /// TDX-protocol parsing always leaves it `None`.
    pub is_stale: Option<bool>,
}

/// Ex-dividend/ex-rights event.
#[derive(Debug, Clone)]
pub struct XdxrEvent {
    /// Event year.
    pub year: i32,
    /// Event month (1-12).
    pub month: i32,
    /// Event day (1-31).
    pub day: i32,
    /// Event category (1 = 除权除息, 2 = 送配股上市, …; the qfq pipeline
    /// keys on category 1).
    pub category: u8,
    /// Cash dividend per 10 shares (分红, 元/10股).
    pub fenhong: Option<f32>,
    /// Rights-issue price (配股价, 元).
    pub peigujia: Option<f32>,
    /// Transfer ratio (送转股, shares per 10 shares).
    pub songzhuangu: Option<f32>,
    /// Rights-issue ratio (配股, shares per 10 shares).
    pub peigu: Option<f32>,
    /// Lock-up release ratio (缩股).
    pub suogu: Option<f32>,
    /// Pre-event float market cap (盘前流通, 万元? — raw wire units).
    pub panqianliutong: Option<f64>,
    /// Post-event float market cap (盘后流通).
    pub panhouliutong: Option<f64>,
    /// Pre-event total shares (前总股本).
    pub qianzongguben: Option<f64>,
    /// Post-event total shares (后总股本).
    pub houzongguben: Option<f64>,
    /// Split factor (分拆, shares per share).
    pub fenshu: Option<f32>,
    /// Warrant exercise price (行权价, 元).
    pub xingquanjia: Option<f32>,
}

/// Financial info for a stock.
///
/// Field names follow the pytdx/rustdx pinyin conventions (e.g.
/// `liutongguben` = 流通股本). Amounts are in the wire's raw units (元 for
/// per-share values, 元 for cash flows and 股 for share counts); the
/// protocol exposes them as raw f64 without unit conversion.
#[derive(Debug, Clone)]
pub struct FinanceInfo {
    /// 6-digit stock code.
    pub code: String,
    /// Float share count (流通股本, 股).
    pub liutongguben: f64,
    /// Province code (registered region).
    pub province: u16,
    /// Industry code (CSRC/TDX taxonomy).
    pub industry: u16,
    /// Last update date (`YYYYMMDD`).
    pub updated_date: u32,
    /// IPO date (`YYYYMMDD`).
    pub ipo_date: u32,
    /// Total share count (总股本, 股).
    pub zongguben: f64,
    /// State-owned shares (国家股, 股).
    pub guojiagu: f64,
    /// Founder/legal-person shares (发起人法人股, 股).
    pub faqirenfarengu: f64,
    /// Legal-person shares (法人股, 股).
    pub farengu: f64,
    /// B shares (B股, 股).
    pub bgu: f64,
    /// H shares (H股, 股).
    pub hgu: f64,
    /// Employee shares (职工股, 股).
    pub zhigonggu: f64,
    /// Total assets (总资产, 元).
    pub zongzichan: f64,
    /// Current assets (流动资产, 元).
    pub liudongzichan: f64,
    /// Fixed assets (固定资产, 元).
    pub gudingzichan: f64,
    /// Intangible assets (无形资产, 元).
    pub wuxingzichan: f64,
    /// Number of shareholders (股东人数).
    pub gudongrenshu: f64,
    /// Current liabilities (流动负债, 元).
    pub liudongfuzhai: f64,
    /// Long-term liabilities (长期负债, 元).
    pub changqifuzhai: f64,
    /// Capital reserve (资本公积金, 元).
    pub zibengongjijin: f64,
    /// Net assets (净资产, 元).
    pub jingzichan: f64,
    /// Main revenue (主营收入, 元).
    pub zhuyingshouru: f64,
    /// Main profit (主营利润, 元).
    pub zhuyinglirun: f64,
    /// Accounts receivable (应收账款, 元).
    pub yingshouzhangkuan: f64,
    /// Operating profit (营业利润, 元).
    pub yingyelirun: f64,
    /// Investment income (投资收益, 元).
    pub touzishouyu: f64,
    /// Operating cash flow (经营现金流, 元).
    pub jingyingxianjinliu: f64,
    /// Total cash flow (总现金流, 元).
    pub zongxianjinliu: f64,
    /// Inventory (存货, 元).
    pub cunhuo: f64,
    /// Total profit (利润总额, 元).
    pub lirunzonghe: f64,
    /// After-tax profit (税后利润, 元).
    pub shuihoulirun: f64,
    /// Net profit (净利润, 元).
    pub jinglirun: f64,
    /// Undistributed profit (未分配利润, 元).
    pub weifenpeilirun: f64,
    /// Net assets per share (每股净资产, 元).
    pub meigujingzichan: f64,
    /// Reserved field 2 (保留; servers observed to send 0).
    pub baoliu2: f64,
}

/// Sector (board / concept / industry) kind.
///
/// TDX block files map cleanly to four logical kinds:
/// - `Concept`: themes like AI 芯片 / 新能源 — sourced from `block_gn.dat`
/// - `Industry`: TDX 行业板块 — sourced from `block.dat`
/// - `Region`: 地域板块 (深圳股 / 上海股 …) — sourced from `block.dat`
/// - `Style`: 风格板块 (ST / 绩优股 / 低价股 …) — sourced from `block_fg.dat`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum SectorKind {
    /// Theme / concept sectors (概念板块) — `block_gn.dat`.
    Concept,
    /// Industry sectors (行业板块) — `block.dat`.
    Industry,
    /// Region sectors (地域板块) — `block.dat`.
    Region,
    /// Style sectors (风格板块: ST / 绩优 / 低价 …) — `block_fg.dat`.
    Style,
}

/// Metadata for a single TDX block file (response of `0x02C5`).
///
/// Each request targets one named `.dat` file (e.g. `block_gn.dat`,
/// `block_fg.dat`); the server responds with a single meta row containing
/// the file's decompressed size and a 32-byte hash used for incremental
/// update detection. The filename is NOT echoed by the server — the caller
/// stamps it from the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockFileMeta {
    /// Filename, ASCII, e.g. `block_gn.dat`. Filled in by the caller —
    /// the TDX server does not echo this field back in the meta response.
    pub filename: String,
    /// Decompressed size in bytes.
    pub size: u32,
    /// 32-byte hash hex string used for incremental update detection.
    /// Matches tdxrs's `BlockInfoMeta::hash` (parser at parsers.rs:943).
    pub hash: String,
}

/// A single parsed sector entry (one block record inside a `.dat` file).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SectorEntry {
    /// Concept / Industry / Region / Style — supplied by the caller.
    pub kind: SectorKind,
    /// TDX block code (typically the same as `name` for concept/industry;
    /// may be empty for some styles).
    pub code: String,
    /// Block display name (GBK-decoded, e.g. "AI芯片" / "银行" / "ST").
    pub name: String,
    /// Member stock codes, 6-digit ASCII without market prefix.
    pub members: Vec<String>,
}

// ============================================================
// F10 Company Info (used by GetCompanyInfoCategory / Content)
// ============================================================

/// One F10 company-info category row (152 bytes each).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompanyInfoCategory {
    /// Section name, GBK-decoded (e.g. "最新提示" / "行业分析").
    pub name: String,
    /// Filename on HQ server, ASCII.
    pub filename: String,
    /// Start offset within the section file.
    pub start: u32,
    /// Content length in bytes.
    pub length: u32,
}

/// One row of `tdxhy.cfg` — a stock's industry classification (行业归属).
///
/// Parsed from the report-file download of `tdxhy.cfg` (see
/// [`crate::report_file`]); wire format cross-checked against injoyai/tdx
/// (MIT) `protocol/model_block.go ParseTdxHy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndustryMapping {
    /// Exchange the code trades on.
    pub market: Market,
    /// 6-digit stock code.
    pub code: String,
    /// TDX new-industry code (`T`-prefixed, e.g. `T0130`).
    pub tdx_hy: String,
    /// Shenwan (申万) industry code (`X`-prefixed, e.g. `X0120`); may carry a
    /// Chinese name on some rows.
    pub sw_hy: String,
}

/// Parse a symbol string into (clean_code, optional_market) pair.
///
/// Supported formats:
///   - "sh000001" or "sz000001" (prefix)
///   - "000001.XSHG" or "000001.XSHE" (ISO 10383 suffix)
///   - "000001" (plain code → market=None)
pub fn parse_symbol(symbol: &str) -> (String, Option<Market>) {
    let s = symbol.trim();
    let lower = s.to_lowercase();

    // sh/sz prefix (e.g. "sh000001")
    if (lower.starts_with("sh") || lower.starts_with("sz")) && s.len() >= 8 {
        let market = if lower.starts_with("sh") {
            Market::SH
        } else {
            Market::SZ
        };
        return (s[2..8].to_string(), Some(market));
    }

    // .XSHG/.XSHE suffix (e.g. "000001.XSHG")
    if let Some(dot_pos) = s.find('.') {
        let code = &s[..dot_pos];
        let suffix = &s[dot_pos + 1..].to_uppercase();
        match suffix.as_str() {
            "XSHG" | "SH" => return (code.to_string(), Some(Market::SH)),
            "XSHE" | "SZ" => return (code.to_string(), Some(Market::SZ)),
            _ => {}
        }
    }

    // Plain code
    (s.to_string(), None)
}

/// Detect market from stock code using prefix rules.
///
/// TDX code allocation:
/// - SH (market=1): 60xxxx (A股), 68xxxx (科创板), 9xxxxx (B股), 5xxxxx (基金/ETF)
/// - SZ (market=0): 000xxx-003xxx (A股), 2xxxxx (B股), 300xxx-301xxx (创业板), 399xxx (深证指数)
///
/// Ambiguity: 000xxx codes exist in both markets — SH for indices (上证指数, 沪深300),
/// SZ for A-shares (平安银行). For ambiguous codes, default to SZ.
/// Use explicit market: "sh000001", "000001.XSHG", or pass market via parse_symbol().
pub fn detect_market(code: &str) -> Market {
    detect_market_opt(code).unwrap_or(Market::SZ)
}

/// Like detect_market but returns None for ambiguous codes.
fn detect_market_opt(code: &str) -> Option<Market> {
    if code.len() < 2 {
        return Some(Market::SZ);
    }

    let prefix2 = &code[0..2];
    let prefix3 = if code.len() >= 3 {
        Some(&code[0..3])
    } else {
        None
    };

    // Unambiguous Shanghai
    match prefix2 {
        "60" | "68" | "90" => return Some(Market::SH), // A股, 科创板, B股
        _ => {}
    }
    // 50xxxx-59xxxx all Shanghai (基金/ETF)
    if prefix2.starts_with('5') {
        return Some(Market::SH);
    }

    // Unambiguous Shenzhen
    match prefix2 {
        "30" => return Some(Market::SZ), // 创业板 300xxx-301xxx
        "20" => return Some(Market::SZ), // B股 200xxx
        _ => {}
    }

    // 399xxx → SZ indices (深证成指 etc.)
    if prefix3 == Some("399") {
        return Some(Market::SZ);
    }

    // 000xxx-003xxx: AMBIGUOUS — could be SH index or SZ A-share
    // Default to SZ, caller should use parse_symbol() for explicit market
    if prefix2 == "00" {
        return None; // ambiguous
    }

    // Fallback
    Some(Market::SZ)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Short codes (< 2 chars) must not panic — they used to fall through
    /// `&code[0..2]` and crash the process when TDX handed back a stub code.
    #[test]
    fn test_detect_market_short_code_no_panic() {
        let r = std::panic::catch_unwind(|| detect_market(""));
        assert!(r.is_ok(), "empty code should not panic");
        assert_eq!(r.unwrap(), Market::SZ);

        let r = std::panic::catch_unwind(|| detect_market("6"));
        assert!(r.is_ok(), "1-char code should not panic");
    }

    /// `detect_market_opt` has a `code.len() < 2` guard; verify it returns Some(SZ).
    #[test]
    fn test_detect_market_opt_short_code() {
        assert_eq!(detect_market_opt(""), Some(Market::SZ));
        assert_eq!(detect_market_opt("6"), Some(Market::SZ));
    }

    /// `parse_symbol` has a `s.len() >= 8` guard before `s[2..8]`. Verify short
    /// symbols don't panic and fall through to the plain-code branch.
    #[test]
    fn test_parse_symbol_short_prefix_no_panic() {
        let r = std::panic::catch_unwind(|| parse_symbol("sh"));
        assert!(r.is_ok(), "short sh prefix should not panic");
        let (code, market) = r.unwrap();
        assert_eq!(code, "sh");
        assert_eq!(market, None);
    }

    /// Normal path still works.
    #[test]
    fn test_detect_market_normal() {
        assert_eq!(detect_market("600000"), Market::SH);
        assert_eq!(detect_market("000001"), Market::SZ); // ambiguous → SZ default
        assert_eq!(detect_market("300750"), Market::SZ);
    }
}
