# injoyai/tdx 对比与吸收记录

- **对象**: <https://github.com/injoyai/tdx>（Go，MIT，794★，push 至 2026-11-03）
- **调研日期**: 2026-11-03（全部实测在本日完成；源码通读 + 线上探针）
- **结论速览**: 同协议族、活跃、值得尊敬的竞品；License=MIT 允许代码级移植（已注明来源）。本次吸收 3 项（集合竞价协议、逐笔分页语义、F10 请求布局修正），纠错我们自己 2 处 README 表述。

---

## 1. License 核查

`LICENSE` = **MIT**（GitHub API `license.spdx_id: MIT`，仓库内标准 MIT 全文）。→ 允许代码级移植，本仓库已在其基础上实现的模块（集合竞价解析）在 doc 注释与致谢节标明来源。

## 2. 握手实测（本次调研的核心新事实）

**injoyai 的连接方式**（`client.go` `DialWith` → `OnConnected`）：

1. 连接后发**一个** `TypeConnect 0x000D` 帧（`model_connect.go`：`0c 02 1893 00 01 0300 0300 0d00 01`——与我们 setup 包 #1 同族，仅 MsgID 更老：0x00931802 vs 我们的 0x00941802）。
2. **不发** `0x0FDB` LOGIN_TWO / tdxlevel 认证——该常量只出现在 `const.go` 注释里引用的他人代码，自家代码路径从未发送。
3. 之后每 30s 发心跳 `0x0004`，所有请求帧 MsgID 用原子自增计数器（1,2,3…），**从不携带 K 线版本标识 0x01007b18/0x01016408**。

**实测**（`examples/handshake_probe.rs`，2026-11-03 晚，2×2 矩阵 × 3 台服务器，见附录 A）：

- **单一 0x000D 包握手（injoyai 方式）在 2026 新代与老代服务器上全部正常供数**——包括只发计数器 MsgID 的 K 线请求；且单连接连发 8 个请求无降级（3 台服务器 24/24 DATA，0 空体）。
- 服务器原样回显请求 MsgID（`18 7b 00` / `01 00 00`），即 **K 线"版本标识"实为 MsgID 字段，当前服务器不校验其取值**。

**对 2026-09-10 断供机理的修正认知**：断供的充要条件不是"缺少新 tdxlevel 认证"，而是**旧 tdxpy 3 包握手的后续两包**（`0c021894…02` 与 `0c03…GBK串`）会把连接打废——只发第 1 包（0x000D）反而没事。我们 11-02 线级矩阵实验的"唯一开关是 setup 握手"结论方向正确，但因果细化为：**去掉旧包 2/3 即可；补 0x0FDB tdxlevel 是与现行官方客户端一致的保守做法**（我们保持 2 包握手不变——已生产验证，且更接近官方客户端行为）。

**与 tdxrs PR#14 的关系**：injoyai 不是 v2 帧族——就是 pytdx 系 TypeConnect 0x000D 家族的最小用法。"另一握手族"的旧判断（功能矩阵调研 §0）作废。

**竞品存活性结论**：injoyai/tdx 的数据通路**在 2026-09-10 之后仍然活着**（本日实测其握手方式可用；其 2026-10-12/13 的提交是修宿主时区 bug，非协议适配——他们在 2026-08-20 至 10-12 之间零提交，协议变更窗口内未动过连接代码，与"单包握手本就可用"自洽）。README 措辞据此限定"唯一支持新协议的 **Rust** 实现"。

## 3. 命令面盘点（它 27 项 vs 我们 15 项）

injoyai 标准行情命令（`protocol/const.go` + model_*.go）：connect/heart/gbbq/count/code/quote/minute/call_auction/minute_trade/history_minute/history_minute_trade/kline + block(0x02C5/0x06B9)/finance/company(0x02CF/0x02D0)，加 exhq 扩展行情独立 11 命令族（client_exhq.go）与报表文件族（zhb.zip/tdxhy/tdxstat/spblock/xgsg）。**逐项评估**：

| 命令族 | 我们（吸收后） | 评估 |
|---|---|---|
| 集合竞价 0x056A | ✅ **本次吸收** | 全对比组独有 → 已移植（§4-A3），实测可用 |
| 逐笔 当日/历史 0x0FC5/0x0FB5 | ✅ 本次补齐 | rustdx 同源移植 + injoyai 交叉校验语义（分页方向/页帽/单位） |
| get_security_count 0x044E | ✅ 本次补齐 | 全市场遍历规范终止条件 |
| F10 目录/内容 | ✅ 本次补 client 入口 | 并据 pytdx/injoyai **修正了我们原请求布局的两处错误**（见 §4-A2） |
| 北交所代码 | ❌ 不吸收 | GetCodeAll 走 zhb.zip 的 tdxbjmore.cfg 绕过 market=2 超时；liang 只做沪深 A 股，暂无需求 |
| exhq 扩展行情（期货/港股，7727 端口） | ❌ 不吸收 | 独立握手+11 命令+市场 schema，≥1-2 周；非目标用户，README roadmap 已明示 out-of-scope |
| zhb.zip 报表族（tdxzs/tdxbk/tdxstat/tdxstat2/xgsg/spblock） | ✅ **v0.3.1 吸收**（`src/reports.rs`，用户 2026-11-03 拍板纳入）：板块指数 id 映射、全市场个股统计/资金流向、IPO 申购、无上限专业板块成分（中证2000 等）；格式按 2026-11-03 实抓 zhb.zip 字节级核对 + injoyai 字段语义（其已核验字段同步落地，未核验字段留在 `fields` 原始列） |
| 心跳保活 | ✅ **v0.4.0 长连模式吸收（改造）**（`src/persistent.rs`）：保活命令不用其 `0x0004` 心跳帧，用真实数据命令 `get_security_count`（18B/2B）；仅空闲触发 | 2026-11-03 双模式定稿：交互轮询走长连（`TdxPersistentClient`），批量回补仍 per-use 短连（Factory）。取舍表见 `docs/persistent-mode.md` |
| 历史分时 0x051D 当日 | — | 双方都绕开：injoyai `GetMinute` 注释"解析好像不对"直接转历史分时；我们做了新格式双路径解析（差异点） |

## 4. 吸收产物（本次实现）

### A1. 逐笔成交（`src/transaction.rs` + `TdxClient::fetch_transaction_*`）

- 协议移植自 **rustdx v1.7.0**（MIT，同源主径），逐字段与 pytdx、injoyai/tdx 三方交叉校验一致：
  - 当日 0x0FC5：`num(u16)` + 每笔 `time(u16)` + **5 varints**（价差/量/单数/方向/保留）；页帽 1800。
  - 历史 0x0FB5：`num(u16)+skip(4)` + 每笔 `time(u16)` + **4 varints**（价差/量/方向/保留，无单数）；页帽 2000。
  - 价格 = 累计差分 × 证券价格系数（股票 0.01 元、基金 0.001 元——injoyai 的 ETF 额外÷10 处理与我们的 quotes 系数表同一事实）。
- **从 injoyai 吸收的语义**（rustdx/pytdx 未写明）：分页 `start` **从最新向过去数**（start=0 = 最新一页）→ `fetch_transaction_all` / `fetch_history_transaction_day` 按页反转后返回时序升序（实测 000001@20261030 全天 4805 笔 09:15→15:30 无缝拼接）。
- 回归资产：2 个 2026-11-03 实抓 hex fixture（附录 B）+ 6 个合成布局/防御测试。

### A2. F10 请求布局修正（`protocol.rs`）

我们原语库的 F10 请求字节**从未线上验证过**，本次对照 pytdx 源码 + injoyai 实现发现两处错误并修正：

- 目录请求 0x02CF：原 `market u8 + code + category u8` → 正确为 **`market u16 + code + 0 u32`**（"category 选择字节"是误读，两参考实现都不发）。
- 内容请求 0x02D0：原 `start u16 + length u16 + filename` → 正确为 **`market u16 + code + 0 u16 + filename 80B + start u32 + length u32 + 0 u32`**；响应解析同步修正为 pytdx 布局（12B 头 + `[10..12]` u16 长度 + GBK 正文）。
- 修正后实测：600036 目录 16 类、`公司概况` 段 9064 字符正文完整解码（附录 B）。

### A3. 集合竞价 0x056A（`protocol.rs` + `TdxClient::fetch_call_auction`）

- 移植自 injoyai `model_call_auction.go`（MIT）：请求 = 12B 头 + market u16 + code + 20B 固定尾（`f4 01`=500 快照上限）；响应 = `num(u16)` + 每行 16B：`time(u16) + price(f32) + matched(u32) + unmatched(i32 有符号) + pad + second`。
- **吸收其 2026-08-06 修复**：未匹配量必须读满 4 字节有符号——只读低 2 字节会在 >32767 手时翻转买卖方向（其注释实盘案例：+109912 低 16 位读成 −21160）。回归测试用其实盘场景移植。
- 实测（附录 B）：600036 当日 211 个快照，窗口 09:15:02–14:59:59（开盘集合竞价 + 沪市收盘集合竞价）。

### A4. 文档纠错（对我们自己的）

- **午休戳修正不是我们独有**：injoyai 2025-05-13 提交"修复盘内下午(13~15点)拉取K线数据的时候,11.30的时间会变成13.00"（`FixKlineTime`），早我们近 6 个月。差异仅在适用范围：其修正仅当"最后一根 bar 落在当日 13:00–15:00"时触发，我们是无条件改写（对历史重放更稳）。README 表述已改为"协议层无条件改写（injoyai 2025-05 起有条件版本）"。
- README 服务器数 82→81（protocol.rs 实数 38+43）；"唯一支持"限定为"唯一支持新协议的 **Rust** 实现"。

## 5. 设计借鉴清单（未吸收但值得留档）

| injoyai 设计 | 我们的现状 | 判断 |
|---|---|---|
| MsgID 多路复用 + 异步 wait 表（一连接并发多请求） | 同步阻塞请求/响应 | 我们的负载是批量回补，同步+per-use 连接已够；不吸收 |
| 服务器列表按运维现实持续修剪（2026-01 去北京失效 IP、2026-02 去无效 IP），全云池零 legacy | 38 legacy + 43 新代全保留 + 健康探测排序 | 保留 legacy 是特性（可达性兜底）且我们有探测治理；不修剪 |
| 其 41 台服务器 IP ⊂ 我们 43 台新代池（严格子集，2024-11 起在用） | — | 佐证"云池 2024-11 即社区已知"，我们的差异化在治理而非清单本身 |
| `GetKlineMinute241Until`：把 9:25 集合竞价从 9:30 分钟 K 剥离成独立 9:30 bar | 无 | 有意思的口径细节；等雷公系统出现对开盘 bar 的口径争议时再评估 |
| kline 分钟量 ÷100（股→手）、可转债例外表 | 我们的 K 线 vol=股（已文档化） | 口径不同非错误；交叉对比时注意（已写入 README 单位注记） |
| 30s 心跳长连接 + 断线重连 redial | ✅ v0.4.0 以改造形式吸收（`src/persistent.rs`：心跳改用 `get_security_count`、仅空闲触发；重连为有界 episode + 降级短连 + 自愈晋升） | MsgID 多路复用仍不吸收（下行）；批量路径维持 per-use 短连 |

## 6. 不吸收项与理由（对外口径）

- **exhq 扩展行情**、**北交所**：见 §3 表。均已留档。（zhb.zip 报表族原列此处，v0.3.1 已吸收为 `src/reports.rs`；心跳长连原列此处，v0.4.0 已以改造形式吸收为 `src/persistent.rs`——心跳命令与重连语义均不同。）
- injoyai 的 `GetMinute`（当日分时 0x051D）自己也标记"解析好像不对"绕道历史分时——我们在此端点有可用的 2026-09 新格式双路径解析，是我们的差异点而非缺口。

---

### A5. 0x06B9 帧长度规则（frame.go `length = len(Data) + 2`）——修复我们自己的块下载帧（2026-11-03 深夜）

实现 report file 时发现 zhb.zip 多块下载必然烧穿服务器池。根因来自对照 injoyai
`frame.go` 的封帧规则：**长度字段 = 数据体长 + 2**，即 `0x6E`(110) 意味着服务器
只读 108 字节体（offset 4 + size 4 + 文件名槽 **100** 字节）。我们的
`build_block_info_request` 自抽仓起就把文件名槽写成 104 字节（注释里"0x6E - 10"
算出了 100 却写了 104）——每帧尾部 4 字节游离字节把服务器流解析器打乱，**每条
连接只能服务一个块请求**：

- 单块下载完全正常（所以 F10/板块 meta 从未暴露）
- 多块循环（板块 .dat、报表文件）一直靠"每块失败→黑名单→换服重连"的隐性抖动
  存活——板块文件生产路径即如此（每块一次重连 + 一条黑名单）
- zhb.zip（49 块）直接把 81 台池烧到 44 台黑名单、连接耗尽报错

修复（104→100）后实测：zhb.zip 1,445,306 字节 / 49 块 / **单连接零断连** 2.0s；
tdxhy.cfg 150,556 字节 215ms（修复前 793ms——隐性重连开销的 3.7×）。帧长
canary 断言已加进 `tests/block_protocol.rs`。

## 附录 A：握手探针原始输出（2026-11-03 19:5x，`examples/handshake_probe.rs`）

```
== 2026-gen-01 (101.33.225.16) ==
  single 0x000D + marker kline       -> DATA (b1cb74000c187b00)  conn_rsp=98B kline_rsp=215B leftover=0B
  single 0x000D + counter kline      -> DATA (b1cb74000c010000)  conn_rsp=98B kline_rsp=215B leftover=0B
  0x000D + tdxlevel + marker         -> DATA (b1cb74000c187b00)  conn_rsp=98B kline_rsp=215B leftover=0B
  0x000D + tdxlevel + counter        -> DATA (b1cb74000c010000)  conn_rsp=98B kline_rsp=215B leftover=0B
  durable single-0x000D x8: 8 data / 0 empty-body
== 2026-gen-38 (49.232.15.141) ==   （同上 4/4 DATA，durable 8 data / 0 empty）
== legacy-sh-z1 (180.153.18.170) == （conn_rsp=114B，其余同上 4/4 DATA，durable 8/0）
```

解读：`kline_rsp=215B` 为 600036 日线 ×10 的 zlib 响应；`b1cb7400` 后 4 字节为服务器回显的请求 MsgID（`0c 18 7b 00` = 0x01007b18 标识；`0c 01 00 00` = 计数器 1）——两种 MsgID 均被接受。

## 附录 B：新功能冒烟（2026-11-03 收盘后，`examples/new_features_smoke.rs`）

| 测试 | 结果 |
|---|---|
| `fetch_security_count` | SH=27642，SZ=24573（含债券/基金等全口径） |
| `fetch_transaction_data` 000001 SZ ×10 | 10 笔，15:18–15:24 盘后定价成交段，价 11.77 元，方向值 5（与 rustdx 注释的 2026-09 异常方向值吻合——实测该值出现在盘后定价/集合竞价时段成交） |
| `fetch_history_transaction_day` 000001 @20261030 | **4805 笔**全天（09:15–15:30，时序升序，2000/页 ×3 页拼接） |
| `fetch_call_auction` 600036 SH | **211 快照**，窗口 09:15:02–14:59:59（开盘+收盘两段竞价）；示例 09:15:02 价 43.16 匹配 379 手、未匹配 1334 手卖盘排队 |
| `fetch_company_info_category` 600036 | 16 类（最新提示/公司概况/财务分析/股东研究…，filename=600036.txt 带字节区间） |
| `fetch_company_info` 公司概况 | 9064 字符 GBK 正文完整解码（表格边框/全角竖线完好） |

## 附录 C：fixture（2026-11-03 实抓，已内嵌 `src/transaction.rs` 测试）

- 当日 000001 ×6：`06009c03991206 01 05 00 …`（15:24 起盘后段，价差分 1177=11.77 元，方向 5）
- 历史 600000 @20261030 ×6：`0600 0ad71f41 9903 aa0f 0a 05 00 …`（15:21 起收盘竞价段，价差分 1002=10.02 元，方向 5）

采集工具：`examples/fixture_dump.rs`（Phase 1 fixture 资产计划的首个专用工具）。
