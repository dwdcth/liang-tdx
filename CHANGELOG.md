# Changelog

本仓库自 liang 主仓库（`liang-server/crates/liang-tdx`）抽仓而来。以下版本
历史把主仓库中 liang-tdx 相关提交按主题归并（原 commit 哈希保留可溯）。
（English summary per release at the end of each section.）

## [0.4.0] - 2026-11-03

### TdxPersistentClient 长连实时模式（双模式定稿：长连 + 短连 Factory）

- **新模块 `src/persistent.rs`**：TDX 无服务端推送，"实时" = 一条长连接复用
  + 空闲心跳 + 高频轮询（目标 3s 级 vs 短连刷新器 60s）。取舍表见
  `docs/persistent-mode.md`（长连：交互式轮询；短连：批量回补/并行下载）
- **复用而非另起炉灶**：连接获取走 `ConnectProvider` trait，生产实现
  `FactoryConnectProvider` = `TdxClientFactory::connect_fresh` —— 与短连模式
  共享同一份 10min 健康探测缓存 + 30min 服务器黑名单
- **生命周期状态机** `Connected → Down →（episode 重连）→ Degraded`：
  请求失败标记失连 → 有界 episode（默认 2 次指数退避重握手 500ms→8s，
  线程间串行化，退避睡眠不占连接锁）→ 耗尽后降级为按次短连
  （**降级不断服**，冷却 60s）→ 一次成功的短连自动晋升回长连（自愈，
  对应"TDX 恢复自动回归主源"原则）
- **心跳**：后台线程持 `Weak`（全部克隆 drop 即自停），仅当连接存活且空闲
  ≥30s 时发 `get_security_count`（18B 请求/2B 应答）保活；3s 轮询本身高频
  即天然保活，心跳只补空闲场景；心跳失败仅标记失连，重连归 `execute`
- **`execute(closure)`**：全部 `TdxClient::fetch_*` 经由一个闭包入口复用
  （拒绝 25 个转发桩和会绕过重连逻辑的 Deref）；同连严格串行（无 MsgID
  多路复用，维持 injoyai 对比 §5 的取舍）
- **`watch_quotes(symbols, interval, |quotes|) -> WatchHandle`** + 泛型
  `watch`：专用线程高频轮询封装（回调同线程执行；Handle 显式 stop 或 drop
  即停；客户端全部 drop 后 watcher 经 Weak 升级失败自退）
- **新增 `TdxClient::from_stream`**（采用已握手的 TCP 流，测试替身/嵌入用）
- **测试（零网络）**：进程内假 TDX 服务器（127.0.0.1:0，两包握手 + 18B
  计数请求 + 可脚本化杀连接）+ `ScriptedProvider` 可编程 establish 成败 ——
  覆盖单连接复用、失败→episode→重连、耗尽→降级→晋升自愈、冷却跳过
  episode、全断错误路径、空闲心跳触发、watcher tick/stop/Weak 自退，9 个
  新单测 + 2 个纯函数测（backoff 序列 / heartbeat 边界）
- **真实冒烟 `examples/persistent_smoke.rs`**：600519/000001 3s×60s 观察跑
  通——20 tick 精确间隔、`handshakes==1`（连接复用不变量）、0 重连 0 降级
  （盘后口径：轮询稳定 + 复用计数；盘中另可见 3s 间价格变化）
- **liang 侧接线（默认关）**：`[tdx] persistent_mode = true`（env
  `LIANG_TDX_PERSISTENT_MODE`）时行情快照刷新器改用进程级长连取核心指数
  报价；默认 false 行为逐字节不变（改动仅
  `liang-api/src/market_data_snapshot.rs` + liang-core config）

**English**: new `TdxPersistentClient` module adds the long-lived-connection
mode (the "realtime" half of the two-mode design): connection reuse with idle
`get_security_count` heartbeat (30s), bounded reconnect episodes with
exponential backoff, degrade-to-factory-short-connections fallback with
self-healing promotion, and a `watch_quotes` high-frequency poller (3s target)
with stoppable handles. Connection acquisition delegates to the existing
`TdxClientFactory` (shared probe cache + blacklist). Full state machine is
covered by 9 network-free unit tests against an in-process fake TDX server;
`examples/persistent_smoke.rs` validates live (60s × 3s on 600519/000001,
`handshakes == 1`). liang wiring behind `[tdx] persistent_mode` (default off).

## [0.3.1] - 2026-11-03

### zhb.zip 报表族解析层（用户拍板纳入）

- **新模块 `src/reports`**：`zhb.zip` 盘后配置统计总包下载 → 解压 → 全数据集
  解析。下载复用 `fetch_report_file`（0x06B9 分块，A5 修复后单连接 2s /
  1.4MB / 47 条目）；解压新增 `zip` 依赖（锁 6.0.0，`default-features =
  false` 只开 `deflate-flate2` 纯 Rust 后端，不带 aes/bzip2/lzma/zstd）
- **七个数据集**（格式按 2026-11-03 实抓 zhb.zip 字节级核对，语义对照
  injoyai/tdx MIT `model_block/model_stat/model_xgsg/model_spblock.go`）：
  - `tdxzs.cfg`/`tdxzs3.cfg` → `SectorIndexDef`（板块名→880xxx/881xxx
    板块指数 id——`block_*.dat` 缺的名称→id 桥；604+1071 行）
  - `tdxbk.cfg` → `SectorAlias`（概念简称↔全称，block_gn 与 tdxzs 的
    二跳桥；58 行）
  - `tdxstat.cfg` → `StockStat`（个股综合统计 35 列：PE-TTM/静态、股息率、
    连涨跌天数、当日与 5/10/20/60 日、年初至今涨跌幅——injoyai 对腾讯实盘
    核验过的字段同名落地，未核验列留在 `fields`；8107 行全市场）
  - `tdxstat2.cfg` → `StockMoneyFlow`（21 列：今日/昨日成交额(万元)、
    所属板块指数 id、IPO 发行价、52 周高低；8107 行）
  - `xgsg.cfg` → `IpoEntry`（新股申购 18 列，10 行）
  - `spblock.dat` → `SpecialBlock`（专业板块，GBK 文本无 400 成分帽：
    36 板块 / 35362 成分，含中证2000 / 国证2000 / 融资融券 4490 只）
- **API**：`TdxClient::fetch_zhb_reports()` 一步到位；纯函数
  `unpack_zhb` / `parse_zhb_reports` / `parse_zhb_{tdxzs,tdxbk,tdxstat,
  tdxstat2,xgsg,spblock}` 全部 pub（幂等可复用）；类型 serde 可序列化，
  原始 `fields` 列全量保留
- **测试**：每格式 ≥1 个实抓 hex fixture（2026-11-03 抓取内嵌，GBK 原字节）
  + 坏行/空槽防御 + 内存 zip 往返 + 幂等性，9 个新测试
- **example `zhb_reports_smoke`**：全族真实跑通，输出各数据集行数与样例行
- 注：任务原文写 `spblock.cfg`，实抓文件名是 **`spblock.dat`**（以实抓为准）

**English**: new `src/reports` module parses the zhb.zip post-close bundle
(7 datasets: sector index defs, concept aliases, per-stock stats, money-flow,
IPO list, uncapped special blocks) over the existing 0x06B9 download path;
adds the `zip` crate (6.0.0, deflate-flate2 only), `fetch_zhb_reports()` +
pure idempotent parsers, 9 tests with real-captured GBK fixtures, and a live
smoke example. Real 2026-11-03 counts: 604+1071 index defs, 8107 stat rows,
36 special blocks / 35362 members, whole pipeline ≈2s.

## [0.3.0] - 2026-11-03

### pytdx 16 命令矩阵 100% + 协议帧修复 + 开源基建

- **报表文件下载**（`fetch_report_file`，`0x06B9` 分块）：pytdx
  `get_report_file` 的对位命令（第 16/16 个）——HQ 服务器路径（injoyai
  `GetReportFile` 同帧，pytdx 的 calc 服务器变体 `0C 12 34 …` 仅留档不实
  现）；无 meta 预查尺寸，按 0x7530 块循环至短块/空块终止；循环逻辑抽为
  纯函数 `download_report_file`（可单测）；128MB 安全帽
- **全市场行业映射**（`fetch_industry_mapping` → `tdxhy.cfg`）：每只股票
  的通达信行业码（T 前缀）+ 申万行业码（X 前缀），补上功能矩阵中
  "行业逐股映射" 缺口；GBK 解析含短行回退/坏行跳过（对齐 injoyai
  `ParseTdxHy`）
- **🔴 0x06B9 帧布局修复**（波及既有板块文件路径）：文件名槽位 104 →
  **100 字节**（0x6E 长度字段 = 体长 + 2，即 4+4+100=108）。原 104 字节
  版每帧尾部多 4 字节把服务器流解析器打乱——**每条连接只活一个请求**：
  单块下载无恙，多块循环靠"每块失败→换服重连"的隐性抖动存活（板块文件
  生产路径即如此），zhb.zip（49 块）直接烧穿服务器池。修复后实测：
  zhb.zip 1,445,306 字节 / 49 块 / **单连接零断连**；tdxhy.cfg 150,556
  字节 215ms（修复前 793ms，3.7×）。长度声明=体长+2 规则加进 canary 断言
- **实抓 hex 回归资产扩充**（`tests/live_fixtures.rs`，2026-11-03 新代
  服务器 6 组）：日线 600519×6（f32 量额+日期 u16）、批量五档 600519+
  000001（价格系数表+五档簿）、xdxr 600519 全史（37 事件，2002 首次分红
  对）、finance 600519（IPO 20010827、总股本 12.56 亿）、zhb.zip@0 与
  tdxhy.cfg@0 报表块（100 字节槽位回归锁）；断言含经济量级检查（茅台
  价带 1000-2000 元等），防"解析成功但解码成垃圾"的静默回归
- **开源基建三件**：`.github/workflows/ci.yml`（fmt + clippy -D warnings
  + test + rustdoc -D warnings，纯 Rust 零 C 依赖路径，duckdb feature 不
  进 CI）；rustdoc 英文化（lib.rs crate 文档 + 10 模块 `//!` + 全部 pub
  项 /// 英文，143 处补齐）并启用 `#![deny(missing_docs)]`；README 改
  双语（英文在前）
- 测试 87 → 99（+6 report_file 单测 + 6 实抓 fixture）；clippy/fmt/doc
  零告警
- English summary: 16/16 pytdx command coverage (report file via 0x06B9),
  market-wide industry mapping (tdxhy.cfg), a wire fix for the 0x06B9
  filename slot (104→100B; previously one-request-per-connection desync),
  6 live hex fixtures, CI + English rustdoc with deny(missing_docs) +
  bilingual README.

## [0.2.0] - 2026-11-03

### 新增：逐笔成交 / 集合竞价 / 证券总数 / F10 客户端入口

- **逐笔成交**（`transaction` 模块 + `fetch_transaction_data` / `_all` /
  `fetch_history_transaction_data` / `_day`）：当日 `0x0FC5`（5 varints/笔，含
  成交单数）与历史 `0x0FB5`（4 varints/笔）；协议移植自 rustdx v1.7.0（MIT），
  与 pytdx、injoyai/tdx 三方交叉校验；分页从最新向过去数（injoyai 语义），
  全天拼接返回时序升序；价格按证券系数（股票 0.01 / 基金 0.001 元）重建；
  防御性空解析 + 2 个 2026-11-03 实抓 hex 回归 fixture
- **集合竞价**（`fetch_call_auction`，`0x056A`）：移植自 injoyai/tdx（MIT），
  开盘 09:15–09:25 + 沪市收盘竞价逐快照 虚拟成交价/匹配量/未匹配排队方向；
  含其 2026-08-06 的 4 字节有符号未匹配量修复（>32767 手方向翻转），回归
  用例即其实盘场景（*ST大立 002214 涨停一字 109912 手买盘排队）
- **证券总数**（`fetch_security_count`，`0x044E`）：全市场列表翻页的规范
  终止条件（pytdx 同款请求布局）
- **F10 客户端入口**（`fetch_company_info_category` / `_content` / `_info`，
  `0x02CF`/`0x02D0`）：并**修正既有协议原语的两处请求布局错误**（原语此前
  未线上验证过）——目录请求补 market u16+u32 尾（去掉臆造的 category 字节）、
  内容请求补 market/code 并将 start/length 升为 u32；内容响应解析改为 pytdx
  的 12B 头 + u16 长度布局
- 新增 examples：`new_features_smoke`（五组命令实盘冒烟）、`handshake_probe`
  （握手族对照探针）、`fixture_dump`（实盘响应 hex 采集）

### 调研与文档：injoyai/tdx 对比与吸收

- 新增 `docs/injoyai-comparison.md`：MIT 许可核查、握手实测（**单一 0x000D
  连接包在 2026-09 后仍可供数**——打废连接的是旧 tdxpy 握手的后续两包，
  K 线版本标识实为 MsgID 字段且服务器不校验）、27 命令面逐项吸收评估、
  设计借鉴清单、实盘冒烟与 fixture 附录
- README 勘误与卖点更新：服务器数 82→81（protocol.rs 实数）；"唯一支持"
  限定为 Rust 生态（injoyai/tdx 活跃且实测可用）；午休戳修正注明 injoyai
  2025-05 有条件先行版本；特性清单/深度表/模块表补逐笔与竞价；致谢补
  injoyai/tdx
- 测试：70→87 lib tests（+15 protocol/transaction 新测试，含 2 实抓 fixture
  与 injoyai 方向翻转回归）；clippy/fmt 零告警

## [0.1.0] - 2026-11-03

首个独立版本：与 liang 主仓库 `crates/liang-tdx`（commit `ad88fcc`）代码等价，
另加独立 Cargo.toml / 双许可 / 文档。

### 2026-11 协议代际修复与数据定版（本次抽仓基线）

- `50824c7` fix: 修复 2026-09-10 握手变更导致的 K 线端点空体故障 —— 新 2 包
  握手（`0c02`+`0c03`）、K 线版本标识 `0x01007b18`、vol/amount f32 LE、
  quotes 最小载荷防护、追加 43 台 2026 新代服务器（主源复活）
- `5fa8738` feat: TDX 主数据回补工具链 —— xdxr 前复权 800 只（数据定版执行）
- `597e6fb` feat: 按需数据下载（池外股票全窗拉取；`backfill.rs` 从 example 提炼为库模块）
- `5a421cd` fix: TDX 当日午休戳协议层修复 —— 当日 11:30 收盘 bar 被 TDX 盖
  "13:00" 时间戳的伪影，协议层无条件改写为 11:30（实测定案）
- `189a876` refactor: 统一治理 —— `TdxClientFactory`（per-use 新鲜连接 + 健康缓存
  + 过期黑名单）、阻塞超时包裹、分钟口径统一 qfq
- `a60d3b1` feat: 日线深回补 —— 800 只全窗 qfq 日线 + audit 工具 + 增量缺口定论
- `ad88fcc` feat: rustdx 分时协议模块移植 —— 当日/历史分时接口正式化
  （当日分时 2026-09 新格式识别，pytdx 至今误解析；历史分时深度 ≈2000 年）

### 2026-08 可用性治理（tdxrs SmartClient 模式移植）

- `2462acf` feat: fast-fail 连接上限 + 缓存回退
- `d1a4f3a` feat: 动态服务器健康探测 + RTT 排序连接（`health.rs`）
- `47f70fc` fix: 移植 tdxrs smart client 模式 —— 3 次重试 / 服务器黑名单 /
  空响应处理 / 批量韧性
- `7297a19` fix: 板块文件 meta 包 40 字节文件名槽修正
- `7a29da8` / `bc7b809` fix: 板块加载绕开黑名单 + 幻影空记录清理

### 2026-05 ~ 2026-07 奠基

- `396d7cc` feat: 纯 Rust TDX 协议客户端（替代 Python mootdx/tdxpy）
- `69ea73a` fix: quotes 价格系数 / xdxr 零值 / finance baoliu2
- `5e80d9d` feat: 类型化数据库表 + Rust 原生 TDX
- `451cbb9` feat: 板块协议 + 涨停检测
- `19f24cc` fix: 解析循环边界检查 + 截断覆盖测试

### 抽仓新增（2026-11-03）

- 独立 Cargo.toml：workspace 依赖落为具体版本（与 liang Cargo.lock 精确对齐）；
  duckdb 依赖改为可选 feature（默认关，库本体零 C 依赖）
- MIT OR Apache-2.0 双许可、README（协议变更年表 / 深度表 / 快速开始）、
  CHANGELOG、rust-toolchain.toml（1.99.1）

[0.3.0]: https://github.com/dwdcth/liang-tdx/releases/tag/v0.3.0
[0.2.0]: https://github.com/dwdcth/liang-tdx/releases/tag/v0.2.0
[0.1.0]: https://github.com/dwdcth/liang-tdx/releases/tag/v0.1.0
