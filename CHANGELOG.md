# Changelog

本仓库自 liang 主仓库（`liang-server/crates/liang-tdx`）抽仓而来。以下版本
历史把主仓库中 liang-tdx 相关提交按主题归并（原 commit 哈希保留可溯）。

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

[0.1.0]: https://github.com/banshan/liang-tdx/releases/tag/v0.1.0
