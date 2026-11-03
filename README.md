# liang-tdx

**A 股通达信（TDX）行情协议的 Rust 客户端** — *A Rust client for the TDX (TongDaXin) HQ market-data protocol for China A-shares.*

> 当前唯一支持 **2026-09-10 之后 TDX 服务端协议** 的开源 **Rust** 实现。
> The only open-source **Rust** implementation that speaks the TDX server protocol
> as changed on 2026-09-10. rustdx / tdxrs / pytdx / mootdx 主干均停留在旧三包握手，
> 对新代服务器的 K 线端点只能收到 2 字节空体。
> （Go 侧 [injoyai/tdx](https://github.com/injoyai/tdx) 亦活跃——实测其单包握手仍可用，见
> `docs/injoyai-comparison.md`；"唯一"限定于 Rust 生态。）

## 为什么存在（协议变更年表）

| 时间 | 事件 |
|---|---|
| 2026-05 | 本 crate 以纯 Rust 重写替代 Python mootdx/tdxpy（旧三包握手时代） |
| 2026-09-10 | **TDX 服务端更换连接握手协议**：老 3 包 tdxpy setup（`0c021893…`/`0c021894…02`/`0c03…GBK串`）被服务器降级为"只回 2 字节空体"——K 线 / quotes 全线拿不到数；同时 K 线请求版本标识换代（`0x01016408` → `0x01007b18`），vol/amount 编码从 `u32 + 对数解码` 变为**裸 f32 LE** |
| 2026-09~10 | rustdx 发版次日即停更；mootdx #157 多人复现"所有节点空数据"；pytdx 无修复。唯一完成新协议逆向的开源实现是 [ShanNing-YU/a-share-tdxdata](https://github.com/ShanNing-YU/a-share-tdxdata)（MIT，Python） |
| 2026-11-02 | 本 crate 完成适配并经**线级矩阵实验**定案（每格独立新连接，排除限流因素）：唯一开关是 setup 握手；换新 2 包握手（`0c02` 13B init + `0c03` 42B tdxlevel 认证）后，老命令族（K 线/quotes/列表/xdxr/finance/分时）原样恢复供数。老代 IP 同样接受新握手——是**协议代**之分，不是服务器新旧之分 |
| 2026-11-03 | 握手族对照探针（`handshake_probe`）细化机理：**单一 `0x000D` 连接包（injoyai/tdx 的方式）即可供数**——打废连接的是旧 tdxpy 3 包握手的后续两包，而非缺少 tdxlevel 认证；K 线"版本标识"实为 MsgID 字段，服务器不校验其取值。本 crate 维持 2 包握手（与现行官方客户端一致、已生产验证）。取证见 `docs/injoyai-comparison.md` §2 |

完整取证链（原始报文级证据、修复 diff 清单、修复后深度复测）见原仓库
`.trellis/tasks/11-02-leigong-trading-system/research/tdx-depth-probe.md`（开源时随 Phase 2 一并整理进 docs/）。

## 特性

- **2026 新协议**：2 包握手（`0c02` + `0c03`）、K 线版本标识 `0x01007b18`、vol/amount f32 LE 解码、zlib 流式大响应
- **81 条服务器**（38 legacy + 43×2026 新代，`HQ_SERVERS` 实数）+ 全池并行握手探测、RTT 排序、黑名单与自愈
- `TdxClient`：阻塞式 TCP 客户端 — K 线（1m/5m/15m/30m/60m/日/周/月，800 根/页 × 25 页翻页）、五档 quotes、股票列表 + **证券总数**（`0x044E`，翻页规范终止条件）、财务、除权除息（xdxr）、板块文件（`block_gn.dat` 等 HQ 格式解析）
- **逐笔成交**（`0x0FC5` 当日 / `0x0FB5` 历史，移植自 rustdx v1.7.0 并与 pytdx/injoyai 三方交叉校验）：tick 级 价格/量/买卖方向，当日 1800/页、历史 2000/页自动拼接，历史深度 ≈2000-06 起
- **集合竞价**（`0x056A`，移植自 injoyai/tdx）：09:15–09:25 开盘竞价 + 沪市收盘竞价逐快照 虚拟成交价/匹配量/未匹配排队（含 >32767 手方向翻转修复）
- **F10 公司资料**（`0x02CF`/`0x02D0`）：目录 + 分段正文（GBK），请求布局与 pytdx/injoyai 对齐
- **分时双格式**（移植自 rustdx v1.7.0，MIT）：当日分时自动识别 2026-09 新格式（pytdx 至今误解析，首价 0.01）+ 老格式回退；历史分时按日取 1m price/vol，**实测深度 ≈2000 年或上市日**——免费渠道里最深的历史分钟数据
- **午休边界伪影修正**：TDX 对当日 11:30 收盘的上午尾 bar 盖 "13:00" 时间戳（300063 实测定案），协议层**无条件**改写为 11:30；A 股分钟序列上 13:00 永远不是合法 bar 收盘时刻（injoyai 2025-05 起有条件版本，我们对其为时序无关的幂等改写）
- `TdxClientFactory`：每次调用全新连接 + 健康探测缓存（10min TTL）+ 独立过期黑名单（30min）——被超时放弃的阻塞任务只能搁浅自己的连接，不会拖死共享客户端
- `TdxServerHealth`：81 条并行握手探测，按 RTT 排序供连接消费
- `backfill` 模块：全窗口单标的取数 + **xdxr 前复权**（`r = (prev_close - fh/10 + pg/10*pgj) / (prev_close * (1 + sz/10 + pg/10))` 连乘，锚定最新价，与 baostock adjustflag=2 口径对齐，输出四舍五入到分，volume 不复权）

## 服务器端数据深度（2026-11 实测，6 只抽样 × 6 粒度）

| 粒度 | 深度 | 最早 bar |
|---|---|---|
| 1m / 1mEx | ~90–100 交易日 | ~2026-06 |
| 5m / 15m / 30m / 60m | **~500 交易日（≈2 年）** | 2024-10 |
| 日线 | 翻页无深度上限问题 | — |
| 历史分时（1m 按日） | **≈2000 年或上市日** | 2000-01 |
| 历史逐笔（0x0FB5 按日） | ≈2000-06 起（rustdx 口径） | 2000-06 |
| 集合竞价（0x056A） | 当日 | — |

K 线 vol 单位 = 股、amount = 元（f32，大额有 ~256 元量化误差）；quotes vol = 手；逐笔 vol = 手。与其他数据源对比时注意单位换算（injoyai 的分钟 K 量额外 ÷100 转手，口径亦不同）。

## 快速开始

```toml
[dependencies]
liang-tdx = "0.1"   # 发布前用 git 依赖：
                    # liang-tdx = { git = "https://github.com/banshan/liang-tdx" }
```

```rust
use liang_tdx::{TdxClient, TdxServerHealth, KlineType, Market};

fn main() -> anyhow::Result<()> {
    // 健康排序连接：默认顺序的前几台服务器在你的网络下可能不可达
    let health = TdxServerHealth::probe_all();
    let mut client = TdxClient::new().with_health(health);
    client.connect()?;

    // 15m K 线（不复权；前复权见 backfill::fetch_symbol_bars）
    let bars = client.fetch_bars(Market::SH, "600519", KlineType::Min15, 0, 800)?;
    println!("got {} bars, first close {}", bars.len(), bars[0].close);

    // 历史分时：按日取 1m price/vol，深至 2000 年
    let minute = client.fetch_history_minute_time_data(Market::SH, "600519", 20260101)?;
    println!("{} minute points", minute.len());

    // 历史逐笔：某交易日全天 tick（价格/量/买卖方向），深至 2000-06
    let ticks = client.fetch_history_transaction_day(Market::SZ, "000001", 20261030)?;
    println!("{} ticks, last {} @ {:.2}", ticks.len(),
        ticks.last().unwrap().time, ticks.last().unwrap().price);
    Ok(())
}
```

### Examples

```bash
cargo run --example smoke_test          # 全链路冒烟：K线/quotes/列表/xdxr/finance/指数
cargo run --example new_features_smoke  # 逐笔/集合竞价/证券总数/F10 冒烟
cargo run --example depth_probe         # 各粒度真实翻页深度探测（36 组合矩阵）
cargo run --example minute_smoke        # 分时双格式 + 历史分时深度
cargo run --example lunch_probe         # 午休边界伪影复现
cargo run --example protocol_probe      # 线级握手矩阵（协议再变更时的取证工具）
cargo run --example handshake_probe     # 握手族对照探针（injoyai 单包 vs 2 包 tdxlevel）
cargo run --example fixture_dump        # 抓实盘响应 hex 作回归 fixture
```

### Backfill example（可选 `duckdb` feature）

`tdx_backfill`（800 只全窗口 qfq 落盘 + audit）依赖 DuckDB，为保持本库默认**零 C 依赖**而放在 feature 后面：

```bash
# 预备：预编译 libduckdb（或改用 bundled feature 自编译）
export DUCKDB_LIB_DIR=/path/to/duckdb        # 含 libduckdb_static.a 或 libduckdb.so
export DUCKDB_INCLUDE_DIR=/path/to/duckdb    # 含 duckdb.h

cargo run --features duckdb --example tdx_backfill -- --help
```

Linux 静态链接 libduckdb 还需要 `-C link-arg=-lstdc++`（原仓库的 `.cargo/config.toml` 已配好，参见 [liang](https://github.com/) `build-optimization` 文档）。

## 模块结构

| 模块 | 职责 |
|---|---|
| `protocol` | 帧编解码、握手、服务器清单（协议唯一事实源） |
| `client` | `TdxClient`：连接 / 重试 / 黑名单 / 全部取数入口 |
| `factory` | `TdxClientFactory`：per-use 新鲜连接 + 健康缓存 |
| `health` | 81 条并行握手探测 + RTT 排序注册表 |
| `minute` | 分时双格式解析（rustdx 移植，含 2 个实抓 hex 回归样本） |
| `transaction` | 逐笔成交 当日/历史（rustdx 移植 + injoyai 语义交叉校验，含 2 个实抓样本） |
| `backfill` | 全窗口取数 + xdxr 前复权（不落库，落库归调用方） |
| `block_file` | 板块 `.dat` 文件解析（概念/行业/风格） |
| `types` | `KlineBar` / `Quote` / `XdxrEvent` / `MinuteBar` / `TransactionBar` / `CallAuctionBar` / 市场识别 |

## 使用守则

- TDX 公共服务器无 SLA、无认证：请自带礼貌限速（本库回补路径 ~10 req/s 自限）
- 长任务务必 per-use 新连接（`TdxClientFactory`），失败换新客户端而不是重试旧连接
- 协议再变更的早期发现：每日 canary 对新旧握手各发 1 个最小请求，空体签名（`20 03`）即告警

## Roadmap

- **Phase 1（私有打磨）**：hex fixture 回归资产固化（分时 ×2、逐笔 ×2 已有，K线/quotes/xdxr 待补）、API 文档（rustdoc）、clippy/fmt CI
- **Phase 2（开源发布）**：docs/ 取证文档整理、crates.io 发布、服务器池社区共建
- 已知不吸收：tdx-api docker 化、tdxrs PR#14 v2 帧（保留为 B 通道档案）、exhq 扩展行情（期货/港股，非目标）、北交所、zhb.zip 报表族（观察名单，详见 `docs/injoyai-comparison.md` §3/§5）

## 致谢

- [rustdx](https://github.com/jackluo2012/rustdx)（MIT，v1.7.0）— 分时协议与逐笔成交模块的移植来源
- [injoyai/tdx](https://github.com/injoyai/tdx)（MIT）— 集合竞价协议移植来源；逐笔分页语义与 F10 请求布局的交叉校验基准（对比记录见 `docs/injoyai-comparison.md`）
- [pytdx](https://github.com/rainx/pytdx) — TDX 协议事实上的社区文档
- [mootdx](https://github.com/mootdx/mootdx) — 服务器清单与云镜像
- [ShanNing-YU/a-share-tdxdata](https://github.com/ShanNing-YU/a-share-tdxdata)（MIT）— 2026-09 新协议逆向与 43 台新代服务器清单

## License

MIT OR Apache-2.0，任选其一。数据版权归各数据源权利人；仅供研究用途，请遵守当地法规。
