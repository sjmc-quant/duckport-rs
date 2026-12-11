# duckport-rs

中文 | [English](README.en.md)

把 DuckDB 包装成一个 **gRPC 数据库服务**，通过 Arrow Flight 协议提供多进程读写能力。

- **读平面**：通过 [`airport-rs`](./crates/airport/README.md) 实现 Airport 协议，DuckDB 客户端可直接 `ATTACH 'grpc://...' AS dp (TYPE AIRPORT)` 并执行任意 SELECT。
- **写平面**：自定义 `duckport.*` 前缀的 Flight DoAction + DoPut，在 DuckDB 单写入模型上提供显式事务、批量 Arrow 追加等能力。

核心动机是让 DuckDB 摆脱"同进程嵌入"的限制，作为轻量级数据服务供上下游多个业务进程共享。

---

## 架构总览

```
┌─────────────────┐        ┌─────────────────┐        ┌────────────────┐
│ binance-ingestor│        │  consumer 客户端 │        │ DuckDB CLI /   │
│ (Python)        │        │  (Python)       │        │ DBeaver 等     │
│  写 + 读         │        │  读             │        │  读 (Airport)   │
└────────┬────────┘        └────────┬────────┘        └────────┬───────┘
         │DoPut/DoAction            │DoGet                     │Airport
         │ (duckport.*)             │(duckport.query)          │ (原生)
         └──────────────┬───────────┴──────────────────────────┘
                        │ Arrow Flight (gRPC)
                        ▼
              ┌──────────────────────────────────────┐
              │        duckport-server (Rust)         │
              │                                       │
              │  ┌────────────────┐  ┌─────────────┐ │
              │  │ DuckportService│  │  Airport    │ │
              │  │  (write plane) │──▶  (read      │ │
              │  │ 拦截 duckport.* │  │  plane)     │ │
              │  └───────┬────────┘  └──────┬──────┘ │
              │          │                  │        │
              │  ┌───────▼──────────────────▼──────┐ │
              │  │   Backend                       │ │
              │  │   ├─ writer (Mutex<Connection>) │ │
              │  │   └─ reader pool (r2d2)         │ │
              │  └───────┬─────────────────────────┘ │
              │          │ duckdb FFI                │
              │          ▼                           │
              │      duckport.db (DuckDB 1.5.6)      │
              └──────────────────────────────────────┘
```

关键设计：

- **单一 DuckDB 实例**：`Backend::open` 打开一次 DB 文件，writer 和 reader 都通过 `try_clone()` 共享同一 `Database` 实例。保证 writer 的 commit 对 reader 立即可见。
- **单写串行化**：writer 连接包在 `tokio::sync::Mutex` 里，所有 write RPC FIFO 执行，符合 DuckDB 单写模型。
- **读并发**：r2d2 连接池，池内连接都是 writer 的 `try_clone`，共享 MVCC 状态。
- **Catalog epoch**：任何写 RPC 后 `bump_catalog_epoch()`，Airport 客户端据此刷新 schema 缓存。
- **系统元数据表**：`duckport-server` 启动时创建并迁移 `data.config_dict` 和 `data.watermark`；ingestor 只负责 upsert 自己业务表对应的 watermark 行。

详见 `extra-enhancement.md` 关于并发模型的决策记录。

---

## 项目结构

```
duckport-rs/
├── Cargo.toml                    # cargo workspace 根
├── crates/
│   ├── airport/                  # airport-rs (vendored fork, Arrow 58)
│   │   ├── src/                  # Airport 协议的通用 server/catalog trait 实现
│   │   └── README.md             # 原库说明
│   ├── duckport-viewer/          # 只读网页查看器（单个二进制，页面和 uPlot 编译进去）
│   └── duckport-server/          # duckport 服务端二进制
│       └── src/
│           ├── main.rs           # 入口：加载 config → 构建 Backend → 启动 tonic
│           ├── config.rs         # 所有 DUCKPORT_* 环境变量解析
│           ├── backend/mod.rs    # DuckDB 连接池 + writer Mutex + catalog epoch
│           ├── airport_adapter/  # airport trait 的 DuckDB 实现
│           │   ├── catalog.rs    # duckdb_schemas() → airport::Catalog
│           │   ├── schema.rs     # duckdb_tables() → airport::Schema
│           │   └── table.rs      # 表扫描 + Arrow IPC 编码
│           └── write_plane/      # 自定义 duckport.* RPC
│               ├── mod.rs        # FlightService 拦截/转发逻辑
│               ├── actions.rs    # DoAction: ping / execute / execute_transaction
│               ├── put.rs        # DoPut:   duckport.append (bulk Arrow)
│               ├── query.rs      # DoGet:   duckport.query (任意只读 SQL)
│               └── proto.rs      # JSON 请求/响应类型
│
├── ingestor/                     # 插件注册表（非 Python 源码）
│   └── registry.json             # 可安装插件列表（名称 → repo URL + exec）
│
├── duckport                      # 服务管理 CLI（安装后可在命令行直接使用）
│
├── install.sh                    # 一键引导脚本（curl | bash）
├── deploy.sh                     # 服务端环境配置（binary + systemd + CLI 注册）
│
├── client/                       # Python 消费者包 duckport-consumer
│   ├── pyproject.toml
│   └── duckport_consumer/
│       ├── client.py             # DuckportConsumer (query/get_market/get_symbol)
│       └── resample.py           # K 线 resample SQL 构造器
│
├── tests/python/                 # 端到端集成测试（跨 Rust 服务 + Python 客户端）
│   ├── test_phase1_airport_read.py
│   ├── test_phase2a_write_plane.py
│   ├── test_phase2b_append.py
│   ├── test_phase4_ingestor.py
│   ├── test_loadhist.py
│   └── test_consumer_read.py
│
├── roadmap.md                    # 阶段进度 + 待办事项
├── deploy.md                     # 生产部署 + 运维手册
├── migration-guide.md            # 从旧版 Python duckport 迁移数据的指南
├── extra-enhancement.md          # 并发模型 D1a/D1b 决策
└── path-b-retention-plan.md      # 归档架构改造方案（路径 B 实施计划）
```

### 插件仓库（独立 git 项目）

数据采集插件以单独仓库维护，通过 `duckport install` 安装：

| 插件 | 仓库 | 说明 |
|------|------|------|
| `binance-ingestor` | [duckport-binance-ingestor](https://github.com/sjmc-quant/duckport-binance-ingestor) | Binance Spot + USDT-Perp K 线采集 |

---

## 核心 Flight RPC 接口

所有接口通过 Arrow Flight 标准 gRPC 暴露，默认端口 `50051`。

### 1. DoAction — 控制/写操作

| Action 类型 | 请求体（JSON） | 响应体（JSON） | 说明 |
|------------|---------------|---------------|------|
| `duckport.ping` | `{}` | `{server, server_version, catalog, duckdb_version}` | 健康 + 版本探测 |
| `duckport.execute` | `{"sql": "..."}` | `{"rows_affected": N}` | 单语句 DDL/DML |
| `duckport.execute_transaction` | `{"statements": ["...", "..."]}` | `{"rows_affected": [N1, N2, ...]}` | 多语句原子执行（BEGIN/COMMIT；失败自动 ROLLBACK） |
| `duckport.watch_watermark` | `{}` | 不结束的流，每条 `{"watermarks": [{table_name, duck_time}, ...]}` | 订阅 `data.watermark`，见下 |

`duckport.watch_watermark` 用来代替轮询水位。连上立即收到当前全部水位，之后任意一张表的 `duck_time` 变化就再收到一次全量；15 秒没有变化时重发一次当前值，客户端据此判断连接还活着。`duck_time` 是 UTC，格式 `2026-01-01T00:05:00.000000`，没有水位时为 `null`。

- 通知在写入事务提交之后发出，收到时对应的数据已经可以查询。
- 流里是当前状态而不是事件队列：读得慢只会拿到最新值，断线重连先拿到当前值，不会漏。
- 不占用读连接；同时最多 256 条订阅流。服务停止时流正常结束。
- 只对本机和内网开放（公网来源只能调用 `duckport.ping`）。

SQL 参数化尚未支持（计划中 Phase 2c），客户端需自行拼接字面量。

### 2. DoPut — 批量 Arrow 追加

- **Descriptor path**：`["duckport.append", <schema>, <table>]`
- **Body**：标准 Arrow IPC 流（首条消息为 schema，后续为 RecordBatch）
- **语义**：整条流在单个 `BEGIN ... COMMIT` 里原子追加；任何错误整体 ROLLBACK
- **响应**：`PutResult.app_metadata` 为 JSON `{schema, table, batches, rows_appended}`

实际大规模数据需客户端分 chunk 调用（参考 `duckport_client.py:bulk_write_kline`，默认 200K 行/块）。

### 3. DoGet — 查询

两种 ticket 格式：

**a. Airport 原生表扫描**（由 airport-rs 处理）

```json
{"schema": "data", "table": "usdt_perp_5m"}
```

DuckDB airport 客户端或 `airport-rs` 客户端库自动使用。

**b. 自定义 `duckport.query`**（消费者场景）

```json
{"type": "duckport.query", "sql": "SELECT ... FROM ..."}
```

仅允许 `SELECT` / `WITH` / `EXPLAIN` 开头的语句，服务端 `query.rs` 做前缀校验。结果以 Arrow IPC 流式返回。

---

## 快速开始

### 一键部署（Linux 服务器）

```bash
curl -fsSL https://raw.githubusercontent.com/sjmc-quant/duckport-rs/main/install.sh | bash
```

`install.sh` 会克隆仓库并执行 `deploy.sh`，完成：下载/编译 binary、写入 `server.env`、注册 systemd unit、安装 `duckport` CLI。

安装完成后通过 CLI 管理服务：

```bash
duckport list                       # 查看可安装的插件
duckport install binance_ingestor   # 安装 Binance 数据插件（交互式）
duckport start                      # 启动 duckport-server
duckport start all                  # 启动 duckport-server + 所有已安装的 ingestor
duckport status                     # 查看服务状态和数据水位
duckport config binance-5m          # 编辑实例配置文件
duckport logs binance-5m            # 实时查看日志
duckport loadhist binance-5m        # 补历史数据
duckport sync --from HOST:PORT       # 追平两边都有、且列结构一致的表的水位
duckport sync --from HOST:PORT --table usdt_perp_1m  # 指定源表；目标没有则建表
duckport retention set usdt_perp_1m 120   # 只保留最近 120 天（需 DUCKPORT_RETENTION_ENABLED=true）
duckport retention status           # 保留策略与最近一次执行结果
sudo duckport doctor                # 只读：对照当前版本的期望状态检查库、系统表和插件版本（--deep 全表查重，--json）
sudo duckport upgrade               # 升级：服务端 → 插件 → 数据对齐（--plan 只看计划，--proxy 走代理）；见 upgrade.md
sudo duckport start viewer          # 启用只读网页查看器（默认 :8816），stop viewer 停用
```

### 网页查看器（duckport-viewer）

`duckport-viewer` 是随服务端一起发布的只读网页，在浏览器里看 `data` 下的表：

- **概览**：各表水位、滞后和状态（与 `duckport status` 同口径），表清单（估计行数、写入插件和版本、周期）。
- **表浏览**：列结构和明细，可按 symbol 和时间区间筛选，导出 CSV。
- **图表**：有 `open/high/low/close` 的表画 K 线和成交量，其他带时间列的表按数值列画折线（最多 3 个 symbol）；周期自动选，拖选放大。

`deploy.sh` 会装好 binary 和服务但不启用，`sudo duckport start viewer` 启用（开机自启），`sudo duckport stop viewer` 停用；`duckport logs viewer` 看日志。

它只调用 `duckport.query`，没有写路径，也没有自由 SQL 输入框：每条查询都由固定模板生成，带时间区间和 LIMIT，同时最多 2 条（给 ingestor 留出读连接），结果缓存 30 秒。大表（估计超过 500 万行）不带 symbol 时明细区间最长 1 天、带 symbol 时最长 31 天；图表最多 5000 个点，超过时自动加大周期。服务端只对公网来源限制查询时长，本机来的查询不受限，这些限额是 viewer 自己的。

配置写在 `server.env` 里（改完 `duckport restart viewer`）：

| 变量 | 默认 | 说明 |
|------|------|------|
| `DUCKPORT_VIEWER_LISTEN` | `0.0.0.0:8816` | 网页监听地址；只给本机用时改成 `127.0.0.1:8816` |
| `DUCKPORT_VIEWER_PASSWORD` | 空 | HTTP Basic 口令（用户名任意）；空表示不设口令 |
| `DUCKPORT_VIEWER_LOG` | `info` | 日志级别（tracing 过滤语法） |
| `DUCKPORT_VIEWER_STATIC_DIR` | 空 | 改前端用：从这个目录读页面文件，不用编译进二进制的那份。生产不要设 |

页面文件在 `crates/duckport-viewer/static/`，编译时打包进二进制：`index.html`、`app.js`（路由、概览、表浏览、图表页的控件）、`charts.js`（K 线和折线的绘制，基于 uPlot）、`app.css`。改前端不必每次重编：

```bash
DUCKPORT_LISTEN_ADDR=127.0.0.1:8815 DUCKPORT_VIEWER_LISTEN=127.0.0.1:18816 \
DUCKPORT_VIEWER_STATIC_DIR=crates/duckport-viewer/static cargo run -p duckport-viewer
```

设了 `DUCKPORT_VIEWER_STATIC_DIR` 后每次请求都从这个目录现读，改完刷新浏览器即可；目录里缺的文件用内置的那份。只放行上面列出的文件。systemd 下 viewer 以临时用户运行、看不到 `/root` 和 `/home`，所以这个目录要放在别处。改好后照常提交，跟下一次发版进二进制。

viewer 按 `DUCKPORT_LISTEN_ADDR` 连本机的服务端（`0.0.0.0` 时连 `127.0.0.1`）。不设口令时，能访问这个端口的人都能看到库里的数据；`server.env` 对本机用户可读，口令也写在里面。`duckport-viewer --version` / `--help` 只打印信息，不会启动服务。

插件的起始日期（实例配置里的 `START_DATE`，没有时取 `data.watermark.start_time`）比 retention 的 cutoff 早得多时，补历史拉进来的大部分数据会被随后的 retention 删掉，而且删除后库文件不会变小。`duckport retention set`、`duckport loadhist`、`duckport config`、`duckport install`、`duckport start` 会在这种情况下提醒（`loadhist` 和 `start` 在终端里还会先确认），`duckport doctor` 显示为 R2 提示。还没被任何实例写过的表（新实例、或实例新加的数据源）在首次启动前就会按该实例的 `START_DATE` 检查。没有设置 `START_DATE` 的实例会从插件自己的默认起点补历史（例如 binance-funding 默认从 2009-01-03 开始），差距无法计算，同样会提醒。判定标准：被删掉的天数超过保留的天数，且至少 30 天；建议把 `START_DATE` 设为 cutoff 前 7 天左右。

### 本地开发

```bash
cargo build --release    # 生成 target/release/duckport-server
```

首次构建约 5 分钟（DuckDB bundled 特性）。

```bash
export DUCKPORT_DB_PATH=./duckport.db
export DUCKPORT_LISTEN_ADDR=0.0.0.0:50051
export RUST_LOG=duckport_server=info,airport=info

./target/release/duckport-server
```

### 健康检查

```python
import pyarrow.flight as flight, json
client = flight.FlightClient("grpc://localhost:50051")
resp = list(client.do_action(flight.Action("duckport.ping", b"")))
print(json.loads(resp[0].body.to_pybytes()))
# {'server': 'duckport', 'server_version': '1.1.0', 'catalog': 'duckport', 'duckdb_version': 'v1.5.6'}
```

### 端到端测试

```bash
cd tests/python
pip install pyarrow pandas
pytest test_phase1_airport_read.py test_phase2a_write_plane.py test_phase2b_append.py -v
```

---

## 配置参数

### 服务端（`duckport-server`）

所有参数通过环境变量传入，全部以 `DUCKPORT_` 为前缀。

| 变量 | 默认 | 说明 |
|------|------|------|
| `DUCKPORT_DB_PATH` | `./duckport.db` | DuckDB 文件路径；`:memory:` 为内存库 |
| `DUCKPORT_LISTEN_ADDR` | `0.0.0.0:50051` | Flight/gRPC 监听地址 |
| `DUCKPORT_ADVERTISED_ADDR` | 空 | FlightEndpoint 对外广播地址；**`LISTEN_ADDR` 使用 `0.0.0.0` 时必须显式设置**，填写客户端可达的具体 IP（如 `10.8.20.101:8815`），否则 Airport 客户端会尝试连接不可路由的 `0.0.0.0` |
| `DUCKPORT_CATALOG_NAME` | `duckport` | Airport 客户端 ATTACH 时看到的 catalog 名 |
| `DUCKPORT_READ_POOL_SIZE` | `4` | 读连接池大小 |
| `DUCKPORT_DUCKDB_THREADS` | `0` (DuckDB 默认) | DuckDB `threads` PRAGMA |
| `DUCKPORT_DUCKDB_MEMORY_LIMIT` | 空 (DuckDB 默认) | DuckDB `memory_limit` PRAGMA，如 `"2GB"` |
| `DUCKPORT_RETENTION_ENABLED` | `false` | 启动按天滚动删除的 retention；保留规则在 `data.retention_policy`（`duckport retention set`） |
| `DUCKPORT_RETENTION_DRY_RUN` | `true` | 只统计、不删除；核对 `duckport retention log` 后改为 `false`。只接受 true/false，空值或拼错时服务端拒绝启动 |
| `DUCKPORT_RETENTION_INTERVAL_SECS` | `3600` | 两次执行的间隔（最小 60） |
| `DUCKPORT_RETENTION_MIN_KEEP_DAYS` | `7` | 保留天数低于该值的策略拒绝执行 |
| `DUCKPORT_RETENTION_BATCH_PAUSE_MS` | `200` | 两批删除之间让出写连接的时间 |
| `DUCKPORT_RETENTION_TABLE` | — | 已废弃（1.1.0），设置后只打印警告 |
| `DUCKPORT_AUTH_TOKENS` | 空 | `name:token` 列表，逗号分隔。空则拒绝全部公网访问。本机不鉴权；未配置令牌时局域网仍可读写 |
| `DUCKPORT_TRUSTED_CIDRS` | 空 | 额外视为局域网的 CIDR，允许写入。不能把地址变成免鉴权的本机 |
| `DUCKPORT_DOGET_MAX_BYTES` | `16777216` | 仅公网 DoGet 的 Arrow 字节上限（16MiB）。`0` 关闭 |
| `DUCKPORT_DOGET_TIMEOUT_SECS` | `10` | 仅公网 DoGet 超时秒数。`0` 关闭。到点后 interrupt 该查询 |
| `DUCKPORT_TLS_CERT` | 空 | PEM 证书路径，须与 `DUCKPORT_TLS_KEY` 成对出现 |
| `DUCKPORT_TLS_KEY` | 空 | PEM 私钥路径 |
| `DUCKPORT_SEED_DEMO` | 未设 | `=1` 时启动后植入 demo schema，便于冒烟测试 |
| `RUST_LOG` | `info` | 标准 tracing filter |

### Ingestor 实例配置

每个实例的配置文件位于 `/opt/duckport/ingestors/<实例名>/config.env`，用 `duckport config <实例名>` 编辑。

| 变量 | 默认 | 说明 |
|------|------|------|
| `KLINE_INTERVAL` | `5m` | 基础 K 线周期 |
| `DATA_SOURCES` | `usdt_perp,usdt_spot` | 启用的市场（逗号分隔） |
| `CONCURRENCY` | `2` | 采集并发数（REST/WS） |
| `START_DATE` | `2021-01-01` | 历史数据起始日期 |
| `PROXY_URL` | *(空)* | HTTP 代理（留空直连） |
| `PARQUET_DIR` | `/data/duckport/pqt` | loadhist Parquet 归档目录（可选覆盖） |
| `RESOURCE_PATH` | `/data/duckport/hist` | 历史数据下载临时目录（可选覆盖） |

> `DUCKPORT_ADDR` 由 ingestor 自动从 `/opt/duckport/server.env` 中的 `DUCKPORT_LISTEN_ADDR` 推导，无需手动配置。`ENABLE_WS` 默认为 `true`（WebSocket 实时推送）。

### Consumer（Python `duckport-consumer`）

构造参数（见 `client/duckport_consumer/client.py`）：

```python
from duckport_consumer import DuckportConsumer
c = DuckportConsumer(
    addr="duckport.prod:50051",
    schema="data",
    kline_interval_minutes=5,
    suffix="_5m",
    # Plan A: pqt_path / redundancy_hours 已弃用（仍仅查 data.kline_* 主表）
)

# interval 是重采样分钟数，必须能整除 60，并且是 kline_interval_minutes 的倍数。
# 不传 asset_class 时，usdt_perp 同时返回 Crypto 与 TradFi。
bars = c.get_market("usdt_perp", interval=60)
crypto = c.get_market("usdt_perp", interval=60, asset_class="crypto")
tradfi = c.get_market("usdt_perp", interval=60, asset_class="tradifi")
# EQUITY 包含 EQUITY、HK_EQUITY、KR_EQUITY、CN_EQUITY。
equities = c.get_market("usdt_perp", interval=60, asset_class="EQUITY")
# 其他值按 underlying_type 精确匹配，例如 COMMODITY、FX、PREMARKET、COIN。
gold = c.get_symbol("usdt_perp", "XAUUSDT", interval=60, asset_class="COMMODITY")
info = c.get_exginfo("usdt_perp", asset_class="tradifi")

# 等 usdt_perp_5m 的水位超过 last；服务端推送，不轮询。超时返回 None。
duck_time = c.wait_duck_time("usdt_perp", after=last, timeout=120)
```

`wait_duck_time(market, after=None, timeout=None)` 等的是 `data.watermark` 里 `{market}{suffix}` 这一行，返回带 UTC 时区的 `duck_time`；`after` 不带时区时按 UTC 处理，不传 `after` 时有水位就立即返回。服务端没有 `duckport.watch_watermark`（版本较早）时自动改为每秒查一次 `data.watermark`。需要同时看多张表时用 `watch_watermark()`，它逐条产出 `{table_name: duck_time}`。

`asset_class` 只对合约市场（`usdt_perp`、`others_perp`）生效，`get_market`、`get_symbol`、`get_exginfo` 共用。`crypto` 对应 `contract_type='PERPETUAL'`，`tradifi` 对应 `TRADIFI_PERPETUAL`。现货见下一段。直接 `query()` 读 `usdt_perp_5m` 或 `usdt_perp_funding` 不会套用该过滤。

合约 K 线表（`usdt_perp_*`、`others_perp_*`）自 binance-ingestor 0.7.0 起每行带 `contract_type` 和 `underlying_type` 两列，`get_market` / `get_symbol` 的 `asset_class` 直接按这两列过滤：已下架的合约也在结果里，同一个 symbol 先后挂过不同合约时（如 ANTUSDT，2024-04 前是 Crypto，2026-11 起是 TradFi）各段归各自的类别，盘前阶段的行是 `PREMARKET`。表上没有这两列时（插件版本更早）退回按 `exginfo` 当前在交易的 symbol 过滤。`get_exginfo` 始终只反映当前在交易的合约。按 `underlying_type` 细分（`PREMARKET`、`COIN`、`EQUITY` 等）时，类型在重采样周期中途变化的那一根 K 线两边都凑不满，不会返回。

现货 K 线表（`usdt_spot_*`）自 binance-ingestor 0.8.0 起每行带 `underlying_type` 一列：币安的代币化证券 bStocks（`AAPLBUSDT`、`QQQBUSDT` 等，2026-06-11 起）是 `BSTOCK`，其余是 `COIN`。`asset_class="crypto"` 只返回 `COIN`，`"tradifi"` 返回非 `COIN` 的行，`"BSTOCK"` 精确匹配；不传时两者都返回。`get_exginfo("usdt_spot", asset_class=...)` 按同样的值过滤当前在交易的交易对。现货表上没有这一列时（插件版本更早）传 `asset_class` 会报错。币安的现货 exchangeInfo 没有这个分类字段，插件按交易分组 `TRD_GRP_261` 和 binance.com 产品列表的 `bStocks` 标签判定，两者都不是文档保证的接口。

---

## 不同数据量级对配置的要求

DuckDB 的查询性能强依赖 **RAM**（用作 buffer pool + 查询中间状态）。数据集超过可用 RAM 时，DuckDB 会 spill to disk，延迟显著上升。下表给出经验值，实际建议基于你的查询模式（单 symbol vs 全市场，时间窗口长度）做 benchmark。

| 数据量级 | 典型场景 | 推荐 CPU/RAM | 服务端配置 |
|---------|---------|--------------|-----------|
| **< 10 GB** | 5m K 线 × 500 symbol × 3 年；POC 阶段 | 2C/4G | `READ_POOL_SIZE=4`, `DUCKDB_THREADS=2`, `DUCKDB_MEMORY_LIMIT=2GB` |
| **10–50 GB** | 5m K 线 × 500 symbol × 10 年；1m K 线 × 500 symbol × 3 年 | 4C/8G | `READ_POOL_SIZE=4`, `DUCKDB_THREADS=4`, `DUCKDB_MEMORY_LIMIT=5GB` |
| **50–200 GB** | 1m K 线 × 1000 symbol × 5 年 | 8C/16G | `READ_POOL_SIZE=6`, `DUCKDB_THREADS=6`, `DUCKDB_MEMORY_LIMIT=10GB` |
| **> 200 GB** | tick 数据 / 多品种合并 | 16C/32G+ | 考虑启用 Parquet overlay（见 `path-b-retention-plan.md`），热数据留 DuckDB，冷数据走 `read_parquet` |

### 2C/2G 低配环境（最低要求）

当前 `deploy.md` 设定的最低硬件是 2C2G，这个配置在下列约束下可用：

- DuckDB 数据 **< 10 GB**
- 查询以 **单 symbol 为主**（row group pruning 高命中率）
- **无** 全市场跨年聚合查询
- `DUCKPORT_DUCKDB_MEMORY_LIMIT=800MB`，`READ_POOL_SIZE=2`，`DUCKDB_THREADS=2`

超过这些约束会触发频繁 spill to disk，P95 延迟从秒级跌到分钟级。此时两条路：升级硬件到 4C/8G，或启用 Parquet overlay 把热数据压到几百 MB 以内。

### 写入性能调优

- DoPut 单次追加 **不要超过 ~500 MB** Arrow IPC 流（服务端全量缓存后写入），超过时分 chunk 调用
- Ingestor 侧典型 chunk 大小：**200,000 行**（经验值，见 `bulk_write_kline`）
- 大量写入后主动发送 `duckport.execute` SQL `CHECKPOINT`，将 WAL 合并到主文件

---

## 接入新的 Ingestor

### 快速方式：通过插件注册表安装

`ingestor/registry.json` 维护了所有已知插件的 repo 地址。新增插件时只需向该文件追加一行，其他用户即可通过 `duckport install` 安装：

```json
{
  "my-ingestor": {
    "repo": "https://github.com/your-org/duckport-my-ingestor",
    "description": "My exchange K-line ingestor",
    "exec": "my-ingestor",
    "default_instance": "my-5m",
    "config": [
      {
        "name": "KLINE_INTERVAL",
        "label": "K 线周期",
        "default": "5m"
      },
      {
        "name": "CONCURRENCY",
        "label": "并发数",
        "default": "2"
      },
      {
        "name": "START_DATE",
        "label": "START_DATE",
        "default": "2021-01-01"
      },
      {
        "name": "PROXY_URL",
        "label": "PROXY_URL",
        "default": "",
        "empty_hint": "留空跳过"
      }
    ]
  }
}
```

```bash
duckport install my_ingestor    # 从 registry 安装，交互式填写配置
```

`config` 数组定义安装时需要交互填写并写入 `config.env` 的变量；`INGESTOR_EXEC` 会根据 `exec` 自动生成，无需放入 `config`。

### 从零构建 Ingestor 插件

基本思路：写一个 Flight client，按以下次序调用 RPC。Python / Rust / Go 的 pyarrow/arrow-flight 库都支持所需操作。

### 步骤 1：初始化 Schema

用 `duckport.execute_transaction` 一次性建表（幂等 DDL）：

```python
import json, pyarrow.flight as flight

client = flight.FlightClient("grpc://localhost:50051")

def execute_transaction(stmts):
    body = json.dumps({"statements": stmts}).encode("utf-8")
    action = flight.Action("duckport.execute_transaction", body)
    return list(client.do_action(action))

execute_transaction([
    "CREATE SCHEMA IF NOT EXISTS metrics",
    """CREATE TABLE IF NOT EXISTS metrics.events (
        ts TIMESTAMP,
        device_id VARCHAR,
        value DOUBLE
    )""",  # 不建 PRIMARY KEY：带索引的表删除后回收不了空间，去重由写入 SQL 负责
    "CREATE TABLE IF NOT EXISTS _staging_events (ts TIMESTAMP, device_id VARCHAR, value DOUBLE)",
])
```

**约定**：

- 业务表放任意非 `main` 的 schema（`main` 被 airport_adapter 屏蔽）
- **staging 表放 `main` schema**（对 Airport 客户端不可见，但 SQL 可访问）——staging 表无 PK，供 DoPut 批量写入
- **业务表不建 `PRIMARY KEY` / `UNIQUE` / 索引**：DuckDB 1.5 不整理带索引的表，删除的行回收不了；联合主键也不会被查询使用。原因和实测数据见 [`ingestor-dev-guide.md` 5.1](./ingestor-dev-guide.md#51-为什么业务表不建主键)
- `CREATE SCHEMA IF NOT EXISTS` 必须和 `CREATE TABLE` 在**同一事务**里，否则下一语句会看不见 schema

### 步骤 2：批量写数据（staging 模式）

解决方案：**DoPut → staging → anti-join 去重后 INSERT**。`lo`、`hi` 是这一批数据的最早、最晚时间，作为常量写进 SQL，让子查询只扫描这段时间：

```python
def merge_sql(lo, hi):
    return (
        "INSERT INTO metrics.events "
        "SELECT s.* FROM (SELECT DISTINCT ON (ts, device_id) * FROM _staging_events) s "
        "ANTI JOIN (SELECT ts, device_id FROM metrics.events "
        f"          WHERE ts BETWEEN TIMESTAMP '{lo}' AND TIMESTAMP '{hi}') t "
        "ON s.ts = t.ts AND s.device_id = t.device_id"
    )
```

```python
import pyarrow as pa

def append_to_staging(schema, table, arrow_table):
    descriptor = flight.FlightDescriptor.for_path("duckport.append", schema, table)
    writer, reader = client.do_put(descriptor, arrow_table.schema)
    writer.write_table(arrow_table)
    writer.done_writing()
    resp = json.loads(bytes(reader.read()))
    writer.close()
    return resp

arrow = pa.Table.from_pylist([
    {"ts": "2026-04-22 10:00:00", "device_id": "dev-1", "value": 1.23},
    {"ts": "2026-04-22 10:00:00", "device_id": "dev-2", "value": 4.56},
])

append_to_staging("main", "_staging_events", arrow)

lo, hi = pc.min(arrow["ts"]).as_py(), pc.max(arrow["ts"]).as_py()   # import pyarrow.compute as pc
execute_transaction([
    merge_sql(lo, hi),
    "TRUNCATE _staging_events",
])
```

**分 chunk 处理大批量**：

```python
CHUNK_SIZE = 200_000
for offset in range(0, len(arrow), CHUNK_SIZE):
    chunk = arrow.slice(offset, CHUNK_SIZE)
    execute_transaction(["TRUNCATE _staging_events"])
    append_to_staging("main", "_staging_events", chunk)
    execute_transaction([
        merge_sql(pc.min(chunk["ts"]).as_py(), pc.max(chunk["ts"]).as_py()),
        "TRUNCATE _staging_events",
    ])
```

### 步骤 3：更新 Watermark（如需要）

推荐在同一事务里更新 watermark，保证数据和游标原子一致：

```python
execute_transaction([
    merge_sql(lo, hi),
    f"INSERT INTO data.watermark (table_name, ingestor, max_lag_seconds, time_column, start_time, duck_time, updated_at) "
    f"VALUES ('metrics.events', '{ingestor_name}', 900, 'event_time', NULL, '{latest_ts}', CURRENT_TIMESTAMP) "
    f"ON CONFLICT (table_name) DO UPDATE SET "
    f"ingestor = excluded.ingestor, max_lag_seconds = excluded.max_lag_seconds, "
    f"duck_time = excluded.duck_time, updated_at = excluded.updated_at",
    "TRUNCATE _staging_events",
])
```

### 步骤 4：错误处理与幂等

- `duckport.execute_transaction` 任一语句失败，整个事务 ROLLBACK；客户端应捕获 `FlightError` 并重试
- DoPut 失败（schema 不匹配、类型错误）不会污染表
- anti-join 去重使得同一批数据重复 DoPut 是**幂等**的，消费侧从 watermark 断点续传不会产生副作用；duckport 只有一个写连接，不会因并发写入产生重复

### 步骤 5（可选）：只读查询

消费侧的读路径通过 `duckport.query` DoGet：

```python
def query(sql):
    ticket_data = json.dumps({"type": "duckport.query", "sql": sql})
    ticket = flight.Ticket(ticket_data.encode("utf-8"))
    reader = client.do_get(ticket)
    return reader.read_all()

tbl = query("SELECT * FROM metrics.events WHERE ts >= '2026-04-22' ORDER BY ts LIMIT 100")
print(tbl.to_pandas())
```

仅支持 `SELECT` / `WITH` / `EXPLAIN`，DDL/DML 必须走 `duckport.execute`。

### 参考实现

- [`duckport-binance-ingestor`](https://github.com/sjmc-quant/duckport-binance-ingestor)：完整的 Python ingestor 实现参考（`duckport_client.py` / `data_jobs.py` / `loadhist.py`）
- `client/duckport_consumer/client.py`：只读消费端
- `tests/python/test_phase4_ingestor.py`：端到端写入测试样板

### 新 ingestor 的项目建议

```
duckport-my-ingestor/           # 仓库名建议以 duckport- 为前缀
├── pyproject.toml              # 依赖 pyarrow>=15, pandas>=2
│                               # [project.scripts] my-ingestor = "my_ingestor.main:main"
│                               #                   loadhist    = "my_ingestor.loadhist:main"（可选）
├── my_ingestor/
│   ├── duckport_client.py      # 封装 Flight client（参考 binance-ingestor）
│   ├── config.py               # 纯 env 驱动配置（读取 INGESTOR_ENV_FILE）
│   ├── data_jobs.py            # 数据源抓取 + 写入循环
│   ├── loadhist.py             # 可选：仅需离线批量回填长历史时提供
│   └── main.py                 # 入口：init_schema → data_jobs
└── config.env.example          # 仅需 5 个变量
```

不同 ingestor 实例共享同一个 `duckport-server`，写入不同 market 表，互不冲突。

完成后将仓库 URL 加入 `ingestor/registry.json` 即可让 `duckport install` 找到它。

---

## 相关文档

| 文档 | 用途 |
|------|------|
| [`roadmap.md`](./roadmap.md) | 阶段进度 + 未完成待办 |
| [`deploy.md`](./deploy.md) | 生产部署、systemd、备份恢复、故障排查 |
| [`ingestor-dev-guide.md`](./ingestor-dev-guide.md) | Ingestor 插件开发规范（参考 binance-ingestor） |
| [`upgrade-1.1.md`](./upgrade-1.1.md) | 升级到 1.1.0：DuckDB 1.5.6、新 retention、业务表去主键迁移 |
| [`migration-guide.md`](./migration-guide.md) | 从旧版 Python duckport 迁移数据 |
| [`extra-enhancement.md`](./extra-enhancement.md) | 并发模型决策（D1a per-table actor vs D1b 单写者） |
| [`path-b-retention-plan.md`](./path-b-retention-plan.md) | Parquet 归档透明化改造方案（大数据量路径） |
| [`crates/airport/README.md`](./crates/airport/README.md) | airport-rs 库本身的使用文档 |

---

## 版本与依赖

- **Rust**：1.85.1+（edition 2021）
- **DuckDB**：1.5.6（crate `duckdb 1.10506.1`，特性 `bundled` 内联编译）
- **Arrow**：58.x（跟随 DuckDB crate 对齐）
- **tonic**：0.14 / **prost**：0.14
- **Python（ingestor + consumer）**：3.10+，`pyarrow >= 15`

DuckDB 版本升级会连锁影响 arrow 大版本（DuckDB 1.5.x → arrow 58）。workspace 里所有 arrow-* crate 都必须保持统一版本。

---

## 许可证

MIT（与 airport-rs 上游一致）。
