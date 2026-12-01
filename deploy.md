# duckport-rs 生产环境部署指南

> DuckDB gRPC 数据库服务 — 通过 Arrow Flight 协议实现多进程读写

---

## 目录

1. [架构概览](#1-架构概览)
2. [环境要求](#2-环境要求)
3. [一键部署](#3-一键部署)
4. [服务端配置](#4-服务端配置)
5. [数据目录规划](#5-数据目录规划)
6. [手动构建与部署](#6-手动构建与部署)
7. [安装 Ingestor 插件](#7-安装-ingestor-插件)
8. [部署 consumer-client](#8-部署-consumer-client)
9. [历史数据导入 (loadhist)](#9-历史数据导入-loadhist)
10. [服务管理 (duckport CLI)](#10-服务管理-duckport-cli)
11. [日志与监控](#11-日志与监控)
12. [备份与恢复](#12-备份与恢复)
13. [升级流程](#13-升级流程)
14. [常见问题排查](#14-常见问题排查)

---

## 1. 架构概览

```
┌──────────────────┐     gRPC :50051      ┌──────────────────────┐
│ binance-ingestor │ ──── DoAction/DoPut ──▶│                      │
│  (Python)        │                       │   duckport-server    │
└──────────────────┘                       │      (Rust)          │
                                           │                      │
┌──────────────────┐     gRPC :50051      │  ┌──────────────┐    │
│ consumer-client  │ ──── DoGet ──────────▶│  │   DuckDB     │    │
│  (Python)        │                       │  │  (embedded)  │    │
└──────────────────┘                       │  └──────────────┘    │
                                           │                      │
┌──────────────────┐     Airport ATTACH    │  read pool (r2d2)   │
│ DuckDB client    │ ──── DoGet ──────────▶│  + single writer    │
│  (Airport ext)   │                       └──────────────────────┘
└──────────────────┘
```

| 组件 | 语言 | 职责 |
|------|------|------|
| **duckport-server** | Rust | 核心数据库服务，管理 DuckDB 实例，提供 Arrow Flight gRPC 接口 |
| **binance-ingestor** | Python | 从 Binance 采集 K 线数据，通过 gRPC 写入 duckport-server |
| **consumer-client** | Python | 消费方查询客户端，封装 DoGet 查询接口 |

---

## 2. 环境要求

### 2.1 服务器

| 项目 | 最低要求 | 推荐 |
|------|---------|------|
| OS | Linux x86_64 / aarch64 | Ubuntu 22.04+ / Debian 12+ |
| CPU | 2 核 | 4 核 |
| 内存 | 2 GB | 8 GB（DuckDB 内存取决于数据量） |
| 磁盘 | 20 GB SSD | 100 GB+ SSD（视历史数据保留周期） |

### 2.2 编译工具链

```bash
# Rust (MSRV 1.85.1)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
rustup default 1.85.1

# 验证
rustc --version   # >= 1.85.1
cargo --version
```

### 2.3 Python 运行时

```bash
# Python >= 3.11 (ingestor)  /  >= 3.10 (consumer-client)
python3 --version

# 推荐使用 uv 管理虚拟环境
pip install uv
```

---

## 3. 一键部署

### 3.1 快速安装

在目标 Linux 服务器上执行：

```bash
curl -fsSL https://raw.githubusercontent.com/sjmc-quant/duckport-rs/main/install.sh | bash
```

脚本自动完成：

1. 克隆仓库：以 root 运行放到 `/opt/duckport/src/duckport-rs`，否则 `$HOME/code/duckport-rs`；已有部署沿用 `/opt/duckport/repo_dir` 记录的位置（可用 `DUCKPORT_INSTALL_DIR` 覆盖）。仓库必须放在所有用户可读的位置：`duckport status / doctor / retention` 要读仓库里的脚本，放在 `/root` 下非 root 用户就用不了
2. 从 GitHub Release 下载预构建的 `duckport-server` binary（MD5 比对，已安装且未变化时跳过）
3. 无 Release 时自动回落到本机 `cargo build --release`
4. 写入 `/opt/duckport/server.env`（已存在时跳过，不会覆盖已有配置）
5. 注册 `duckport-server.service` 和 `duckport-ingestor@.service` (template)
6. 安装 `duckport` 命令行工具到 `/usr/local/bin/duckport`
7. 确保 `uv`（Python 环境管理器）可用

### 3.2 安装后步骤

```bash
# 查看可用插件
duckport list

# 安装数据插件（交互式填写配置）
duckport install binance_ingestor

# 启动 duckport-server
duckport start

# 启动所有服务（server + 所有 ingestor）
duckport start all

# 查看状态
duckport status
```

### 3.3 重新执行安装（升级 / 修复）

```bash
# 升级到最新版本：服务端 → 插件 → 数据对齐（见 upgrade.md）
sudo duckport upgrade --plan
sudo duckport upgrade

# 只重新配置环境（不重启服务）
bash "$(cat /opt/duckport/repo_dir)/deploy.sh"
```

## 6. 手动构建与部署

如不使用 GitHub Release，或需要在本地编译：

### 6.1 Release 编译

```bash
cd duckport-rs
cargo build --release --bin duckport-server
```

产物路径：`target/release/duckport-server`

> **注意**：首次编译会从源码构建 DuckDB 1.5.6（bundled 模式），耗时约 5–10 分钟。

### 6.2 交叉编译（可选）

```bash
cargo install cargo-zigbuild && brew install zig
cargo zigbuild --release --bin duckport-server --target x86_64-unknown-linux-gnu
```

### 6.3 手动部署二进制

```bash
scp target/release/duckport-server user@prod-server:/opt/duckport/bin/
ssh user@prod-server 'chmod +x /opt/duckport/bin/duckport-server'
```

---

## 4. 服务端配置

duckport-server 通过**环境变量**配置，所有变量以 `DUCKPORT_` 为前缀。

### 4.1 环境变量一览

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `DUCKPORT_DB_PATH` | `./duckport.db` | DuckDB 数据库文件路径（`:memory:` 为纯内存模式） |
| `DUCKPORT_LISTEN_ADDR` | `0.0.0.0:50051` | gRPC 监听地址 |
| `DUCKPORT_ADVERTISED_ADDR` | *(空)* | FlightEndpoint 对外广播地址；**`LISTEN_ADDR` 使用 `0.0.0.0` 时必须显式设置**（如 `10.8.20.101:8815`），Airport 客户端扫描表时依赖此地址建立 DoGet 连接 |
| `DUCKPORT_CATALOG_NAME` | `duckport` | Airport catalog 名称（客户端 `ATTACH ... AS <name>` 使用） |
| `DUCKPORT_READ_POOL_SIZE` | `4` | 读连接池大小（最小 1） |
| `DUCKPORT_DUCKDB_THREADS` | `0` | DuckDB 工作线程数（0 = DuckDB 自动检测） |
| `DUCKPORT_DUCKDB_MEMORY_LIMIT` | *(空)* | DuckDB 内存上限（如 `4GB`，空 = 不限制） |
| `DUCKPORT_RETENTION_ENABLED` | `false` | 启动按天滚动删除的 retention（见 [4.3](#43-数据保留retention)）；默认关闭，保留全部数据 |
| `DUCKPORT_RETENTION_DRY_RUN` | `true` | 只统计、不删除；核对日志后改为 `false`。这两个开关只接受 `true`/`false`（或 `1`/`0`、`yes`/`no`、`on`/`off`），空值或拼错时服务端拒绝启动 |
| `DUCKPORT_RETENTION_INTERVAL_SECS` | `3600` | 两次执行的间隔（最小 60） |
| `DUCKPORT_RETENTION_MIN_KEEP_DAYS` | `7` | 保留天数低于该值的策略拒绝执行 |
| `DUCKPORT_RETENTION_BATCH_PAUSE_MS` | `200` | 两批删除之间让出写连接的时间 |
| `DUCKPORT_RETENTION_TABLE` | — | 1.1.0 起废弃，设置后只打印警告 |
| `DUCKPORT_AUTH_TOKENS` | *(空)* | `名字:令牌`，逗号分隔。空则拒绝全部公网访问。本机始终不鉴权；局域网在未配置令牌时仍可读写 |
| `DUCKPORT_TRUSTED_CIDRS` | *(空)* | 额外视为局域网的 CIDR。不能把地址变成免鉴权的本机 |
| `DUCKPORT_DOGET_MAX_BYTES` | `16777216` | 仅公网 DoGet 的 Arrow 字节上限（16MiB）。`0` 表示不限制 |
| `DUCKPORT_DOGET_TIMEOUT_SECS` | `10` | 仅公网 DoGet 的超时秒数。`0` 表示不限制。到点后中断该查询 |
| `DUCKPORT_TLS_CERT` | *(空)* | 服务端 PEM 证书路径。必须与 `DUCKPORT_TLS_KEY` 同时设置 |
| `DUCKPORT_TLS_KEY` | *(空)* | 服务端 PEM 私钥路径 |
| `RUST_LOG` | `info` | 日志级别（`debug`, `info`, `warn`, `error`） |

来源地址分三区，按 TCP 对端判断，不看 `X-Forwarded-For`：

- **本机**（`127.0.0.0/8`、`::1`）不鉴权，读写都不限制 DoGet。
- **局域网**（RFC1918、IPv6 `fc00::/7`，以及 `DUCKPORT_TRUSTED_CIDRS`）可以写入。配置了令牌时必须带 `Authorization: Bearer`。DoGet 不限制。
- **公网**（其余地址，含 CGNAT）在 `DUCKPORT_AUTH_TOKENS` 为空时全部拒绝。配置令牌后只能读，写入直接拒绝，DoGet 受字节和超时上限约束。

客户端用 `DUCKPORT_TOKEN` 或连接参数带令牌。地址写成 `grpc+tls://host:port` 时走 TLS。只配置令牌、不配置 TLS 时，服务启动会告警。

### 4.2 生产环境推荐配置

创建 `/opt/duckport/server.env`：

```bash
DUCKPORT_DB_PATH=/data/duckport/duckport.db
DUCKPORT_LISTEN_ADDR=0.0.0.0:50051
DUCKPORT_CATALOG_NAME=duckport
DUCKPORT_READ_POOL_SIZE=4
DUCKPORT_DUCKDB_THREADS=0
DUCKPORT_DUCKDB_MEMORY_LIMIT=4GB
# 数据保留：默认关闭。开启后先 dry-run，核对 duckport retention log 再改为 false
DUCKPORT_RETENTION_ENABLED=false
DUCKPORT_RETENTION_DRY_RUN=true
RUST_LOG=info
```

> **选型建议**：
> - `READ_POOL_SIZE` 设为 CPU 核数的 50–100%，一般 2–8 足够
> - `DUCKDB_MEMORY_LIMIT` 设为物理内存的 50–70%，避免 OOM
> - 数据库文件应放在 SSD 上，避免 NFS/网络文件系统

### 4.3 数据保留（retention）

只需要近期数据的机器（例如策略实盘机）可以开启 retention，按表保留最近 N 天。每次执行对每张表：

1. 跳过带 `PRIMARY KEY` / `UNIQUE` / 索引的表（DuckDB 1.5 回收不了它们删除的行，先按 [`upgrade-1.1.md`](./upgrade-1.1.md) 迁移）；
2. 截止日 = `least(duck_time, now())` 当天 − 保留天数（`duck_time`、时间列取自 `data.watermark`）；
3. 按天分批 DELETE，每批单独提交，批间让出写连接；可选先归档为 parquet 并核对行数；
4. CHECKPOINT，记录前后的空闲块数，写入 `data.retention_log`。

```bash
# 1. server.env：DUCKPORT_RETENTION_ENABLED=true（DRY_RUN 默认 true），然后
sudo duckport restart server
# 2. 设置保留天数（--archive-dir DIR 可先归档再删除）
duckport retention set usdt_perp_1m 120
duckport retention set usdt_spot_1m 120
# 3. 立即 dry-run，核对截止日和预计删除行数
duckport retention dry-run
duckport retention log
# 4. 确认无误后 server.env 改 DUCKPORT_RETENTION_DRY_RUN=false 并重启
```

| `retention_log.status` | 含义 |
|------|------|
| `ok` | 已删除；删除量达到一个行组（约 12.3 万行）时，空闲块确有增加 |
| `ok_pending_reclaim` | 已删除，但 CHECKPOINT 时有其他事务在跑，空间要等下一次 CHECKPOINT 回收 |
| `ok_nothing_to_do` | 没有早于截止日的数据 |
| `dry_run` | 只统计，`rows_deleted` 为预计删除行数 |
| `skipped_has_index` | 表带主键/唯一约束/索引，未处理 |
| `skipped_keep_days_below_min` | 保留天数低于 `DUCKPORT_RETENTION_MIN_KEEP_DAYS` |
| `skipped_no_watermark` / `skipped_no_duck_time` / `skipped_missing_table` | watermark 缺行、还没有数据、表不存在 |
| `error` | 出错，`error` 列为原因；其他表不受影响 |

> DuckDB 删除后不会缩小库文件，释放的块留给后续写入复用。需要真正缩小文件时，停服后用 `COPY FROM DATABASE` 复制到新文件再替换（见 `upgrade-1.1.md`）。

---

## 5. 数据目录规划

```
/data/duckport/
├── duckport.db              # DuckDB 主数据库文件
├── duckport.db.wal          # DuckDB WAL 日志（自动生成）
└── pqt/                     # Parquet 归档目录
    ├── usdt_perp_5m/        # USDT 永续合约 5 分钟 K 线
    │   ├── usdt_perp_2026-01.parquet
    │   └── usdt_perp_2026-02.parquet
    └── usdt_spot_5m/        # USDT 现货 5 分钟 K 线
        └── ...

/data/duckport/hist/         # loadhist 历史数据下载临时目录
```

创建目录：

```bash
sudo mkdir -p /data/duckport/pqt
sudo mkdir -p /data/duckport/hist
sudo chown -R duckport:duckport /data/duckport
```

> **重要**：`PARQUET_DIR` 供 loadhist 使用。retention 的归档目录由每条策略的 `archive_dir` 单独指定（按天写 `<archive_dir>/<表名>/<表名>_<日期>.parquet`），不要指向 `PARQUET_DIR`，避免与 loadhist 的文件混在一起。

---

## 6. 部署 duckport-server

### 6.1 手动启动（调试用）

```bash
export DUCKPORT_DB_PATH=/data/duckport/duckport.db
export DUCKPORT_LISTEN_ADDR=0.0.0.0:50051
export DUCKPORT_READ_POOL_SIZE=4
export DUCKPORT_DUCKDB_MEMORY_LIMIT=4GB
export RUST_LOG=info

/opt/duckport/bin/duckport-server
```

启动成功日志：

```
INFO duckport starting db_path="/data/duckport/duckport.db" listen=0.0.0.0:50051 catalog="duckport" read_pool_size=4
INFO duckport Flight service ready (airport read plane + duckport.* write plane) advertised="0.0.0.0:50051"
```

### 6.2 验证连通性

```bash
# 使用 grpcurl 检查 Flight 服务
grpcurl -plaintext localhost:50051 list

# 或使用 Python 快速验证
python3 -c "
import pyarrow.flight as flight
client = flight.connect('grpc://localhost:50051')
for action in client.list_actions():
    print(action.type)
"
```

---

## 7. 安装 Ingestor 插件

### 7.1 通过 duckport CLI 安装（推荐）

```bash
# 查看注册表中的可用插件
duckport list

# 安装（交互式，输入实例名、周期、数据源等）
duckport install binance_ingestor
```

`install` 会自动：
- 创建实例目录 `/opt/duckport/ingestors/<实例名>/`
- 创建 Python venv（优先检测本地源码目录，否则从 git 安装）
- 写入 `config.env`
- Enable systemd `duckport-ingestor@<实例名>` unit

### 7.2 实例配置

安装完成后用 `duckport config <实例名>` 编辑配置，或直接修改：

```
/opt/duckport/ingestors/<实例名>/config.env
```

配置项（仅 5 个环境变量）：

```bash
KLINE_INTERVAL=5m              # K 线周期
DATA_SOURCES=usdt_perp,usdt_spot  # 启用的市场
CONCURRENCY=2                  # 采集并发数
START_DATE=2021-01-01          # 历史数据起始日期
PROXY_URL=                     # HTTP 代理（留空直连）
```

> `DUCKPORT_ADDR` 由 ingestor 自动从 `server.env` 推导，`ENABLE_WS` 默认为 `true`（WebSocket 推送模式）。

### 7.3 启动顺序

1. `duckport start server` — 先启动 duckport-server
2. `duckport start <实例名>` — 再启动 ingestor

ingestor 启动后自动执行 `init_schema`（建表）和 `init_history_data`（从水位线补齐缺失 K 线），然后进入周期采集循环。

---

## 8. 部署 consumer-client

### 8.1 安装

```bash
cd duckport-rs/client

uv venv --python 3.10 .venv
source .venv/bin/activate
uv pip install -e .
```

### 8.2 使用方式

```python
from duckport_consumer import DuckportConsumer

consumer = DuckportConsumer(
    addr="localhost:50051",
    schema="data",
    kline_interval_minutes=5,
    suffix="_5m",
)

# interval 是重采样分钟数。不传 asset_class 时同时返回 Crypto 与 TradFi。
table = consumer.get_market("usdt_perp", interval=60)
df = table.to_pandas()

# 只查 Crypto 永续、全部 TradFi、股票（含港股/韩股/A股）或商品。
consumer.get_market("usdt_perp", interval=60, asset_class="crypto")
consumer.get_market("usdt_perp", interval=60, asset_class="tradifi")
consumer.get_market("usdt_perp", interval=60, asset_class="EQUITY")
consumer.get_symbol("usdt_perp", "XAUUSDT", interval=60, asset_class="COMMODITY")
consumer.get_exginfo("usdt_perp", asset_class="tradifi")

# 执行自定义 SQL。这条不套用 asset_class。
table = consumer.query("SELECT * FROM data.usdt_perp_5m WHERE symbol = 'BTCUSDT' ORDER BY open_time DESC LIMIT 100")

# 获取最新水位线
duck_time = consumer.read_duck_time("usdt_perp")
```

`asset_class` 只用于合约市场（`usdt_perp`、`others_perp`）。`crypto` 对应 `contract_type='PERPETUAL'`，`tradifi` 对应 `TRADIFI_PERPETUAL`。`EQUITY` 展开为 `EQUITY`、`HK_EQUITY`、`KR_EQUITY`、`CN_EQUITY`；`COMMODITY`、`FX`、`PREMARKET`、`COIN` 等按 `underlying_type` 精确匹配。现货见下一段。

合约 K 线表（`usdt_perp_*`、`others_perp_*`）自 binance-ingestor 0.7.0 起每行带 `contract_type` 和 `underlying_type` 两列，`get_market` / `get_symbol` 的 `asset_class` 直接按这两列过滤：已下架的合约也在结果里，同一个 symbol 先后挂过不同合约时（如 ANTUSDT，2024-04 前是 Crypto，2026-11 起是 TradFi）各段归各自的类别，盘前阶段的行是 `PREMARKET`。表上没有这两列时（插件版本更早）退回按 `exginfo` 当前在交易的 symbol 过滤。`get_exginfo` 始终只反映当前在交易的合约。按 `underlying_type` 细分（`PREMARKET`、`COIN`、`EQUITY` 等）时，类型在重采样周期中途变化的那一根 K 线两边都凑不满，不会返回。

现货 K 线表（`usdt_spot_*`）自 binance-ingestor 0.8.0 起每行带 `underlying_type` 一列：币安的代币化证券 bStocks（`AAPLBUSDT`、`QQQBUSDT` 等）是 `BSTOCK`，其余是 `COIN`。`asset_class="crypto"` 只返回 `COIN`，`"tradifi"` 返回非 `COIN` 的行，`"BSTOCK"` 精确匹配；不传时两者都返回。表上没有这一列时（插件版本更早）传 `asset_class` 会报错。

### 8.3 Airport 扩展直连（可选）

DuckDB 客户端安装 Airport 扩展后可直接查询：

```sql
INSTALL airport FROM community;
LOAD airport;

ATTACH 'grpc://prod-server:50051' AS dp (TYPE AIRPORT);
SELECT * FROM dp.data.usdt_perp_5m WHERE symbol = 'BTCUSDT' LIMIT 10;
```

---

## 9. 历史数据导入 (loadhist)

首次部署或需要重建历史数据时执行。

> **⚠️ 互斥约束**：loadhist 和 binance-ingestor **不可同时运行**。两者共享同一组 staging 表（如 `_staging_usdt_perp_5m`），并发执行会因三步非原子 RPC 序列（TRUNCATE → DoPut → INSERT INTO target）交叉调度而导致数据丢失。必须先停止 ingestor，完成 loadhist 后再启动。

### 9.1 配置

确保 `config.env` 中包含以下额外配置：

```bash
# 历史数据下载临时目录
RESOURCE_PATH=/data/duckport/hist
```

### 9.2 执行

```bash
# 使用 duckport CLI（自动停止 → loadhist → 恢复）
duckport loadhist binance-5m

# 或手动执行
sudo systemctl stop duckport-ingestor@binance-5m
INGESTOR_ENV_FILE=/opt/duckport/ingestors/binance-5m/config.env \
  /opt/duckport/ingestors/binance-5m/.venv/bin/loadhist
# loadhist 完成后确认数据无误，再手动启动
duckport start binance-5m
```

### 9.3 执行流程

1. **Step 0** — 通过 RPC 在 duckport-rs 上初始化 schema 和表
2. **Step 1** — 从 Binance 公开数据集下载 zip 文件并转换为 Parquet
3. **Step 2** — DuckDB 内存模式分析本地 Parquet 并清理异常数据
4. **Step 3** — 读取 Parquet → Arrow → `bulk_write_kline()` 分块写入 duckport-rs

> **耗时**：取决于历史数据量和网络带宽，首次全量导入可能需要数小时。
> `bulk_write_kline` 按 200K 行分块写入，支持中断后幂等重跑（anti-join 去重）。

---

## 10. 服务管理 (duckport CLI)

`deploy.sh` 安装完成后，所有服务管理通过 `duckport` CLI 完成。

### 10.1 常用命令

```bash
duckport status                  # 服务总览 + 各实例数据水位
duckport start                   # 启动 duckport-server
duckport start all               # 启动所有（server 优先，pause 2s 后启动 ingestors）
duckport stop                    # 停止所有（先停 ingestors，再停 server）
duckport restart                 # 重启所有
duckport start binance-5m        # 启动单个实例
duckport stop  server            # 仅停止 duckport-server
duckport logs  binance-5m        # 实时日志（journalctl -f）
duckport logs  server            # server 日志
duckport logs  all               # 所有服务合并日志
```

### 10.2 插件管理

```bash
duckport list                    # 查看注册表中的可用插件
duckport install binance_ingestor # 安装插件（交互式）
duckport config  binance-5m      # 编辑实例 config.env
duckport rm      binance-5m      # 删除实例（stop + disable + rm -rf）
```

### 10.3 systemd unit 结构

`deploy.sh` 自动注册的 unit 文件：

| 文件 | 说明 |
|------|------|
| `duckport-server.service` | duckport-rs gRPC 服务（固定） |
| `duckport-ingestor@.service` | 实例模板，`%i` = 实例名 |

template unit 的 `ExecStart` 调用 `/opt/duckport/bin/ingestor-run %i`，后者读取实例目录下的 `config.env` 并启动对应 venv 里的可执行文件，因此新插件无需额外创建 systemd 文件。

---

## 11. 日志与监控

### 11.1 日志配置

**duckport-server** 使用 `tracing-subscriber`，通过 `RUST_LOG` 环境变量控制：

```bash
# 仅看 duckport 相关日志
RUST_LOG=duckport_server=info

# 包含 airport 库日志
RUST_LOG=info,airport=debug

# 调试模式
RUST_LOG=debug
```

**binance-ingestor** 使用 Python `logging`，输出到 stdout/stderr。

### 11.2 健康检查

```bash
# Python 脚本检查
python3 -c "
import pyarrow.flight as flight
import json, sys
client = flight.connect('grpc://localhost:50051')
result = list(client.do_action(flight.Action('duckport.ping', b'{}')))
info = json.loads(result[0].body.to_pybytes())
print(f'server={info[\"server\"]}, duckdb={info[\"duckdb_version\"]}')
sys.exit(0)
" || echo "HEALTH CHECK FAILED"
```

可将以上脚本配置为 cron 或监控探针。

### 11.3 关键指标观测点

当前版本尚未内置 Prometheus 端点（Phase 3 计划中），但可通过以下方式间接监控：

| 指标 | 观测方式 |
|------|---------|
| 进程存活 | systemd watchdog / `pgrep duckport-server` |
| 端口可达 | `nc -z localhost 50051` |
| 数据新鲜度 | 查询 `config_dict` 中的 `duck_time`，与当前时间比较 |
| 磁盘使用 | `du -sh /data/duckport/` |
| DuckDB 文件大小 | `ls -lh /data/duckport/duckport.db` |

### 11.4 水位线监控脚本

```bash
#!/bin/bash
# check_freshness.sh — 检查数据新鲜度
python3 -c "
from duckport_consumer import DuckportConsumer
from datetime import datetime, timezone, timedelta

c = DuckportConsumer(addr='localhost:50051', schema='data')
for market in ['usdt_perp', 'usdt_spot']:
    dt = c.read_duck_time(market)
    if dt is None:
        print(f'WARN: {market} duck_time is None')
        continue
    age = datetime.now(timezone.utc) - dt
    status = 'OK' if age < timedelta(minutes=10) else 'STALE'
    print(f'{status}: {market} duck_time={dt}, age={age}')
"
```

---

## 12. 备份与恢复

### 12.1 数据备份策略

| 数据 | 备份方式 | 频率 |
|------|---------|------|
| `duckport.db` | 文件级快照（cp / LVM snapshot / ZFS snapshot） | 每日 |
| `pqt/` Parquet 文件 | rsync / 对象存储同步 | 每日增量 |
| `config.env` 等配置 | 纳入版本控制 | 每次变更 |

### 12.2 备份脚本

```bash
#!/bin/bash
# backup_duckport.sh
BACKUP_DIR=/backup/duckport/$(date +%Y%m%d)
mkdir -p "$BACKUP_DIR"

# 停止 ingestor 避免写入冲突
sudo systemctl stop binance-ingestor

# DuckDB checkpoint（flush WAL）
python3 -c "
import pyarrow.flight as flight
client = flight.connect('grpc://localhost:50051')
client.do_action(flight.Action('duckport.execute', b'{\"sql\": \"CHECKPOINT\"}'))
print('checkpoint done')
"

# 复制数据库文件
cp /data/duckport/duckport.db "$BACKUP_DIR/"

# 同步 Parquet 归档
rsync -av /data/duckport/pqt/ "$BACKUP_DIR/pqt/"

# 恢复 ingestor
sudo systemctl start binance-ingestor

echo "Backup completed: $BACKUP_DIR"
```

### 12.3 恢复流程

```bash
# 1. 停止所有服务
sudo systemctl stop binance-ingestor duckport-server

# 2. 替换数据库文件
cp /backup/duckport/20260422/duckport.db /data/duckport/duckport.db
rsync -av /backup/duckport/20260422/pqt/ /data/duckport/pqt/

# 3. 删除 WAL（如有残留）
rm -f /data/duckport/duckport.db.wal

# 4. 重启服务
sudo systemctl start duckport-server
sleep 3
sudo systemctl start binance-ingestor
```

---

## 13. 升级流程

### 13.1 一键升级

```bash
sudo duckport upgrade --plan [--proxy http://localhost:1082]   # 只看计划
sudo duckport upgrade [--proxy http://localhost:1082]          # 执行
```

依次升级服务端（`git pull` + `deploy.sh`，版本变了才重启）、插件（每个实例重装，版本变了才重启）、数据（与当前版本的期望状态对齐，需要停写时先备份）。可以重复执行。详见 [`upgrade.md`](./upgrade.md)。

`deploy.sh` 对 binary 做 MD5 比对，相同则跳过替换；`server.env` 已存在时也跳过，不覆盖用户自定义配置。

### 13.2 仅更新 duckport-server binary

```bash
# 手动下载最新 Release 并替换（deploy.sh 会自动做，也可手动）
duckport stop
curl -fsSL <release-url> -o /opt/duckport/bin/duckport-server
chmod +x /opt/duckport/bin/duckport-server
duckport start
```

### 13.3 更新 Ingestor 插件

```bash
duckport update binance-5m
```

`duckport update` 自动判断安装模式：
- **本地 checkout**（同级目录存在 `duckport-binance-ingestor/`）：执行 `git pull` 后重新 editable 安装
- **GitHub 模式**（从 registry 中的 repo URL 安装）：执行 `uv pip install --reinstall git+<url>`

安装完成后不会自动重启（`duckport upgrade` 会在版本变化时自动重启），确认更新无误后手动执行：

```bash
duckport restart binance-5m
```

> **注意**：DuckDB 版本已锁定为 1.5.6（Rust crate `=1.10506.1`，Python `duckdb==1.5.6`）。升级 DuckDB 版本需同步更新 `Cargo.toml` 并重新编译，且需评估数据库文件兼容性。

---

## 14. 常见问题排查

### Q1: ingestor 启动失败 "Cannot reach duckport-rs"

```
ERROR Cannot reach duckport-rs at localhost:50051: ...
```

**原因**：duckport-server 未启动或地址配置错误。
**解决**：确认 server 已运行 → 检查 `DUCKPORT_ADDR` → 检查防火墙端口 50051。

### Q2: "append rolled back: Invalid column type Null"

```
append rolled back: append_record_batch #0: Invalid column type Null, name: Field { "contract_type": nullable Null }
```

**原因**：Pandas DataFrame 中某列全为 None，Arrow 推断为 Null 类型，与 DuckDB 目标表的 VARCHAR 不兼容。
**解决**：在写入前对可能全 None 的列做显式类型转换：

```python
for col in ['contract_type', 'margin_asset']:
    if col in df.columns:
        df[col] = df[col].astype(str).replace('None', '')
```

### Q3: "Expected bytes, got a 'decimal.Decimal' object"

**原因**：Binance API 返回的某些字段为 `decimal.Decimal` 类型，Arrow 无法自动转换。
**解决**：写入前将 Decimal 列转为 str：

```python
df['price_tick'] = df['price_tick'].astype(str)
```

### Q4: DuckDB 数据库文件持续增长

**原因**：WAL 未及时 checkpoint。
**解决**：

```bash
# 手动触发 checkpoint
python3 -c "
import pyarrow.flight as flight
client = flight.connect('grpc://localhost:50051')
client.do_action(flight.Action('duckport.execute', b'{\"sql\": \"CHECKPOINT\"}'))
"
```

或设置定时 cron：

```cron
0 */4 * * * /opt/duckport/scripts/checkpoint.sh
```

### Q5: 内存占用过高

**原因**：DuckDB 默认不限制内存，大查询可能占满 RAM。
**解决**：设置 `DUCKPORT_DUCKDB_MEMORY_LIMIT=4GB`（根据实际内存调整）。

### Q6: 多实例部署注意事项

DuckDB 单写模型意味着**同一个数据库文件只能被一个 duckport-server 进程打开**。如需多实例：
- 使用不同的 `DUCKPORT_DB_PATH` 指向不同的数据库文件
- 或使用负载均衡器将写请求路由到主实例，读请求分发到只读副本（需自行实现同步机制）

---

## 附录 A — 环境变量速查

### duckport-server

| 变量 | 默认 | 必填 |
|------|------|------|
| `DUCKPORT_DB_PATH` | `./duckport.db` | 否 |
| `DUCKPORT_LISTEN_ADDR` | `0.0.0.0:50051` | 否 |
| `DUCKPORT_ADVERTISED_ADDR` | *(空)* | 否 |
| `DUCKPORT_CATALOG_NAME` | `duckport` | 否 |
| `DUCKPORT_READ_POOL_SIZE` | `4` | 否 |
| `DUCKPORT_DUCKDB_THREADS` | `0` | 否 |
| `DUCKPORT_DUCKDB_MEMORY_LIMIT` | *(空)* | 否 |
| `DUCKPORT_RETENTION_ENABLED` | `false` | 否 |
| `DUCKPORT_RETENTION_DRY_RUN` | `true` | 否 |
| `DUCKPORT_RETENTION_INTERVAL_SECS` | `3600` | 否 |
| `DUCKPORT_RETENTION_MIN_KEEP_DAYS` | `7` | 否 |
| `DUCKPORT_RETENTION_BATCH_PAUSE_MS` | `200` | 否 |
| `DUCKPORT_AUTH_TOKENS` | *(空)* | 否 |
| `DUCKPORT_TRUSTED_CIDRS` | *(空)* | 否 |
| `DUCKPORT_DOGET_MAX_BYTES` | `16777216` | 否 |
| `DUCKPORT_DOGET_TIMEOUT_SECS` | `10` | 否 |
| `DUCKPORT_TLS_CERT` | *(空)* | 否 |
| `DUCKPORT_TLS_KEY` | *(空)* | 否 |
| `RUST_LOG` | `info` | 否 |

### Ingestor 实例（`/opt/duckport/ingestors/<name>/config.env`）

| 变量 | 默认 | 必填 |
|------|------|------|
| `KLINE_INTERVAL` | `5m` | 否 |
| `DATA_SOURCES` | `usdt_perp,usdt_spot` | 否 |
| `CONCURRENCY` | `2` | 否 |
| `START_DATE` | *(回退到比特币创世块)* | 生产必填 |
| `PROXY_URL` | *(空)* | 否 |
| `PARQUET_DIR` | `/data/duckport/pqt` | 否（可覆盖） |
| `RESOURCE_PATH` | `/data/duckport/hist` | 否（可覆盖） |

> `DUCKPORT_ADDR` 由 ingestor 自动从 `server.env` 推导（`DUCKPORT_LISTEN_ADDR` → `0.0.0.0` 转换为 `localhost`），`ENABLE_WS` 默认为 `true`，均无需在实例 config.env 中配置。

---

## 附录 B — 依赖版本锁定

| 组件 | 版本 |
|------|------|
| DuckDB (Rust crate) | `=1.10506.1` (DuckDB 1.5.6) |
| Arrow / Arrow Flight | 58 |
| tonic (gRPC) | 0.14 |
| prost (protobuf) | 0.14 |
| Rust edition | 2021, MSRV 1.85.1 |
| Python (ingestor) | >= 3.11 |
| Python (consumer) | >= 3.10 |
| PyArrow | >= 15.0 |
| pandas | >= 2.0 |

---

## 附录 C — 端口与网络

| 服务 | 端口 | 协议 | 方向 |
|------|------|------|------|
| duckport-server | 50051 (可配置) | gRPC (HTTP/2) | ingestor → server, consumer → server |
| Binance REST API | 443 | HTTPS | ingestor → 外网 |
| Binance WebSocket | 443 | WSS | ingestor → 外网 (ENABLE_WS=true 时) |

防火墙规则：
- 入站：允许 50051/tcp（仅限内网或可信 IP）
- 出站：允许 443/tcp（ingestor 访问 Binance API）
