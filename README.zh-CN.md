[English](README.md) | 简体中文

# lin-redis

**纯 Lin 可嵌入内存缓存引擎与独立 RESP2/RESP3 高性能 Redis 兼容服务端（`v0.2.0`）：原生 TLS 1.3（含可选 mTLS）、完整 Streams（`XADD`/`XRANGE`/`XREAD BLOCK`/`XDEL`/`XTRIM`）、阻塞队列弹出（`BLPOP`/`BRPOP`）、主从 `PSYNC` 全量 RDB + 增量同步与 `READONLY`/`REPLICAOF NO ONE` 故障切换、六大核心数据结构（含 `O(log N)` 跳表 `ZSet`、`O(1)` 环形双端队列 `List` 与 `Stream`）、管线化批执行（`57.4万+ GET/s`、`45.7万+ SET/s`）、TTL/LRU、`WATCH`/`MULTI`/`EXEC`、`PUB/SUB`、防崩溃 AOF + `lz4`/`Crc32c` RDB、常数时间 `AUTH`、Prometheus 指标与 OpenTelemetry 链路追踪。**

- **100% 纯安全 Lin**：零 `unsafe`、零 FFI（`std.ffi` / `@Extern` / `@Link`），仅依赖纯 Lin 社区包（`lz4`、`storage-kit`、`prometheus`、`tls`、`otel`）。
- **可内嵌库 + 极致小单二进制**：可直接内嵌 `lin_redis.RedisStore` / `RedisServer`，也可运行独立 v0.2.0 单二进制（macOS arm64 `--opt speed --strip` **`3.33 MiB`**，空载 RSS **`3.44–3.75 MiB`**）。

## 安装

要求 **Lin `>=0.22.0`**。

```toml
[dependencies]
lin_redis = { pkg = "lin-community/lin-redis", version = "0.2.0" }
```

## 架构与分层目录结构（`src/` 无环 DAG）

```text
lin-redis/
├── cmd/lin-redis/main.lin       # 独立 CLI 二进制入口
└── src/
    ├── lin_redis.lin            # 根门面，导出公共 API
    ├── protocol/resp.lin        # RESP2/RESP3 流式管线编解码
    ├── engine/                  # store, zset, stream, waiters, tx_pubsub, persist
    ├── replication/replication.lin # 主从 PSYNC + 1 MiB 积压缓冲 + LZ4 RDB
    ├── transport/tls_transport.lin # 原生 TLS 1.3（+mTLS）与 OTel 钩子
    └── server/server.lin        # 多连接管线化 TCP/TLS 服务端
```

| 模块 | 文件 | 核心能力 |
| :--- | :--- | :--- |
| RESP2/RESP3 管线编解码 | `src/protocol/resp.lin` | 零多余分配 `ParseCommandFrameInto`（多块 + Inline + 高频动词驻留）、完整递归 RESP2/RESP3 编解码，强制防 OOM 硬上限（`16 MiB` Bulk、`65,536` 数组、`16` 层嵌套、`32 MiB` 管线缓冲） |
| 跳表有序集合 (`ZSet`) | `src/engine/zset.lin` | `O(log N)` 索引跳表（最大 32 层、秩跨度、双向底层链表）+ `O(1)` 分数哈希表，完整支持 `ZADD`/`ZREM`/`ZSCORE`/`ZRANK`/`ZRANGE`/`ZRANGEBYSCORE`/`ZINCRBY`/`ZCARD`/`ZCOUNT`/`ZPOPMIN`/`ZPOPMAX` |
| Redis Streams | `src/engine/stream.lin` | 严格单调 Unix 毫秒时间戳 `<ms>-<seq>` 自动生成（`*`，`>= 1_700_000_000_000` 含回拨保护）与显式 ID 校验、`XADD`（`MAXLEN`）、`XLEN`、`XRANGE`、`XREVRANGE`、`XDEL`、`XTRIM MAXLEN`、`XREAD [COUNT n] [BLOCK ms] STREAMS ...`，完整接入 RDB（`RDB_TAG_STREAM`）与 AOF 重写持久化 |
| 阻塞队列唤醒中心 | `src/engine/waiters.lin` | `--race` 无竞态 FIFO 等待者注册表，基于 `Channel.RecvTimeoutMs` 实现 `BLPOP`/`BRPOP` 与 `XREAD BLOCK`（`LPUSH`/`RPUSH`/`XADD` 即时唤醒、多键优先级、精确超时、零多余定时器协程） |
| 主从 `PSYNC` 复制 | `src/replication/replication.lin` | 40 位十六进制 CSPRNG 复制 ID、原子单调复制偏移、O(1) 1 MiB 环形积压缓冲（支持 `+CONTINUE` 增量续传与 `+FULLRESYNC` LZ4 RDB 全量同步 + 实时增量 RESP 流）、`REPLCONF ACK` 心跳、`ROLE`、`INFO replication`、从节点默认 `READONLY` 与 `REPLICAOF NO ONE` 提升主节点 |
| 原生 TLS 1.3 与 OTel | `src/transport/tls_transport.lin` | Fail-closed `RedisTlsConfig`（校验证书/私钥及 `requireClientAuth => clientRootCaPem`）、统一 `RedisConn`（`Plain | Tls`）与零开销可选 OpenTelemetry（`otel`）链路追踪钩子 |
| 六大数据结构与淘汰 | `src/engine/store.lin` | `String`、`Hash`、`List`（`O(1)` 环形双端队列）、`Set`、`ZSet`、`Stream`，惰性+后台 TTL 过期、采样 LRU 淘汰、非递归防 ReDoS Glob、Prometheus 指标（命令数、键数、Stream 条数、阻塞客户端数、复制偏移/延迟、TLS 握手） |
| 乐观事务与实时 `PUB/SUB` | `src/engine/tx_pubsub.lin` | 每键单调版本号驱动原子 `WATCH`/`MULTI`/`EXEC`/`DISCARD`；多客户端 `PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`，有界 `256` 帧队列防慢消费者 OOM |
| 持久化（AOF + RDB） | `src/engine/persist.lin` | 防崩溃 AOF（自动截断 `kill -9` 半条撕裂尾）+ `BGREWRITEAOF`（含 Stream）；`SAVE`/`BGSAVE` `lz4` 压缩 + 双重 `Crc32c` 校验 |
| 管线服务端与 CLI | `src/server/server.lin`, `cmd/lin-redis/main.lin` | 多连接 TCP + TLS 1.3 服务端，支持 `--tls-listen`/`--tls-cert`/`--tls-key`/`--tls-ca`/`--tls-require-client-cert`、`--replicaof`/`--masterauth`、常数时间 `AUTH` 与单 IP 爆破限速 |

## 快速开始

### 1. 编译并启动独立服务端

```bash
# 编译单二进制
lin build cmd/lin-redis --opt speed --strip -o lin-redis

# 启动带 AUTH 认证、AOF/RDB 持久化与可选 TLS 1.3 / mTLS 的服务端
./lin-redis \
  --listen 127.0.0.1:6379 \
  --tls-listen 127.0.0.1:6380 \
  --tls-cert server.crt --tls-key server.key \
  --tls-ca client-ca.crt --tls-require-client-cert \
  --data ./redis-data \
  --aof \
  --requirepass 'change-me-strong-secret' \
  --maxkeys 100000

# 启动只读从节点同步主节点
./lin-redis \
  --listen 127.0.0.1:6381 \
  --replicaof 127.0.0.1 6379 \
  --masterauth 'change-me-strong-secret'
```

### 2. 作为嵌入式缓存库使用

```lin
import lin_redis

pub fun Main() -> I64 {
	let store = lin_redis.RedisStore.New(lin_redis.StoreConfig{ maxKeys: 10000; maxMemoryBytes: 0 })
	let now = lin_redis.NowMillis()
	_ = store.Execute(["SET", "greeting", "hello-lin", "EX", "60"], now)
	_ = store.Execute(["ZADD", "scores", "100", "alice", "250", "bob"], now)
	let reply = store.Execute(["GET", "greeting"], now)
	match reply.0 {
		.Bulk(v) => Println(v)
		_ => {}
	}
	0
}
```

## 安全防线与诚实能力定界

- **安全保障**：
  - `AUTH` 强制使用 `std.crypto.ConstantTimeEq`（无长度早退侧信道）、`std.crypto.Zeroize()` 擦除口令缓冲，并按对端 IP 实施失败限速（10 秒内 10 次锁定）。
  - RESP 编解码全程采用无溢出减法边界（`len - off >= N`）与硬上限（`16 MiB` Bulk、`65,536` 数组、`16` 层嵌套、`32 MiB` 管线缓冲）。
  - Glob 匹配（`KEYS`/`SCAN`/`PSUBSCRIBE`）采用严格迭代双指针实现（零递归，杜绝 `a*a*a*a*a*b` ReDoS），`KEYS` 返回硬限 `10,000` 条。
  - `PUB/SUB` 对每个订阅者设置 `256` 帧有界缓冲，慢消费者丢帧不阻塞发布者且不 OOM。
  - RDB 快照采用双重 `Crc32c` 校验（1-bit 篡改必拒），AOF 重启安全截断半条撕裂尾。
- **诚实定界**：
  - 聚焦单机与主从架构的高吞吐缓存、Streams、阻塞队列、排行榜与发布订阅（支持 TCP 与原生 TLS 1.3/mTLS）；`PSYNC` 复制通道当前为带 `masterAuth` 的明文 TCP（节点间 TLS 规划于 v0.3）；Redis Cluster 槽位分片与内嵌 Lua 脚本仍在 v0.2 范围之外。

## 基准测试与真实外部压测

实测环境：`aarch64-macos` · `lin 0.22.0-dev` · `--opt speed`。

### v0.2.0 发布二进制、`SIGKILL` 恢复与 `-c 50 -P 16` 管线压测（`node v24.24.0`）

- **单二进制体积（`--opt speed --strip`，`aarch64-macos`）**：**`3.33 MiB`**（`3,489,860 bytes`）
- **内存占用**：空载 RSS **`3.44–3.75 MiB`** · 50 并发管线压测（102,400 次请求）后 RSS **`14.19–15.70 MiB`**
- **测试矩阵**：`8/8` ×4（`none` `6.39s` / `size` `13.60s` / `speed` `17.03s` / `--race` `14.57s`）；本机、`cmd/lin-redis` 与 `x86_64-linux` 均 `0w`
- **崩溃恢复（`SIGKILL`）**：实测 RDB（`dump.linrdb` LZ4+CRC32C）+ `SAVE` 后 AOF 追加 + Redis Streams（`XADD`）经 `kill -9` 强杀重启 100% 完好恢复。
- **`-c 50 -P 16` 管线回归压测（`0` 错误）**：
  - **SET（`51,200` 次）**：**`457,934 ops/s`**，**P50 `1.56 ms`**，**P99 `3.83 ms`**
  - **GET（`51,200` 次）**：**`574,739 ops/s`**，**P50 `1.22 ms`**，**P99 `3.04 ms`**

### 微基准测试（`lin bench --samples 5 --compare p3_redis_base`）

| 基准项 | 中位耗时 | 较初版提升 | 吞吐 | 单次内存 | 分配次数 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `BenchRespParsePipeline16` | **`6.4 us`** | **`-35.3%`** | **`132.3 MB/s`** | `765 B`（`-69.4%`） | `32`（`-60.5%`） |
| `BenchStoreGetSet` | **`756.3 ns`** | **`-24.2%`** | — | **`0 B`** | **`0`** |
| `BenchZsetAddRange2k` | **`1.2 us`** | **`-26.2%`** | — | `558 B` | `2`（`-66.7%`） |
| `BenchHashOps` | **`1.2 us`** | **`-17.3%`** | — | **`0 B`** | **`0`** |
| `BenchRdbSaveLoadLz4`（200 键） | **`221.9 us`** | `-0.5%` | `5.8 MB/s` | `122.6 KB` | `439` |

## 许可证

Apache-2.0 — 详见 [LICENSE](LICENSE)。
