[English](README.md) | 简体中文

# lin-redis

**纯 Lin 可嵌入内存缓存引擎与独立 RESP2/RESP3 高性能 Redis 兼容服务端（`v0.3.8`）：基于 `smart-socket` 统一 RESP2/RESP3 TCP/TLS 1.3 长连接引擎（`Protocol`、`SharedBytes`、池化写批处理与慢客户端输出缓冲背压保护）、原生 TLS 1.3（含可选 mTLS）监听与节点间加密复制链路（`tls 0.5.4`）、完整 Streams（`XADD`/`XRANGE`/`XREAD BLOCK`/`XDEL`/`XTRIM`）、阻塞队列弹出（`BLPOP`/`BRPOP`）、主从 `PSYNC` 全量 RDB + 增量同步与 `READONLY`/`REPLICAOF NO ONE` 故障切换、六大核心数据结构、TTL/LRU、`WATCH`/`MULTI`/`EXEC`、`PUB/SUB`、防崩溃 `fsync+rename` AOF + `lz4`/`Crc32c` RDB、常数时间 `AUTH`、Prometheus 指标与 OpenTelemetry 链路追踪。**

- **100% 纯 Lin（零 FFI）**：零 FFI（`std.ffi` / `core.ffi` / `@Extern` / `@Link`），仅依赖纯 Lin 社区包（`lz4`、`storage`、`prometheus`、`tls`、`otel`、`smart-socket`）；`src/protocol/resp.lin` 内含 `2` 处附带 `// SAFETY:` 审计注释的 `core.simd.U8x16` `unsafe` CRLF/LF 扫描块，并通过 `--ubsan` 验证。
- **可内嵌库 + 极致小单二进制**：可直接内嵌 `lin_redis.RedisStore` / `RedisServer`，也可运行独立 v0.3.8 单二进制。

## 安装

要求 **Lin `>=0.22.0`**。

```toml
[dependencies]
lin_redis = { pkg = "lin-community/lin-redis", version = "0.3.8" }
```

## 架构与分层目录结构（`src/` 无环 DAG）

```text
lin-redis/
├── cmd/lin-redis/main.lin          # 独立 CLI 二进制入口
└── src/
    ├── lin_redis.lin               # 根门面（`pub import` 零包装规范导出）
    ├── protocol/                   # resp.lin（SIMD CRLF/LF）、parser.lin、encoder.lin
    ├── engine/                     # store_*.lin、dispatch.lin、lock.lin、zset*.lin、stream.lin、waiters.lin、tx_pubsub.lin、aof.lin、rdb.lin
    ├── replication/                # replication.lin、backlog.lin（主从 PSYNC + 1 MiB 积压缓冲 + SharedBytes 扇出）
    ├── transport/tls_transport.lin # 原生 TLS 1.3（+mTLS）监听/复制配置与 CustomTransport
    └── server/                     # server.lin、smart_handler.lin、resp_codec.lin、session_dispatch.lin、vectored.lin、signal_shutdown.lin
```

| 模块 | 文件 | 核心能力 |
| :--- | :--- | :--- |
| RESP2/RESP3 管线编解码 | `src/protocol/resp.lin`, `parser.lin`, `encoder.lin` | 零多余分配 `ParseCommandFrameInto`（多块 + Inline + 高频动词驻留 + `core.simd.U8x16` CRLF/LF 扫描）、完整递归 RESP2/RESP3 编解码，强制防 OOM 硬上限（`16 MiB` Bulk、`65,536` 数组、`16` 层嵌套、`32 MiB` 管线缓冲） |
| 跳表有序集合 (`ZSet`) | `src/engine/zset.lin`, `zset_query.lin` | `O(log N)` 索引跳表（最大 32 层、秩跨度、双向底层链表）+ `O(1)` 分数哈希表，完整支持 `ZADD`/`ZREM`/`ZSCORE`/`ZRANK`/`ZRANGE`/`ZRANGEBYSCORE`/`ZINCRBY`/`ZCARD`/`ZCOUNT`/`ZPOPMIN`/`ZPOPMAX` |
| Redis Streams | `src/engine/stream.lin`, `store_stream.lin` | 严格单调 Unix 毫秒时间戳 `<ms>-<seq>` 自动生成（`*`，`>= 1_700_000_000_000` 含回拨保护）与显式 ID 校验、`XADD`（`MAXLEN`）、`XLEN`、`XRANGE`、`XREVRANGE`、`XDEL`、`XTRIM MAXLEN`、`XREAD [COUNT n] [BLOCK ms] STREAMS ...`，完整接入 RDB（`RDB_TAG_STREAM`）与 AOF 重写持久化 |
| 阻塞队列唤醒中心 | `src/engine/waiters.lin` | `--race` 无竞态 FIFO 等待者注册表，基于 `Channel.RecvTimeoutMs` 实现 `BLPOP`/`BRPOP` 与 `XREAD BLOCK`（`LPUSH`/`RPUSH`/`XADD` 即时唤醒、多键优先级、精确超时、零多余定时器协程） |
| 主从 `PSYNC` 复制 | `src/replication/replication.lin`, `backlog.lin` | 40 位十六进制 CSPRNG 复制 ID、原子单调复制偏移与故障切换纪元、O(1) 1 MiB 环形积压缓冲（支持 `+CONTINUE` 增量续传与 `+FULLRESYNC` LZ4 RDB 全量同步 + `SharedBytes` 零拷贝实时增量扇出）、慢从节点背压断开保护、`REPLCONF ACK` 心跳、`ROLE`、`INFO replication`、从节点默认 `READONLY` 与 `REPLICAOF NO ONE` 提升主节点 |
| 原生 TLS 1.3 与 OTel | `src/transport/tls_transport.lin` | Fail-closed `RedisTlsConfig` 与节点间复制 `RedisReplTlsConfig`（证书/私钥及 `requireClientAuth => clientRootCaPem`）、`BuildTlsCustomTransport` 单所有者 `smart-socket` TLS 1.3 适配、统一 `RedisConn`（`Plain | Tls`）与零开销可选 OpenTelemetry（`otel`）链路追踪钩子 |
| 六大数据结构与淘汰 | `src/engine/store_*.lin`, `dispatch.lin`, `lock.lin` | `String`、`Hash`、`List`（`O(1)` 环形双端队列）、`Set`、`ZSet`、`Stream`，原生 `Mutex` 锁与基于 `std.sync.RwLock` 的 `StoreLock`，惰性+后台 TTL 过期、采样 LRU 淘汰、非递归防 ReDoS Glob、Prometheus 指标 |
| 乐观事务与实时 `PUB/SUB` | `src/engine/tx_pubsub.lin` | 每键单调版本号驱动原子 `WATCH`/`MULTI`/`EXEC`/`DISCARD`；多客户端 `PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`，结合 `SharedBytes` 与 `smart-socket` 有界背压防慢消费者 OOM |
| 持久化（AOF + RDB） | `src/engine/aof.lin`, `rdb.lin` | 防崩溃 AOF（`fsync` 落盘 + 原子 `fsync+rename` 截断 `kill -9` 半条撕裂尾）+ `BGREWRITEAOF`（含 Stream）；`SAVE`/`BGSAVE` `lz4` 压缩 + 原子 `fsync+rename` 落盘 + 双重 `Crc32c` 校验 + 严格防 OOM 与尾随字节 fail-closed 解码 |
| `smart-socket` 统一服务端与 CLI | `src/server/server.lin`, `smart_handler.lin`, `resp_codec.lin`, `cmd/lin-redis/main.lin` | `smart-socket` `QuickServer[RespCommandBatch]` TCP + TLS 1.3 服务端（`RespWriteBufferPool`、`RespStaticFrames`、`BackpressurePolicy.CloseSession`、零拷贝向量化 Bulk 写、`Monitor()`/`TlsMonitor()` 及 `useSmartSocket: false` 兼容模式）、支持 TLS 1.3 的 `RunReplicaSyncLoop`、常数时间 `AUTH` 与单 IP 爆破限速、原生 `SIGINT`/`SIGTERM` 优雅退出 |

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
  - `PUB/SUB` 与 `PSYNC` 复制扇出基于 `smart-socket` 不可变 `SharedBytes` + 有界 `WriteBuffer`（`BackpressurePolicy.CloseSession`），慢订阅者与慢从节点触发背压即安全断开，不阻塞主节点且不 OOM。
  - RDB 快照采用双重 `Crc32c` 校验（1-bit 篡改必拒），AOF 重启安全截断半条撕裂尾。
- **诚实定界**：
  - 聚焦单机与主从架构的高吞吐缓存、Streams、阻塞队列、排行榜与发布订阅（支持客户端及节点间 `PSYNC` 复制的原生 TLS 1.3/mTLS 与 `REPLICAOF NO ONE` 故障切换）；Redis Cluster 槽位分片与内嵌 Lua 脚本仍在 v0.3 范围之外。

## 基准测试与验证矩阵

实测环境：`aarch64-macos` · `lin 0.22.0`。

### v0.3.8 验证结果

- **测试矩阵（`v0.3.8`）**：`28/28` ×4（默认 / `--opt speed` / `--race` / `--ubsan`）；`check --deny-warnings --include-tests` `0w`，`semver-check --rev 0.3.7` `0 breaking`，`2/2` `// SAFETY:` 审计通过
- **v0.3.8 核心升级**：新增 S 级故障恢复与边界回归测试集（`src/s_grade_fault_test.lin`：逐字节截断与畸形 RESP 帧、AOF 撕裂尾 + 双重 CRC32C RDB 篡改恢复、管线与未提交 `MULTI` 中途强制断连无状态污染、命令/参数数/`WRONGTYPE` 边界矩阵）、依赖刷新（`smart-socket 0.2.10`、`storage 0.1.5`），并完成 `aarch64-macos` 本地 `63.03s` 12 并发压力与故障恢复实测（`11,493,682` ops、`182.4k ops/s`、`7.20 MiB/s`、`p50=42 us` / `p95=1,190 us` / `p99=12,800 us`、`46.3 MiB` 峰值 RSS、`16,727/16,727` 故障注入全数恢复、`0` 意外错误；注：未在 `x86_64-linux` 上执行 24 小时 soak）

### 微基准测试（`lin bench --opt speed --time 100ms --samples 3`，Lin 0.22.0）

| 基准项 | 中位耗时 | 吞吐 | 单次内存 | 分配次数 |
| :--- | :---: | :---: | :---: | :---: |
| `BenchRespParsePipeline16` | **`5.5 us`** | **`153.4 MB/s`** | `796 B` | `33` |
| `BenchStoreGetSet` | **`420.5 ns`** | — | **`0 B`** | **`0`** |
| `BenchZsetAddRange2k` | **`1.3 us`** | — | `557 B` | `2` |
| `BenchHashOps` | **`647.6 ns`** | — | **`0 B`** | **`0`** |
| `BenchRdbSaveLoadLz4`（200 键） | **`194.7 us`** | **`6.7 MB/s`** | `117.7 KB` | `431` |

## 许可证

Apache-2.0 — 详见 [LICENSE](LICENSE)。
