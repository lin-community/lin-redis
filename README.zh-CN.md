# lin-redis

[English](README.md)

**纯 Lin 可嵌入内存缓存引擎与独立 RESP2/RESP3 高性能 Redis 兼容服务端：完整支持 5 大数据结构（含带秩跨度的 `O(log N)` 跳表 `ZSet` 与 `O(1)` 环形双端队列 `List`）、管线化批执行（`58.5万+ GET/s`、`53.0万+ SET/s`）、TTL 与有界 LRU 淘汰、乐观锁 `WATCH`/`MULTI`/`EXEC`、实时 `PUB/SUB`、防崩溃 AOF 与 `lz4`/`Crc32c` RDB 快照、常数时间 `AUTH`（含爆破限速）及 Prometheus 指标。**

- **100% 纯安全 Lin**：零 `unsafe`、零 FFI（`std.ffi` / `@Extern` / `@Link`），仅依赖 L1/L2 纯 Lin 包（`lz4`、`storage-kit`、`prometheus`）。
- **可内嵌库 + 极致小单二进制**：可直接内嵌 `lin_redis.RedisStore` / `RedisServer`，也可运行独立单二进制（macOS `--strip` **`1.8 MB`**，**`x86_64-linux --no-libc --strip` 静态 ELF64 仅 `1.4 MB`**，空载 RSS 仅 **`2.8 MiB`**）。

## 架构与核心模块

| 模块 | 文件 | 核心能力 |
| :--- | :--- | :--- |
| RESP2/RESP3 管线编解码 | `src/resp.lin` | 零多余分配 `ParseCommandFrameInto`（多块 + Inline + 高频动词驻留）、完整递归 RESP2/RESP3（`+`/`-`/`:`/`$`/`*`/`_`/`#`/`,`/`%`/`~`/`>`）编解码，强制防 OOM 硬上限（`MAX_BULK_BYTES = 16 MiB`、`MAX_ARRAY_LEN = 65536`、`MAX_NESTING_DEPTH = 16`、`MAX_PIPELINE_BUF = 32 MiB`） |
| 跳表有序集合 (`ZSet`) | `src/zset.lin` | `O(log N)` 索引跳表（最大 32 层、每层秩跨度、双向底层链表）+ `O(1)` 分数哈希表，完整支持 `ZADD`（`NX`/`XX`/`GT`/`LT`/`CH`）、`ZREM`、`ZSCORE`、`ZRANK`/`ZREVRANK`、`ZRANGE`/`ZREVRANGE`、`ZRANGEBYSCORE`、`ZINCRBY`、`ZCARD`、`ZCOUNT`、`ZPOPMIN`/`ZPOPMAX` |
| 五大数据结构与淘汰 | `src/store.lin` | `String`、`Hash`、`List`（`O(1)` 环形双端队列）、`Set`（`SUNION`/`SINTER`/`SDIFF`/`SPOP`）、`ZSet`，惰性+后台定时 TTL 过期、采样近似 LRU 淘汰（`maxKeys`/`maxMemoryBytes`）、非递归防 ReDoS Glob（`KEYS` 硬限 `10,000` + 游标 `SCAN`）、Prometheus 指标 |
| 乐观事务与实时 `PUB/SUB` | `src/tx_pubsub.lin` | 每键单调版本号驱动原子 `WATCH`/`UNWATCH`/`MULTI`/`EXEC`/`DISCARD`；多客户端 `PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`/`UNSUBSCRIBE`/`PUNSUBSCRIBE`，每订阅者有界 `256` 帧队列防慢消费者 OOM，按协议自动输出 RESP2 数组或 RESP3 `>` Push |
| 持久化（AOF + RDB） | `src/persist.lin` | 防崩溃 AOF（重启自动截断 `kill -9` 半条撕裂尾）+ `BGREWRITEAOF`；`SAVE`/`BGSAVE` 采用 `lz4` 压缩 + 双重 `storage-kit` `Crc32c` 校验（1-bit 篡改立即拒载） |
| 管线服务端与常数时间 `AUTH` | `src/server.lin` | 多连接 `TcpListener` 批读批写 Pipeline 服务端、`HELLO 2|3 [AUTH user pass]`、常数时间 `AUTH`（`crypto.ConstantTimeEq` + `crypto.Zeroize()`）+ 单 IP 失败限速（10 秒内 10 次） |
| 独立单二进制 CLI | `cmd/lin-redis/main.lin` | 命令行服务端入口（`[[bin]] name = "lin-redis"`） |

## 快速开始

### 1. 编译并启动独立服务端

```bash
# 编译单二进制
lin build cmd/lin-redis --opt speed --strip -o lin-redis

# 启动带 AUTH 认证、AOF/RDB 持久化与 LRU 上限的服务端
./lin-redis \
  --listen 127.0.0.1:6379 \
  --data ./redis-data \
  --aof \
  --requirepass 'change-me-strong-secret' \
  --maxkeys 100000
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
  - 聚焦单机高吞吐缓存、队列、排行榜与发布订阅；Redis Cluster 分片、Streams（`XADD`/`XREAD`）、Lua 脚本与阻塞队列弹出（`BLPOP`）不在 v0.1 MVP 范围内。

## 基准测试与真实外部压测

实测环境：Apple Silicon · `lin 0.22.0-dev` · `--opt speed`。

### 微基准测试（`lin bench --samples 5 --compare p3_redis_base`）

| 基准项 | 中位耗时 | 较初版提升 | 吞吐 | 单次内存 | 分配次数 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `BenchRespParsePipeline16` | **`6.4 us`** | **`-35.3%`** | **`132.3 MB/s`** | `765 B`（`-69.4%`） | `32`（`-60.5%`） |
| `BenchStoreGetSet` | **`756.3 ns`** | **`-24.2%`** | — | **`0 B`** | **`0`** |
| `BenchZsetAddRange2k` | **`1.2 us`** | **`-26.2%`** | — | `558 B` | `2`（`-66.7%`） |
| `BenchHashOps` | **`1.2 us`** | **`-17.3%`** | — | **`0 B`** | **`0`** |
| `BenchRdbSaveLoadLz4`（200 键） | **`221.9 us`** | `-0.5%` | `5.8 MB/s` | `122.6 KB` | `439` |

### Gate 7 真实客户端、`SIGKILL` 恢复与 `-c 50 -P 16` 管线压测

- **单二进制体积（`--opt speed`）**：`6.0 MB` 未裁剪 / **`1.8 MB`**（`aarch64-macos --strip`）· **`1.4 MB`**（`x86_64-linux --no-libc --strip` 静态 ELF64）
- **内存占用**：空载 RSS **`2.80 MiB`**（`2,864 KiB`）· 50 并发管线压测（102,400 次请求）峰值 RSS **`22.5 MiB`**（`23,088 KiB`）
- **互操作 A（真实 `lin-community/redis 0.2.4` TCP + `AUTH` + `kill -9`）**：
  - 验证 `WRONGPASS` 拒收、`PING`、5 大数据结构 + TTL、`SAVE`（`dump.linrdb` LZ4+CRC32C）+ `SAVE` 后 AOF 追加 -> `kill -9` 强杀重启 -> 5 大结构与 AOF 增量 100% 完好恢复。
- **互操作 B（外部 `node v24.24.0` 原生 TCP 客户端）**：
  - 验证 `WRONGPASS`、RESP3 `HELLO 3`（`%` Map）、双连接实时 `SUBSCRIBE`/`PUBLISH`（RESP3 `>` Push）、双连接 `WATCH`/`MULTI`/`EXEC` 并发冲突中止（RESP3 `_` Null）。
  - **同口径 `redis-benchmark -c 50 -P 16` 压测（`0` 错误）**：
    - **SET（`51,200` 次）**：**`530,783 ops/s`**，**P50 `1.38 ms`**，**P99 `3.51 ms`**
    - **GET（`51,200` 次）**：**`585,832 ops/s`**，**P50 `1.25 ms`**，**P99 `3.13 ms`**

## 许可证

Apache-2.0 — 详见 [LICENSE](LICENSE)。
