# lin-redis

[中文文档](README.zh-CN.md)

**Pure-Lin embeddable in-memory cache engine and standalone RESP2/RESP3 Redis-compatible server (v0.2.0) — featuring native TLS 1.3 (+ optional mTLS), Redis Streams (`XADD`/`XRANGE`/`XREAD BLOCK`/`XDEL`/`XTRIM`), blocking list pops (`BLPOP`/`BRPOP`), Master-Replica `PSYNC` full RDB + incremental replication with `READONLY` & `REPLICAOF NO ONE` failover, all 5 core data structures (including `O(log N)` SkipList `ZSet` and `O(1)` ring-deque `List`), pipelined TCP execution (`574k+ GET/s`, `457k+ SET/s`), TTL + LRU eviction, `WATCH`/`MULTI`/`EXEC`, `PUB/SUB`, crash-safe AOF + `lz4`/`Crc32c` RDB, constant-time `AUTH`, Prometheus metrics, and OpenTelemetry tracing.**

- **100% Pure Safe Lin**: Zero `unsafe`, zero FFI (`std.ffi` / `@Extern` / `@Link`), built cleanly on pure-Lin community dependencies (`lz4`, `storage-kit`, `prometheus`, `tls`, `otel`).
- **Embeddable Library + Tiny Single Binary**: Embed `lin_redis.RedisStore` / `RedisServer` in any Lin service, or run the standalone `lin-redis` v0.2.0 binary (**`3.3 MiB`** macOS arm64 `--opt speed --strip`, **`3.75 MiB`** idle RSS).

## Architecture & Core Modules (v0.2.0)

| Module | File | Capabilities |
| :--- | :--- | :--- |
| RESP2/RESP3 Pipeline Codec | `src/resp.lin` | Zero-copy streaming `ParseCommandFrameInto` (multibulk + inline + hot-verb interning), full recursive RESP2/RESP3 (`+`/`-`/`:`/`$`/`*`/`_`/`#`/`,`/`%`/`~`/`>`) encoder & decoder, hard anti-OOM caps (`MAX_BULK_BYTES = 16 MiB`, `MAX_ARRAY_LEN = 65536`, `MAX_NESTING_DEPTH = 16`, `MAX_PIPELINE_BUF = 32 MiB`) |
| SkipList `ZSet` | `src/zset.lin` | `O(log N)` indexed SkipList (max level 32, rank spans, doubly-linked level 0) + `O(1)` score HashMap: `ZADD` (`NX`/`XX`/`GT`/`LT`/`CH`), `ZREM`, `ZSCORE`, `ZRANK`/`ZREVRANK`, `ZRANGE`/`ZREVRANGE`, `ZRANGEBYSCORE`, `ZINCRBY`, `ZCARD`, `ZCOUNT`, `ZPOPMIN`/`ZPOPMAX` |
| Redis Streams | `src/stream.lin` | Strict monotonic `<ms>-<seq>` auto-ID (`*`) and explicit ID validation, `XADD` (`MAXLEN`), `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XTRIM MAXLEN`, `XREAD [COUNT n] [BLOCK ms] STREAMS ...`, full RDB (`RDB_TAG_STREAM`) & AOF rewrite persistence |
| Blocking Waiter Hub | `src/waiters.lin` | `--race`-clean FIFO waiter registry for `BLPOP` / `BRPOP` and `XREAD BLOCK` backed by `Channel.RecvTimeoutMs` (immediate `LPUSH`/`RPUSH`/`XADD` wakeup, multi-key priority, exact timeout, zero extra timer goroutines) |
| Master-Replica Replication | `src/replication.lin` | 40-hex CSPRNG `masterReplId`, monotonic atomic replication offset, O(1) 1 MiB circular backlog for `PSYNC` (`+CONTINUE` partial resync & `+FULLRESYNC` LZ4 RDB snapshot + live incremental RESP stream), `REPLCONF ACK` heartbeats, `ROLE`, `INFO replication`, default replica `READONLY`, and `REPLICAOF NO ONE` failover promotion |
| Native TLS 1.3 & OTel | `src/tls_transport.lin` | Fail-closed `RedisTlsConfig` (`certPem`/`keyPem` + optional mTLS `requireClientAuth`/`clientRootCaPem`), unified `RedisConn` (`Plain | Tls`), and optional zero-overhead OpenTelemetry (`otel`) tracing hooks |
| 6-Type Store & Eviction | `src/store.lin` | `String`, `Hash`, `List` (`O(1)` circular deque), `Set`, `ZSet`, `Stream`, lazy + periodic TTL expiration, sampled LRU eviction (`maxKeys`/`maxMemoryBytes`), iterative ReDoS-proof Glob (`KEYS` capped at `10,000` + cursor `SCAN`), Prometheus metrics (commands, keys, streams, blocked clients, replication offset/lag, TLS handshakes) |
| Transactions & `PUB/SUB` | `src/tx_pubsub.lin` | Per-key monotonic versions for atomic `WATCH`/`UNWATCH`/`MULTI`/`EXEC`/`DISCARD`; multi-client `PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`/`UNSUBSCRIBE`/`PUNSUBSCRIBE` with bounded `256`-frame subscriber channels and RESP2/RESP3 framing |
| Persistence (AOF + RDB) | `src/persist.lin` | Crash-safe AOF with automatic torn-tail truncation (`kill -9` safe) + `BGREWRITEAOF` (including Streams); `SAVE`/`BGSAVE` RDB snapshots compressed with `lz4` and protected by dual `storage-kit` `Crc32c` checksums |
| Pipelined Server & CLI | `src/server.lin`, `cmd/lin-redis/main.lin` | Multi-connection TCP + TLS 1.3 server with `--tls-listen`/`--tls-cert`/`--tls-key`/`--tls-ca`/`--tls-require-client-cert`, `--replicaof`/`--masterauth`, constant-time `AUTH` + per-IP brute-force rate limiting |

## Quick Start

### 1. Run Standalone Server

```bash
# Build single binary
lin build cmd/lin-redis --opt speed --strip -o lin-redis

# Launch with AUTH, AOF, RDB persistence, and optional TLS 1.3 / mTLS
./lin-redis \
  --listen 127.0.0.1:6379 \
  --tls-listen 127.0.0.1:6380 \
  --tls-cert server.crt --tls-key server.key \
  --tls-ca client-ca.crt --tls-require-client-cert \
  --data ./redis-data \
  --aof \
  --requirepass 'change-me-strong-secret' \
  --maxkeys 100000

# Launch a read-only replica synchronizing from the master
./lin-redis \
  --listen 127.0.0.1:6381 \
  --replicaof 127.0.0.1 6379 \
  --masterauth 'change-me-strong-secret'
```

### 2. Embed as a Library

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

## Security & Honest Scope Boundaries

- **Security Guarantees**:
  - `AUTH` compares passwords via `std.crypto.ConstantTimeEq` (no length short-circuit oracle), scrubs secret buffers via `std.crypto.Zeroize()`, and enforces per-IP brute-force rate limiting (`10` failures per `10s`).
  - RESP framing enforces strict overflow-safe subtraction bounds (`len - off >= N`) and hard caps (`16 MiB` bulk, `65,536` array elements, `16` nesting depth, `32 MiB` pipeline buffer).
  - Glob matching (`KEYS`/`SCAN`/`PSUBSCRIBE`) is strictly iterative (zero recursion -> immune to `a*a*a*a*a*b` ReDoS) and `KEYS` is capped at `10,000` results.
  - `PUB/SUB` uses bounded per-subscriber queues (`256` frames) so slow consumers cannot OOM the broker.
  - RDB snapshots carry dual `Crc32c` checksums (1-bit tamper rejected); AOF safely truncates torn trailing commands on crash recovery.
- **Honest Scope Declaration**:
  - Focused on single-node and Master-Replica high-throughput caching, Streams, blocking queues, leaderboards, and pub/sub over TCP or TLS 1.3/mTLS. Redis Cluster slot sharding and embedded Lua/Functions scripting remain outside the v0.2 scope.

## Benchmarks & External Verification

Measured on Apple Silicon (`lin 0.22.0-dev`, `--opt speed`).

### v0.2.0 Release Binary, `SIGKILL` Recovery & `-c 50 -P 16` Pipeline Stress (`node v24.24.0`)

- **Binary Size (`--opt speed --strip`, `aarch64-macos`)**: **`3.3 MiB`** (`3,489,860 bytes`)
- **Memory Footprint**: **`3.75 MiB`** (`3,840 KiB`) idle RSS · **`15.70 MiB`** (`16,080 KiB`) post-bench RSS under 50 concurrent pipelined clients (102,400 ops)
- **Crash Recovery (`SIGKILL`)**: Verified RDB (`dump.linrdb` LZ4+CRC32C) + post-`SAVE` AOF + Redis Streams (`XADD`) survive hard `kill -9` and restart 100% intact.
- **`-c 50 -P 16` Pipeline Regression (`0` errors)**:
  - **SET (`51,200` ops)**: **`457,934 ops/s`**, **P50 `1.56 ms`**, **P99 `3.83 ms`**
  - **GET (`51,200` ops)**: **`574,739 ops/s`**, **P50 `1.22 ms`**, **P99 `3.04 ms`**

### Microbenchmarks (`lin bench --samples 5 --compare p3_redis_base`)

| Benchmark | Median | vs Baseline | Throughput | B/op | allocs/op |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `BenchRespParsePipeline16` | **`6.4 us`** | **`-35.3%`** | **`132.3 MB/s`** | `765 B` (`-69.4%`) | `32` (`-60.5%`) |
| `BenchStoreGetSet` | **`756.3 ns`** | **`-24.2%`** | — | **`0 B`** | **`0`** |
| `BenchZsetAddRange2k` | **`1.2 us`** | **`-26.2%`** | — | `558 B` | `2` (`-66.7%`) |
| `BenchHashOps` | **`1.2 us`** | **`-17.3%`** | — | **`0 B`** | **`0`** |
| `BenchRdbSaveLoadLz4` (200 keys) | **`221.9 us`** | `-0.5%` | `5.8 MB/s` | `122.6 KB` | `439` |

### Gate 7 Real Clients, SIGKILL Recovery & `-c 50 -P 16` Pipeline Stress

- **Binary Size (`--opt speed`)**: `6.0 MB` unstripped / **`1.8 MB`** (`aarch64-macos --strip`) · **`1.4 MB`** (`x86_64-linux --no-libc --strip` static ELF64)
- **Memory Footprint**: **`2.80 MiB`** (`2,864 KiB`) idle RSS · **`22.5 MiB`** (`23,088 KiB`) peak RSS under 50 concurrent pipelined clients (102,400 ops)
- **Interop A (`lin-community/redis 0.2.4` real TCP + `AUTH` + `kill -9`)**:
  - Verified `WRONGPASS` rejection, `PING`, all 5 data types + TTL, `SAVE` (`dump.linrdb` LZ4+CRC32C) + post-`SAVE` AOF write -> `SIGKILL` (`kill -9`) + restart -> 100% of all 5 data types & AOF key recovered intact.
- **Interop B (Independent `node v24.24.0` native TCP client)**:
  - Verified `WRONGPASS`, RESP3 `HELLO 3` (`%` map), live 2-socket `SUBSCRIBE`/`PUBLISH` (RESP3 Push `>`), live 2-socket `WATCH`/`MULTI`/`EXEC` conflict abort (RESP3 Null `_`).
  - **`redis-benchmark -c 50 -P 16` equivalent (`0` errors)**:
    - **SET (`51,200` ops)**: **`530,783 ops/s`**, **P50 `1.38 ms`**, **P99 `3.51 ms`**
    - **GET (`51,200` ops)**: **`585,832 ops/s`**, **P50 `1.25 ms`**, **P99 `3.13 ms`**

## License

Apache-2.0 — see [LICENSE](LICENSE).
