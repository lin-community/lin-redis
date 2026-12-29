English | [简体中文](README.zh-CN.md)

# lin-redis

**Pure-Lin embeddable in-memory cache engine and standalone RESP2/RESP3 Redis-compatible server (`v0.3.0`) — powered by `smart-socket` unified RESP2/RESP3 TCP/TLS 1.3 (`Protocol`, `SharedBytes`, pooled write batching, slow-client output buffer backpressure protection), native TLS 1.3 (+ optional mTLS) client & inter-node replication links (`tls 0.5.0`), Redis Streams (`XADD`/`XRANGE`/`XREAD BLOCK`/`XDEL`/`XTRIM`), blocking list pops (`BLPOP`/`BRPOP`), Master-Replica `PSYNC` full RDB + incremental replication with `READONLY` & `REPLICAOF NO ONE` failover, all 6 data structures, TTL + LRU eviction, `WATCH`/`MULTI`/`EXEC`, `PUB/SUB`, crash-safe AOF + `lz4`/`Crc32c` RDB, constant-time `AUTH`, Prometheus metrics, and OpenTelemetry tracing.**

- **100% Pure Safe Lin**: Zero `unsafe`, zero FFI (`std.ffi` / `@Extern` / `@Link`), built cleanly on pure-Lin community dependencies (`lz4`, `storage-kit`, `prometheus`, `tls`, `otel`, `smart-socket`).
- **Embeddable Library + Tiny Single Binary**: Embed `lin_redis.RedisStore` / `RedisServer` in any Lin service, or run the standalone `lin-redis` v0.3.0 binary.

## Installation

Requires **Lin `>=0.22.0`**.

```toml
[dependencies]
lin_redis = { pkg = "lin-community/lin-redis", version = "0.3.0" }
```

## Architecture & Directory Layout (`src/` Acyclic DAG)

```text
lin-redis/
├── cmd/lin-redis/main.lin       # Standalone CLI binary
└── src/
    ├── lin_redis.lin            # Root facade re-exporting public APIs
    ├── protocol/resp.lin        # RESP2/RESP3 streaming pipeline codec
    ├── engine/                  # store, zset, stream, waiters, tx_pubsub, persist
    ├── replication/replication.lin # Master-replica PSYNC + 1 MiB backlog + SharedBytes fanout
    ├── transport/tls_transport.lin # Native TLS 1.3 (+mTLS) listener/repl config & CustomTransport
    └── server/                  # server.lin, smart_redis.lin (smart-socket RESP2/RESP3 adapter)
```

| Module | File | Capabilities |
| :--- | :--- | :--- |
| RESP2/RESP3 Pipeline Codec | `src/protocol/resp.lin` | Zero-copy streaming `ParseCommandFrameInto` (multibulk + inline + hot-verb interning), full recursive RESP2/RESP3 (`+`/`-`/`:`/`$`/`*`/`_`/`#`/`,`/`%`/`~`/`>`) encoder & decoder, hard anti-OOM caps (`MAX_BULK_BYTES = 16 MiB`, `MAX_ARRAY_LEN = 65536`, `MAX_NESTING_DEPTH = 16`, `MAX_PIPELINE_BUF = 32 MiB`) |
| SkipList `ZSet` | `src/engine/zset.lin` | `O(log N)` indexed SkipList (max level 32, rank spans, doubly-linked level 0) + `O(1)` score HashMap: `ZADD` (`NX`/`XX`/`GT`/`LT`/`CH`), `ZREM`, `ZSCORE`, `ZRANK`/`ZREVRANK`, `ZRANGE`/`ZREVRANGE`, `ZRANGEBYSCORE`, `ZINCRBY`, `ZCARD`, `ZCOUNT`, `ZPOPMIN`/`ZPOPMAX` |
| Redis Streams | `src/engine/stream.lin` | Strict monotonic Unix epoch ms `<ms>-<seq>` auto-ID (`*`, `>= 1_700_000_000_000` with rollback guard) and explicit ID validation, `XADD` (`MAXLEN`), `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XTRIM MAXLEN`, `XREAD [COUNT n] [BLOCK ms] STREAMS ...`, full RDB (`RDB_TAG_STREAM`) & AOF rewrite persistence |
| Blocking Waiter Hub | `src/engine/waiters.lin` | `--race`-clean FIFO waiter registry for `BLPOP` / `BRPOP` and `XREAD BLOCK` backed by `Channel.RecvTimeoutMs` (immediate `LPUSH`/`RPUSH`/`XADD` wakeup, multi-key priority, exact timeout, zero extra timer goroutines) |
| Master-Replica Replication | `src/replication/replication.lin` | 40-hex CSPRNG `masterReplId`, monotonic atomic replication offset & failover epoch, O(1) 1 MiB circular backlog for `PSYNC` (`+CONTINUE` partial resync & `+FULLRESYNC` LZ4 RDB snapshot + live incremental `SharedBytes` zero-copy fanout), slow-replica backpressure eviction, `REPLCONF ACK` heartbeats, `ROLE`, `INFO replication`, default replica `READONLY`, and `REPLICAOF NO ONE` failover promotion |
| Native TLS 1.3 & OTel | `src/transport/tls_transport.lin` | Fail-closed `RedisTlsConfig` & inter-node `RedisReplTlsConfig` (`certPem`/`keyPem` + optional mTLS `requireClientAuth`/`clientRootCaPem`), `BuildTlsCustomTransport` single-owner `smart-socket` TLS 1.3 adapter, unified `RedisConn` (`Plain | Tls`), and optional zero-overhead OpenTelemetry (`otel`) tracing hooks |
| 6-Type Store & Eviction | `src/engine/store.lin` | `String`, `Hash`, `List` (`O(1)` circular deque), `Set`, `ZSet`, `Stream`, lazy + periodic TTL expiration, sampled LRU eviction (`maxKeys`/`maxMemoryBytes`), iterative ReDoS-proof Glob (`KEYS` capped at `10,000` + cursor `SCAN`), Prometheus metrics (commands, keys, streams, blocked clients, replication offset/lag, TLS handshakes) |
| Transactions & `PUB/SUB` | `src/engine/tx_pubsub.lin` | Per-key monotonic versions for atomic `WATCH`/`UNWATCH`/`MULTI`/`EXEC`/`DISCARD`; multi-client `PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`/`UNSUBSCRIBE`/`PUNSUBSCRIBE` with `SharedBytes` zero-copy delivery and bounded `smart-socket` backpressure |
| Persistence (AOF + RDB) | `src/engine/persist.lin` | Crash-safe AOF with automatic torn-tail truncation (`kill -9` safe) + `BGREWRITEAOF` (including Streams); `SAVE`/`BGSAVE` RDB snapshots compressed with `lz4` and protected by dual `storage-kit` `Crc32c` checksums |
| Unified `smart-socket` Server & CLI | `src/server/smart_redis.lin`, `src/server/server.lin`, `cmd/lin-redis/main.lin` | `smart-socket` `QuickServer[RespCommandBatch]` TCP + TLS 1.3 server (`RespWriteBufferPool`, `RespStaticFrames`, `BackpressurePolicy.CloseSession`, `Monitor()`/`TlsMonitor()`, plus `useSmartSocket: false` compatibility), TLS 1.3 `RunReplicaSyncLoop`, constant-time `AUTH` + per-IP brute-force rate limiting |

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
  - `PUB/SUB` and `PSYNC` replication fanout use immutable `smart-socket` `SharedBytes` + bounded `WriteBuffer` (`BackpressurePolicy.CloseSession`) so stalled subscribers or slow replicas are disconnected cleanly without blocking or OOMing the primary.
  - RDB snapshots carry dual `Crc32c` checksums (1-bit tamper rejected); AOF safely truncates torn trailing commands on crash recovery.
- **Honest Scope Declaration**:
  - Focused on single-node and Primary-Replica high-throughput caching, Streams, blocking queues, leaderboards, and pub/sub over TCP or TLS 1.3/mTLS (including TLS 1.3/mTLS inter-node `PSYNC` replication and `REPLICAOF NO ONE` promotion). Redis Cluster slot sharding and embedded Lua/Functions scripting remain outside the v0.3 scope.

## Benchmarks & External Verification

Measured on `aarch64-macos` (`lin 0.22.0-dev`).

### v0.3.0 Verification Matrix

- **Tests (`v0.3.0`)**: `11/11` ×4 (`none` `3.02s` / `size` `4.62s` / `speed` `5.58s` / `--race` `5.30s`); `check --deny-warnings` `0w` across `native --include-tests`, `cmd/lin-redis`, and `x86_64-linux`
- **v0.3.0 E2E Highlights**: Loopback TLS 1.3 (+mTLS) Primary -> Replica `PSYNC` full RDB + incremental replication & `REPLICAOF NO ONE` failover promotion, `smart-socket` 16-command pipelined `Protocol` + `RespWriteBufferPool` + `SharedBytes`, slow-subscriber & slow-replica `WriteBuffer` backpressure eviction under `--race`

### Microbenchmarks (`lin bench --samples 3 --time 150ms`)

| Benchmark | Median | Throughput | B/op | allocs/op |
| :--- | :---: | :---: | :---: | :---: |
| `BenchRespParsePipeline16` | **`6.9 us`** | **`122.1 MB/s`** | `754 B` | `31` |
| `BenchStoreGetSet` | **`812.9 ns`** | — | **`0 B`** | **`0`** |
| `BenchZsetAddRange2k` | **`1.2 us`** | — | `557 B` | `2` |
| `BenchHashOps` | **`2.0 us`** | — | **`0 B`** | **`0`** |
| `BenchRdbSaveLoadLz4` (200 keys) | **`567.1 us`** | `2.3 MB/s` | `122.6 KB` | `439` |

## License

Apache-2.0 — see [LICENSE](LICENSE).
