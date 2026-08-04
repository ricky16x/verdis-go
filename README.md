# verdis-go

A Redis-compatible in-memory data store, built from scratch in Go, RESP
protocol, four data types, TTL expiration, Pub/Sub, AOF + RDB persistence,
and master-replica replication with partial resync. Standard library only,
zero external dependencies.

## Features

- **RESP protocol** implemented from scratch (parser + serializer), including inline command support for raw `nc`/telnet testing
- **Data types**: strings, lists, hashes, sets — 25+ commands
- **TTL expiration**: both lazy (on-read) and active (background sweep)
- **Pub/Sub**: multi-channel SUBSCRIBE/PUBLISH with non-blocking delivery
- **Persistence**: AOF (append-only command log, configurable fsync policy) + RDB (point-in-time snapshots), with startup replay
- **Replication**: master-replica with full sync and partial resync via a replication backlog, verified under live crash/recovery testing
- **Concurrency**: goroutine-per-client model with 16-way sharded, fine-grained locking — no global mutex

## Architecture

```
cmd/verdis-go/          entry point — wiring, flags, lifecycle
internal/
  resp/                RESP protocol parser/serializer
  store/                sharded data engine (strings, lists, hashes, sets)
  command/              command dispatch table, RESP <-> store translation
  expiry/                active TTL sweeper
  pubsub/                channel broker
  persistence/           AOF + RDB
  replication/           master/replica sync, backlog
  server/                 TCP listener, per-connection handling
```

## Quick start

```bash
go build ./...
go run ./cmd/verdis-go -addr :6379
```

Connect with `redis-cli` or `nc localhost 6379`.

### Flags

| Flag | Default | Description |
|---|---|---|
| `-addr` | `:6379` | TCP listen address |
| `-data-dir` | `./data` | AOF/RDB storage directory |
| `-aof` | `true` | enable AOF persistence |
| `-aof-fsync` | `everysec` | `always` \| `everysec` \| `never` |
| `-load-rdb` | `true` | load snapshot on startup |
| `-master` | `false` | accept replica connections |
| `-replicaof` | *(empty)* | address of a master to replicate from |
| `-expiry-sweep` | `100ms` | active expiration sweep interval |

### Replication example

```bash
# terminal 1 — master
go run ./cmd/verdis-go -addr :6379 -master -data-dir ./data-master

# terminal 2 — replica
go run ./cmd/verdis-go -addr :6380 -replicaof 127.0.0.1:6379 -data-dir ./data-replica
```

## Benchmarks

Measured with `redis-benchmark`, 50 concurrent clients unless noted. All
numbers reproducible on this machine; your results will vary by hardware.

| Workload | Throughput | p50 | p99 |
|---|---|---|---|
| SET (3B payload) | 77.2K req/s | 0.32ms | 0.56ms |
| GET (3B payload) | 79.1K req/s | 0.31ms | 0.54ms |
| SET, 200 clients | 62.9K req/s | 1.58ms | 2.75ms |
| SET, 500 clients | 60.4K req/s | 4.19ms | 5.99ms |
| GET, 500 clients | 71.5K req/s | 3.45ms | 5.27ms |
| SET, pipelined (16 deep) | 108.7K req/s | — | — |
| LPUSH / LPOP / HSET / SADD / INCR | ~63-65K req/s | ~0.4ms | ~0.7-0.9ms |

**Persistence overhead**: AOF (`everysec` fsync) costs ~14% throughput
versus no persistence (77.2K → 66.2K req/s SET) — the tradeoff for
crash-durable writes without fsyncing on every command.

**Payload size scaling**: write throughput scales inversely with payload
size (77K req/s at 3B → 22K req/s at 10KB) since each SET copies the
value under a write lock. Read throughput stays comparatively flat (79K
→ 66K req/s over the same range) since GETs don't allocate.

## Known limitations

Documented honestly rather than hidden:

- `KEYS` ignores its glob pattern argument and returns all keys
- `SET` supports only `EX` and `KEEPTTL` options (not `NX`/`XX`/`PX`/`GET`)
- No AOF compaction/rewrite — the log grows unbounded
- Replica doesn't persist its replication offset across process restarts, so every reconnect currently triggers a full resync rather than a partial one (the backlog-based partial resync protocol is implemented and functional, just not exercised by a restarting replica)
- No `REPLCONF ACK` — no live replica lag visibility
- No automated test suite yet
- At large payloads (~10KB), a small fraction of SET requests show elevated tail latency (up to ~115ms at p99.9+), likely GC- or lock-contention-related — not yet profiled

## License

MIT
