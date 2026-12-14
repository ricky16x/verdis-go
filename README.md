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
- **Persistence**: AOF (append-only command log, configurable fsync policy, background compaction via `BGREWRITEAOF` or automatically) + RDB (point-in-time snapshots), with startup replay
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
| `-addr` | `127.0.0.1:6379` | TCP listen address |
| `-data-dir` | `./data` | AOF/RDB storage directory (locked: one running server per directory) |
| `-aof` | `true` | enable AOF persistence |
| `-aof-fsync` | `everysec` | `always` \| `everysec` \| `never` |
| `-aof-rewrite-percentage` | `100` | compact the AOF once it has grown this much since the last rewrite (`0` disables) |
| `-aof-rewrite-min-size` | `67108864` | smallest AOF size, in bytes, that is compacted automatically |
| `-load-rdb` | `true` | load snapshot on startup |
| `-master` | `false` | accept replica connections |
| `-replicaof` | *(empty)* | address of a master to replicate from |
| `-requirepass` | *(empty)* | password clients must send via `AUTH`; a replica also uses it to log in to its master |
| `-expiry-sweep` | `100ms` | active expiration sweep interval |

### Replication example

```bash
# terminal 1 — master
go run ./cmd/verdis-go -addr :6379 -master -data-dir ./data-master

# terminal 2 — replica
go run ./cmd/verdis-go -addr :6380 -replicaof 127.0.0.1:6379 -data-dir ./data-replica
```

## Benchmarks

Measured with `redis-benchmark`, 50 concurrent clients and AOF off unless
noted; medians of 3 runs on an AMD Ryzen 5 5600H (Go 1.27, Linux, client and
server on the same machine). Your results will vary by hardware, and a laptop
on battery or in a power-saving mode will score far lower.

| Workload | Throughput | p50 | p99 |
|---|---|---|---|
| SET (3B payload) | 80.5K req/s | 0.31ms | 0.47ms |
| GET (3B payload) | 81.7K req/s | 0.30ms | 0.48ms |
| SET, 200 clients | 76.9K req/s | 1.28ms | 1.98ms |
| SET, 500 clients | 76.7K req/s | 3.24ms | 5.20ms |
| GET, 500 clients | 75.5K req/s | 3.28ms | 5.38ms |
| SET, pipelined (16 deep) | 541K req/s | 0.74ms | 1.58ms |
| LPUSH / LPOP / HSET / SADD / INCR | 76-80K req/s | ~0.3ms | ~0.5ms |
| SET (10KB payload) | 61.1K req/s | 0.42ms | 0.66ms |
| GET (10KB payload) | 82.1K req/s | 0.31ms | 0.47ms |

**Persistence overhead**: AOF (`everysec` fsync) costs ~7% throughput
versus no persistence (80.5K → 74.9K req/s SET, median of 2 runs) — the
tradeoff for crash-durable writes without fsyncing on every command.

**AOF compaction**: 2M pipelined SETs (100B) over 200K keys leave a 274MB log
without compaction. With it, the log was repeatedly cut from ~80MB to ~35MB at
about the same throughput (136K vs 131K req/s) and p99 (3.3ms vs 3.4ms).

**Payload size scaling**: going from 3B to 10KB costs SET about a quarter of
its throughput (80.5K → 61.1K req/s), while GET is unaffected.

## Known limitations

Documented honestly rather than hidden:

- `SET` supports only `EX`, `PXAT` and `KEEPTTL` options (not `NX`/`XX`/`PX`/`GET`)
- Replica doesn't persist its replication offset across process restarts, so a restarted replica always does a full resync (one that only lost its connection resumes with a partial resync)
- No `REPLCONF ACK` — no live replica lag visibility
- Starting an AOF compaction or a replica full sync briefly pauses writes while the dataset is copied in memory; the pause grows with the number of keys (slowest request 162ms vs 77ms without compaction, at 200K keys)

## License

MIT
