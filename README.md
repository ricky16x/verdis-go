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
| SET (3B payload) | 82.4K req/s | 0.30ms | 0.48ms |
| GET (3B payload) | 84.7K req/s | 0.30ms | 0.45ms |
| SET, 200 clients | 77.1K req/s | 1.28ms | 1.90ms |
| SET, 500 clients | 72.4K req/s | 3.40ms | 5.66ms |
| GET, 500 clients | 76.9K req/s | 3.20ms | 5.19ms |
| SET, pipelined (16 deep) | 969K req/s | 0.45ms | 1.23ms |
| LPUSH / LPOP / HSET / SADD / INCR | 81-82K req/s | ~0.3ms | ~0.5ms |
| SET (10KB payload) | 63.4K req/s | 0.41ms | 0.65ms |
| GET (10KB payload) | 83.2K req/s | 0.30ms | 0.49ms |
| SET, AOF `everysec` | 78.8K req/s | 0.31ms | 0.53ms |
| SET, AOF `never` | 79.4K req/s | 0.31ms | 0.53ms |
| SET, AOF `always` | 6.1K req/s | 8.06ms | 8.66ms |
| SET, one replica attached (same machine) | 67.1K req/s | 0.38ms | 0.75ms |

**Persistence overhead**: the default `everysec` costs about 4% of SET
throughput. `always` replies only once a write is on disk, so latency is
bound by the drive's fsync (~4ms here). Concurrent writes share an fsync, so
its throughput grows with the number of clients: ~300 req/s with 1 client,
~23K with 200 (single runs).

**AOF compaction**: 2M pipelined SETs (100B) over 200K keys leave a 274MB log
without compaction; with it, the log was repeatedly cut from ~80MB to ~35MB.
Snapshots are copied in small batches while clients keep writing: with 1M
keys, the slowest SET during a compaction took 5-10ms, versus about 6ms without.

**Payload size scaling**: going from 3B to 10KB costs SET about a quarter of
its throughput (82.4K → 63.4K req/s), while GET is unaffected.

## Known limitations

Documented honestly rather than hidden:

- `SET` supports only `EX`, `PXAT` and `KEEPTTL` options (not `NX`/`XX`/`PX`/`GET`)
- Replica doesn't persist its replication offset across process restarts, so a restarted replica always does a full resync (one that only lost its connection resumes with a partial resync)
- No `REPLCONF ACK` — no live replica lag visibility

## License

MIT
