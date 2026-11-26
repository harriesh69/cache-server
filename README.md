# Cache Server

A Redis-compatible in-memory cache written in C++17, plus a sharding proxy in Go that spreads keys across several cache nodes with consistent hashing and fails over when a node dies. Works with the standard `redis-cli` and `redis-benchmark`.

```mermaid
flowchart LR
    C1[client] --> P
    C2[client] --> P
    C3[client] --> P
    subgraph P[cacheproxy - Go]
        R[hash ring<br/>512 vnodes/node] --- H[health checker]
    end
    P -- pooled TCP --> N1[(cache node 1<br/>C++ epoll)]
    P -- pooled TCP --> N2[(cache node 2<br/>C++ epoll)]
    P -- pooled TCP --> N3[(cache node 3<br/>C++ epoll)]
```

## Quick start

Single server:

```bash
make                      # or: cmake -S . -B build && cmake --build build
./my_redis_server --port 6379
redis-cli -p 6379 SET greeting "hello world"
```

Three nodes behind the proxy:

```bash
docker compose up --build
redis-cli -p 7000 SET player:42 1337
curl localhost:9100/metrics
docker compose stop cache2        # keys on cache2 fail over; others are untouched
```

Server options: `--port`, `--capacity` (max keys), `--policy lru|lfu`, `--workers` (event-loop threads), `--dump FILE`, `--save-interval SECONDS`, `--log-commands`.

## Benchmarks

`bench/run.sh`, using `redis-benchmark -t set,get -r 100000` (random keys from a 100k keyspace). Requests per second, measured on a 2-core Intel Xeon VM against Redis 7.0.15 with persistence off. Everything (benchmark client, servers, proxy) shares the same two cores.

| Clients / pipeline | This server (SET / GET) | Redis 7 (SET / GET) | Proxy + 3 nodes (SET / GET) |
|---|---|---|---|
| 1 / none | 30.3k / 28.8k | 29.5k / 30.0k | 12.3k / 11.9k |
| 50 / none | 124.9k / 119.2k | 121.1k / 129.3k | 62.3k / 57.4k |
| 200 / none | 124.5k / 117.5k | 123.7k / 124.8k | 50.8k / 58.4k |
| 1000 / none | 98.7k / 89.1k | 98.3k / 100.0k | 40.3k / 46.4k |
| 50 / 16 per batch | 275.5k / 251.6k | 934.6k / 1025.6k | 105.0k / 95.0k |

What the numbers say:

- Without pipelining the server is level with Redis from 1 to 1,000 clients. At that point the cost is the network round trip, not the server.
- With pipelining Redis is about 3.5x faster. Redis parses in place and does no per-command allocation; this server copies each command into `std::string` tokens and takes a global mutex per command. Those are the next things to fix (see below).
- The proxy roughly halves single-machine throughput, because every request makes an extra network hop and the proxy competes for the same two cores. The proxy's job is to add capacity by spreading keys over several machines, which a single-box benchmark cannot show.

Before this rewrite, the server handled at most `--workers` clients at once (a 5th client hung until another disconnected), and every command scanned the whole cache for expired keys. A batch of 30,000 SETs, with the cache growing from about 12k to 42k keys, took 16.7 s with the old version and 1.05 s with this one.

## Design

### Server (C++)

**Multi-reactor epoll.** Each worker thread opens its own listening socket with `SO_REUSEPORT`, so the kernel spreads incoming connections across workers, and runs its own `epoll` loop with non-blocking sockets. One thread serves thousands of connections; an idle client costs a file descriptor and a small buffer, not a thread. The earlier thread-pool design tied each worker to one client for the life of the connection.

**Backpressure.** If a client pipelines commands but does not read the replies, the server stops reading from that socket once 4 MiB of replies are queued, and resumes when the queue drains. Without this, one bad client could make the server use unbounded memory.

**RESP framing.** `processInput` buffers partial frames, so a command split across TCP packets (even one byte at a time) and several commands in one packet both work. Malformed frames get an error reply and the connection keeps working.

**O(1) LRU and LFU.** Values live in one doubly linked list ordered by recency, with a hash map from key to list node. LFU keeps frequency buckets plus the current minimum frequency, so the eviction victim is found without scanning.

**Expiry index.** Deadlines are kept in a `std::set` ordered by time. Purging expired keys only looks at the front of the set, so it costs O(k log n) for k expired keys. The old version scanned every key on every command.

**Crash-safe snapshots.** The snapshot is a length-prefixed binary format (values can contain spaces, newlines or binary data) with a magic header, version and FNV-1a checksum. TTLs are stored as absolute Unix times and restored on load. Saving copies the data while holding the lock, releases it, writes to `dump.tmp`, calls `fsync`, then `rename`s over the old file, so a crash mid-save never leaves a half-written snapshot. Loading parses into a temporary buffer and rejects a bad file without touching live data.

**Signal handling.** `SIGINT`/`SIGTERM` only set an atomic flag (the only safe thing a signal handler can do); the event loops notice within 100 ms, and `main` writes a final snapshot. `docker stop` sends `SIGTERM`, so containers shut down cleanly.

### Proxy (Go)

**Consistent hashing.** Each node is placed on a 64-bit hash ring 512 times. A key belongs to the first point clockwise from its hash. Adding a 4th node to 3 moves about 25% of keys (tested); `hash % N` would move about 75%. The virtual node count was picked by measuring load spread over 300k keys:

| Virtual nodes per node | Busiest node vs. even share | Quietest node vs. even share |
|---|---|---|
| 50 | +25.6% | -12.9% |
| 160 | +12.8% | -14.3% |
| 512 | +10.6% | -5.9% |
| 1024 | +6.1% | -4.7% |

**Failover.** A health checker sends `PING` to every node each second and marks a node down after 2 failures in a row (one slow reply should not move a node's keys). When a node is down, its keys go to the next live node on the ring and every other key stays where it was. If a request cannot even connect to a node, the proxy marks it down immediately and retries on the next node; this is safe for any command because nothing was sent. When the node comes back, health checks restore it.

This is a cache, so data on a failed node is lost; clients see misses and refill. Replication would fix that (see below).

**Stale pooled connections.** The proxy keeps up to 64 idle connections per node. If a reused connection fails, the node probably restarted, so the proxy drops all idle connections to it and retries once on a fresh one. The trade-off: if the node ran the command and died before replying, a non-idempotent command such as `LPUSH` can apply twice. For a cache that is an acceptable cost; a stricter design would only retry commands known to be idempotent.

**Multi-key commands.** `DEL`, `EXISTS` and `UNLINK` are split by node and the counts added. `KEYS`, `DBSIZE` and `FLUSHALL` run on all live nodes in parallel and merge results. `RENAME` across two nodes is refused with a `CROSSSLOT` error, as in Redis Cluster, because moving a value between nodes cannot be atomic.

**Observability.** `/metrics` serves Prometheus metrics: node up/down, per-node request and error counts, client connections and a request latency histogram. `/healthz` returns 503 when no node is reachable, for use as a container healthcheck or Kubernetes readiness probe. Logs are structured JSON.

## Testing

```bash
cmake -S . -B build && cmake --build build && ctest --test-dir build   # 18 C++ tests
cd proxy && CACHE_SERVER_BIN=../build/my_redis_server go test -race ./...
```

- **C++ (GoogleTest):** LRU and LFU eviction order, TTL expiry and Redis TTL conventions, `RENAME` keeping its TTL, expiry performance with 200k keys, snapshot round-trip with binary values, corrupt-snapshot rejection, concurrent writers, RESP split frames, pipelining and malformed input.
- **Go:** ring balance and key movement, RESP codec, routing, multi-key merging, pipelining, `CROSSSLOT`, failover and recovery, all nodes down.
- **End to end:** starts three real C++ servers behind the proxy, writes 1,000 keys, checks each node holds roughly a third, then kills one server with `SIGKILL` and checks that every request still succeeds and keys on surviving nodes are unchanged.

CI (GitHub Actions) builds and tests the server, runs the unit tests under ThreadSanitizer, runs the Go tests with the race detector including the end-to-end test, runs `redis-benchmark` with 200 clients as a smoke test, and builds both Docker images and round-trips a key through `docker compose`.

## Supported commands

`PING ECHO INFO DBSIZE FLUSHALL` · `SET GET DEL UNLINK EXISTS KEYS TYPE RENAME` · `EXPIRE PEXPIRE TTL PTTL PERSIST` · `LPUSH RPUSH LPOP RPOP LLEN LINDEX LSET LREM LGET` · `HSET HGET HMSET HDEL HEXISTS HLEN HKEYS HVALS HGETALL`

## Limitations and next steps

- **Pipelined throughput.** Parse commands as `string_view`s into the read buffer instead of copying, and shard the keyspace across several mutexes (or one shard per worker) instead of one global lock.
- **Replication.** Each key could be written to its owner and the next node on the ring, so a node failure loses nothing.
- **Rebalancing.** When a node joins, its keys are simply missing until refilled. Copying them from the previous owner would avoid the burst of misses.
- **Snapshot cost.** Saving copies the whole dataset while holding the lock. Redis uses `fork()` and copy-on-write to avoid that pause.
