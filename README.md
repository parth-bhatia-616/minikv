# minikv

A small Redis-compatible in-memory key-value server in C++20, with no dependencies.
It speaks RESP2, so `redis-cli`, `redis-benchmark` and every Redis client library can talk to it.

```
$ ./minikv --port 6380 --aof data.aof
$ redis-cli -p 6380 set greeting hello ex 60
OK
$ redis-cli -p 6380 get greeting
"hello"
```

## What is in it

| Area | What it does |
|---|---|
| Protocol | Incremental RESP2 parser (a command may arrive in any number of pieces), inline commands for `nc`/`telnet`, size limits, clean protocol errors |
| Commands | `SET` (`EX PX EXAT PXAT NX XX KEEPTTL`), `GET`, `DEL`, `EXISTS`, `MSET`, `MGET`, `INCR/DECR/INCRBY/DECRBY`, `APPEND`, `STRLEN`, `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `KEYS`, `DBSIZE`, `FLUSHALL`, `INFO`, `REWRITEAOF`, `PING`, `ECHO`, `QUIT` |
| Concurrency | Acceptor thread + N epoll worker threads; the store is split into shards with one mutex each |
| Expiry | Lazy (on access) and active (an ordered index swept every 100 ms) |
| Durability | Append-only file with `always` / `everysec` / `no` fsync policies, replay on start, torn-tail repair, online compaction (`REWRITEAOF`) |
| Safety | Backpressure on slow readers, connection limit, 64 MB bulk limit, strict integer parsing, overflow-checked arithmetic |

## Build and test

```
cmake -S . -B build && cmake --build build -j
ctest --test-dir build --output-on-failure        # 58 tests

cmake -S . -B build-asan -DMINIKV_SANITIZE=ON     # AddressSanitizer + UBSan
cmake -S . -B build-tsan -DMINIKV_TSAN=ON         # ThreadSanitizer
```

Requires a C++20 compiler (GCC 11+ / Clang 14+), CMake 3.20+, Linux (uses `epoll`).
CI runs the suite in release, ASan+UBSan and TSan builds.

Options: `--host`, `--port`, `--threads`, `--aof PATH`, `--fsync always|everysec|no`, `--max-clients`.

## Measured behaviour

Everything below was measured on a 2-core cloud VM where the load generator shares the CPUs
with the server, so treat the absolute numbers as a floor, not a benchmark result.

- `bench/` load generator, 8 connections, 64-byte values, 90% GET, 2 server threads, no persistence:
  depth 1 about 307k req/s (p99 77 µs); depth 16 about 964k req/s; depth 64 about 2.25M req/s.
- `redis-benchmark -P 16 -c 8 -d 64` against the same box: minikv about 1.38M SET/s and 1.34M GET/s;
  Redis 7 (single thread, persistence off) about 1.16M SET/s and 1.54M GET/s. Same order of magnitude;
  not a claim that it is faster than Redis, which does far more.
- Crash test (`kill -9` while a client is incrementing a counter, `--fsync always`): the counter after
  restart equals the last value the client saw acknowledged (4057 = 4057).

## Limits (deliberate)

Strings only (no lists, hashes, sets); one database; no replication, transactions, pub/sub or auth;
`KEYS` is O(n) and holds each shard lock in turn; `APPEND` and `INCR` are logged as full `SET`s, so
a log of appends to one huge value grows quadratically until the next `REWRITEAOF`. `REWRITEAOF` runs on
the calling worker thread (other connections on that thread wait), and copies one shard at a time, so
peak extra memory is about one shard. See [docs/DESIGN.md](docs/DESIGN.md) for why.

## Running it on the public internet

minikv has no TLS, so treat the password as a speed bump, not as real security, and put it behind a private network or a TLS proxy for anything important. For a public demo, lock it down:

```sh
MINIKV_PASSWORD='a-long-random-string' ./build/minikv --host 0.0.0.0 --port 6380 \
  --aof data/minikv.aof --max-keys 100000 --max-value-bytes 1048576 --max-clients 200 \
  --disable-commands FLUSHALL,KEYS,REWRITEAOF
```

* `AUTH <password>`: every other command answers `-NOAUTH` until it succeeds. The comparison is constant-time and a connection is closed after 3 wrong guesses. Prefer the environment variable over `--requirepass`, which shows up in `ps`.
* `--disable-commands`: the listed commands are answered as unknown.
* `--max-keys`, `--max-value-bytes`, `--max-clients`: stop one client from filling the disk or memory.
* Starting on a non-local address with no password prints a warning.

A `Dockerfile` and a `fly.toml` are included. With Fly.io: `fly launch --no-deploy --copy-config`, `fly volumes create minikv_data --size 1`, `fly secrets set MINIKV_PASSWORD=...`, `fly deploy`. Then `redis-cli -h <app>.fly.dev -p 6380 -a <password>`.
