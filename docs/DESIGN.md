# Design notes

## Threads

```
acceptor ──accept4──► round-robin ──► worker 0..N-1 (epoll loop, owns its connections)
expirer  ──every 100 ms──► Store::expire_sweep
aof syncer (everysec only) ──every 1 s──► fdatasync
```

A connection lives on one worker for its whole life, so per-connection state (parse buffer, output
buffer) needs no locking. Workers receive new sockets through a mutex-protected queue and an `eventfd`.
Epoll events carry the file descriptor, not a pointer, and are looked up in the worker's map: a connection
closed earlier in the same `epoll_wait` batch is simply not found, instead of being a use-after-free.

## Request path

`recv` into the connection's input buffer → `RespParser::next` pulls complete commands → `Commands::execute`
appends replies to the output buffer → one `send` for the whole pipeline.

The parser is incremental. After the `*N` header it remembers how many arguments are left and the current
bulk length, so a command arriving in many reads is never re-scanned. The caller erases consumed bytes after
every call, including `NeedMore`.

**Backpressure.** If a client has 1 MiB of unsent replies, the worker stops parsing its input and stops
reading from the socket (it only waits for `EPOLLOUT`). When the output drains, it resumes with the input it
already buffered. A client that pipelines without reading therefore cannot grow server memory without bound.

## Store

16 shards by default, each `unordered_map` + a `std::set<(expire_at, key)>` ordered by deadline. The ordered
index makes active expiry exact and cheap (pop from the front while `<= now`) instead of random sampling, at
the cost of one extra copy of each key that has a TTL. Reads that find an expired key delete it (lazy expiry).

Time is injectable (`Store::Clock`), so every TTL test uses a fake clock and never sleeps.

## Durability

Each mutation is logged **as its effect, in canonical form**, not as the command the client sent:

| Client command | Logged |
|---|---|
| `SET k v EX 10`, `INCR`, `APPEND`, `MSET` | `SET k <resulting value> [PXAT <absolute ms>]` |
| `EXPIRE k 10` | `PEXPIREAT k <absolute ms>` |
| `DEL`, `FLUSHALL`, `EXPIRE` with a past time | `DEL k` (one per key) |
| `PERSIST` | `PERSIST k` |

Relative TTLs become absolute timestamps, so replaying a log an hour later does not give keys an extra hour.
Every record is an idempotent state assignment, so replaying a record twice, or in a slightly redundant
order, converges to the same state.

The record is appended **while the shard lock is held** (`Store` calls the sink under the lock). Two clients
racing on one key therefore produce log order == apply order. `FLUSHALL` logs one `DEL` per key for the same
reason: a single global record could wipe keys that other shards received after this shard was flushed.

**Recovery.** The file is parsed with the same RESP parser. If the last record is incomplete (crash mid-write),
it is truncated away and the server starts. Corruption anywhere else (bad framing, an inline command) refuses
to start, because skipping a damaged record in the middle would silently lose data.

**fsync.** `always`: `fdatasync` inside the append, under the AOF mutex, before the reply is sent (verified
with a `kill -9` test). `everysec`: a thread syncs once per second; up to ~1 s of acknowledged writes can be
lost on power failure. `no`: leave it to the OS. A failed `write` is reported once on stderr and visible in
`INFO` as `aof_last_write_status:err`; the server keeps serving (documented limitation, Redis refuses writes).

### Online compaction (`REWRITEAOF`)

Goal: shrink the log without pausing writers and without losing or duplicating a mutation.

1. Mark "rewriting"; all shards start as *not snapshotted*.
2. For each shard: lock it, copy its live entries, set `snapshotted[shard] = true` (inside the same lock),
   unlock, and write the copy to `data.aof.rewrite`.
3. While this runs, every append still goes to the old file. An append for a shard that is already
   snapshotted is *also* kept in memory; one for a shard not yet snapshotted is not, because the later
   snapshot will already contain its effect.
4. Finish under the AOF mutex: append the in-memory records to the temp file, `fsync`, `rename` over the live
   file, reopen. No append can interleave, so none is lost.

Because the flag flips under the shard lock and appends happen under the same lock, "before the snapshot" and
"after the snapshot" are exact for each shard. A test hammers four writers while `REWRITEAOF` runs five times
and checks the counter after a restart. (Mutation testing note: buffering *every* write during a rewrite is
equally correct here, only larger, because records are idempotent; the shard flag is a size optimisation.)

## Lock order

shard mutex → AOF mutex. Nothing takes them in the other order (the rewrite takes the AOF mutex inside the
shard lock only through the `while_locked` callback, which is the same order).

## What was tested and how

- Unit: parser (byte-by-byte delivery, limits, malformed input), glob matcher (including a pattern that is
  exponential for a naive implementation), strict integer parsing, every command's success and error replies.
- Integration over real sockets: pipelining order, 8 MB values, slow reader, `max_clients`, protocol errors,
  real-time expiry, persistence across restart, corrupt/torn log, rewrite under concurrent writes.
- ASan+UBSan and TSan builds run the whole suite with zero reports.
- Mutation checks (change one line, expect a failure): dropping post-snapshot writes, keeping TTL on overwrite,
  off-by-one in expiry, skipping tail truncation, unchecked `INCR` overflow. All caught.
