# Redis in Java

A Redis-inspired in-memory key-value database implemented in Java 17 with zero runtime dependencies. It speaks RESP2, stores Strings, Lists, Hashes, Sets, and Sorted Sets, supports AOF and native binary snapshot persistence, enforces `maxmemory` eviction policies, and replicates state across master and replica instances.

This project is an independent Java implementation modeled on Redis semantics, not a drop-in replacement for Redis.

Author: Adarsh Aher ([@adarshh025](https://github.com/adarshh025))  
License: [MIT](LICENSE)

## Screenshots

Existing captures from earlier Windows runs are stored in `docs/images/`:

![Master, replica, and client demo](docs/images/live-demo-win.png)

![Maven clean package and test output](docs/images/test-results-win.png)

> Note: These two PNGs reflect an earlier build (`13/13` tests). Updated output from the current build (`43/43` tests) and live feature demos are included verbatim below; OS-level desktop screenshots of all seven scenarios were not recaptured in this headless environment.

## Verified Runtime Output

### Startup, AOF Recovery, and Replication
```text
[INFO] [aof] AOF replay complete path=...\appendonly.aof commands=8 truncatedTail=false
[INFO] [recovery] Recovery finished: snapshotKeys=0 aofCommands=8 aofTruncated=false
[INFO] [aof] AOF opened path=...\appendonly.aof fsync=always
Redis-in-Java server by Adarsh Aher listening on port 17379 (master)
Redis-in-Java server by Adarsh Aher listening on port 17380 (replica)
[INFO] [replica] Replica loaded full snapshot from master 127.0.0.1:17379 keys=5 bytes=272 offset=0
Replica synced with master 127.0.0.1:17379
```

### RESP2 Commands and Data Structures
```text
PING                                 -> +PONG
SET app redis-in-java                -> +OK
GET app                              -> "redis-in-java"
INCR visits                          -> (integer) 1
INCR visits                          -> (integer) 2
DEL app                              -> (integer) 1
GET app                              -> (nil)

RPUSH tasks build test ship          -> (integer) 3
LRANGE tasks 0 -1                    -> ["build", "test", "ship"]
HSET user:1 name Adarsh role dev     -> (integer) 2
HGETALL user:1                       -> ["name", "Adarsh", "role", "dev"]
SADD tags java resp2 aof             -> (integer) 3
SCARD tags                           -> (integer) 3
ZADD scores 10 alice 25 bob 15 carol -> (integer) 3
ZRANGE scores 0 -1 WITHSCORES        -> ["alice", "10", "carol", "15", "bob", "25"]
```

### Recovery After Restart & Read-Only Replica Check
```text
GET visits              -> "2"
LRANGE tasks 0 -1       -> ["build", "test", "ship"]
HGET user:1 name        -> "Adarsh"
ZSCORE scores bob       -> "25"
master SET live yes     -> +OK
master WAIT 1 1000      -> (integer) 1
replica GET live        -> "yes"
replica SET blocked no  -> -READONLY You can't write against a read only replica.
```

## Architecture Overview

The server uses a bounded `ThreadPoolExecutor` for client I/O and a single-writer lock (`InMemoryStore.getMutationLock()`) for mutating operations:

1. Clients connect over TCP (or optional JSSE TLS) and send RESP2 arrays or quoted inline commands.
2. `RespParser` enforces line (`64 KB`), bulk (`16 MB`), array element (`1,000,000`), and nesting depth (`16`) limits while counting bytes for replication offsets.
3. `CommandDispatcher` enforces authentication/ACL, Pub/Sub command restrictions, read-only replica checks, transactions (`MULTI`/`EXEC`/`WATCH`), and slowlog recording.
4. Writes follow strict lock ordering (`store.mutationLock -> aof.writeLock -> replication.backlogLock`) so memory state, AOF records, and replication streams stay ordered identically.

Full design notes: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Supported Data Structures & Commands

| Type | Commands |
|---|---|
| Strings | `SET` (`EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`/`GET`/`KEEPTTL`), `SETNX`, `GET`, `MGET`, `MSET`, `GETSET`, `GETDEL`, `GETEX`, `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE`, `INCR`, `INCRBY`, `INCRBYFLOAT`, `DECR`, `DECRBY` |
| Keys & TTL | `DEL`, `EXISTS`, `TYPE`, `KEYS`, `SCAN`, `DBSIZE`, `RANDOMKEY`, `RENAME`, `RENAMENX`, `FLUSHDB`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`, `LTRIM`, `BLPOP`, `BRPOP` |
| Hashes | `HSET`, `HMSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT` |
| Sets | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SINTER`, `SUNION`, `SDIFF`, `SPOP`, `SRANDMEMBER` |
| Sorted Sets | `ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZCARD`, `ZCOUNT`, `ZRANGEBYSCORE`, `ZINCRBY`, `ZPOPMIN`, `ZPOPMAX` (HashMap + Skip List) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Replication | `REPLCONF`, `PSYNC`, `WAIT` |
| Persistence | `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE` |
| Security & Admin | `AUTH`, `ACL` (`LIST`, `SETUSER`, `DELUSER`, `WHOAMI`, `CAT`), `MEMORY` (`USAGE`, `STATS`), `INFO`, `CONFIG` (`GET`, `SET`), `CLIENT` (`LIST`, `INFO`, `ID`, `GETNAME`, `SETNAME`), `SLOWLOG` (`GET`, `LEN`, `RESET`), `COMMAND`, `PING`, `ECHO`, `QUIT` |

Edge cases and partial implementations: [docs/COMMAND_COMPATIBILITY_MATRIX.md](docs/COMMAND_COMPATIBILITY_MATRIX.md).

## Persistence and Recovery

- **Binary Snapshots (`RDBJ` v1):** Native Java format storing magic header, version, typed records (`STRING`, `LIST`, `HASH`, `SET`, `ZSET`), epoch-millisecond expiry timestamps, and a trailing CRC32 checksum. This is **not** binary-compatible with Redis C `.rdb` files.
- **Append-Only File (`appendonly.aof`):** Logs mutating commands in RESP2 format using absolute expiry commands (`PXAT`, `PEXPIREAT`, `PERSIST`) so offline elapsed time reduces remaining TTL accurately on restart.
- **Fsync Policies:** `always` (`FileChannel.force(true)` before client ACK), `everysec` (background sync every 1s), and `no` (OS-buffered).
- **Failure Handling:** Append or fsync failures roll back in-memory pre-images, skip replication propagation, and place AOF into write-disabled degraded mode (`aof_write_disabled:1`, returning `-MISCONF` on subsequent writes). Background rewrite failures preserve the live AOF.
- **Recovery:** Loads snapshot (if present), replays AOF with deferred expiration so subsequent `PEXPIREAT`/`PERSIST` records apply properly, stops cleanly on truncated tails, and evicts expired keys at the end of recovery.

Details: [docs/DATA_INTEGRITY_GUARANTEES.md](docs/DATA_INTEGRITY_GUARANTEES.md) and [docs/PERSISTENCE_FAILURE_SEMANTICS.md](docs/PERSISTENCE_FAILURE_SEMANTICS.md).

## Replication

- Full synchronization captures and transfers a real `RDBJ` snapshot of existing master data (not an empty placeholder).
- Circular replication backlog supports partial resynchronization (`PSYNC <replid> <offset>` / `CONTINUE`).
- Replicas enforce read-only mode by default (`--replica-read-only yes`), reconnect with exponential backoff on disconnect, and report offset/lag metrics in `INFO replication`.
- `WAIT <numreplicas> <timeout>` polls real `REPLCONF ACK <offset>` progress.

## Memory Management and Eviction

- Logical byte accounting (`MemoryEstimator`) tracks estimated entry overhead and payload bytes separately from JVM heap usage (`MEMORY STATS` / `INFO memory` report both).
- Supports `maxmemory` with all 8 eviction policies: `noeviction`, `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `allkeys-random`, `volatile-random`, and `volatile-ttl`.
- Under `noeviction`, every growing mutation across all 5 data types and `RENAME`/`RENAMENX` checks projected byte deltas *before* altering memory, AOF, or replication.

## Security

- `AUTH` and `ACL` commands use salted `PBKDF2WithHmacSHA256` (100,000 iterations, constant-time comparison).
- Failed `AUTH` attempts are rate-limited per client IP address (independent of ephemeral port).
- `SLOWLOG` redacts `AUTH` arguments and `ACL SETUSER` `>` password tokens.
- Optional TLS listener supported via JSSE keystore flags (`--tls-port`, `--tls-keystore`, `--tls-keystore-password`).

Details and remaining risks: [docs/SECURITY_AUDIT.md](docs/SECURITY_AUDIT.md).

## Technology Stack

- Java 17 (zero runtime dependencies)
- Apache Maven 3.9+
- JUnit 5 (test scope)
- Docker, Docker Compose, Kubernetes manifest, GitHub Actions CI

## Build and Run

```bash
# Compile, run all 43 tests, and package target/redis-in-java.jar
mvn clean package

# Start master with AOF, snapshots, and memory limit
java -jar target/redis-in-java.jar --port 6379 --dir ./data --appendonly yes --appendfsync everysec --snapshot yes --maxmemory 256mb --maxmemory-policy allkeys-lru

# Start read-only replica
java -jar target/redis-in-java.jar --port 6380 --replicaof 127.0.0.1 6379 --replica-read-only yes

# Run with Docker Compose
docker compose up --build
```

## Configuration

Precedence: defaults < `--config <file>` < `REDIS_*` environment variables < CLI flags.

- Common CLI flags: `--bind`, `--port`, `--replicaof <host> <port>`, `--replica-read-only`, `--dir`, `--appendonly`, `--appendfsync`, `--snapshot`, `--maxmemory`, `--maxmemory-policy`, `--maxclients`, `--requirepass`, `--tls-port`, `--tls-keystore`, `--tls-keystore-password`, `--loglevel`.
- Environment variables: `REDIS_PORT`, `REDIS_BIND`, `REDIS_DIR`, `REDIS_APPENDONLY`, `REDIS_APPENDFSYNC`, `REDIS_MAXMEMORY`, `REDIS_MAXMEMORY_POLICY`, `REDIS_MAXCLIENTS`, `REDIS_REQUIREPASS`, `REDIS_LOGLEVEL`.
- Safe runtime updates: `CONFIG GET <pattern>` and `CONFIG SET <param> <value>`.

## Testing

```bash
mvn clean test
```

Current suite: **43 JUnit 5 tests** across 9 test classes (`RespCodecTest`, `InMemoryStoreTest`, `DataStructuresTest`, `MemoryAndEvictionTest`, `PersistenceAndRecoveryTest`, `RedisServerIntegrationTest`, `ReplicationAndSecurityTest`, `AdversarialAuditTest`, `DataIntegrityHardeningTest`).

## Benchmark Results

Measured with `src/test/java/com/adarsh/redis/benchmark/RedisBenchmark.java` (loopback TCP, OpenJDK Temurin 17.0.20.1, Windows 11, no persistence/replication enabled):

```bash
java -cp "target/classes;target/test-classes" com.adarsh.redis.benchmark.RedisBenchmark
```

| Workload | Throughput | p50 | p95 | p99 | Total Ops |
|---|---|---|---|---|---|
| `Mixed 1c` | 12,840 ops/s | 55 us | 118 us | 167 us | 2,000 |
| `Mixed 10c` | 93,450 ops/s | 80 us | 121 us | 174 us | 5,000 |
| `Mixed 50c` | 107,202 ops/s | 106 us | 213 us | 554 us | 10,000 |
| `Mixed 100c` | 120,281 ops/s | 97 us | 198 us | 565 us | 10,000 |
| `Large4KB 10c` | 37,988 ops/s | 130 us | 624 us | 1,064 us | 2,000 |
| `Collections 10c` | 49,189 ops/s | 94 us | 546 us | 832 us | 3,000 |

Single-client single-command numbers (5,000 ops/cmd): `SET` 13,596 ops/s, `GET` 17,872 ops/s, `INCR` 19,421 ops/s, `LPUSH` 17,393 ops/s, `HSET` 20,761 ops/s, `SADD` 20,379 ops/s, `ZADD` 21,432 ops/s. Comparison against C Redis was not run because Redis is not installed in this environment.

## Known Limitations

- Native `RDBJ` v1 snapshots are not compatible with Redis C `.rdb` files.
- Bounded thread-per-client networking is used instead of Java NIO `Selector` event loops.
- Unsupported Redis features: RESP3, Streams, HyperLogLog, Bitmaps, Geo, Lua (`EVAL`), `PSUBSCRIBE`, `~keypattern` ACL rules, persistent ACL files, Sentinel failover, and Cluster sharding.
- Live Docker/Kubernetes deployment tests and live TLS JKS handshake tests were not executed in this environment (`docker` CLI unavailable).

Full list: [docs/KNOWN_LIMITATIONS.md](docs/KNOWN_LIMITATIONS.md).

## Project Structure

```text
src/main/java/com/adarsh/redis/
  Main.java             Bootstrap and manual dependency injection
  config/               ServerConfig, EvictionPolicy, AofFsyncPolicy
  protocol/             RESP2 types, parser, serializer
  storage/              InMemoryStore, SortedSet (SkipList), MemoryEstimator
  command/              CommandMetadata, CommandDispatcher
  persistence/          AofEngine, AofStorage, FileChannelAofStorage, SnapshotEngine, RecoveryManager
  replication/          ReplicationManager, ReplicaClient
  pubsub/               PubSubBroker
  security/             AclManager (PBKDF2-HMAC-SHA256, ACL, rate limiting)
  observability/        ServerMetrics, slowlog
  server/               RedisServer, ClientRegistry, ClientSession
  util/                 ServerLogger, RedisException
src/test/java/com/adarsh/redis/
  audit/, benchmark/, hardening/, persistence/, protocol/, server/, storage/
docs/                   Architecture, audit, hardening, and limitation reports
k8s/                    Kubernetes Deployment, Service, PVC
.github/workflows/      GitHub Actions CI workflow
```

## Documentation Index

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/PROJECT_AUDIT.md](docs/PROJECT_AUDIT.md)
- [docs/IMPLEMENTATION_ROADMAP.md](docs/IMPLEMENTATION_ROADMAP.md)
- [docs/FINAL_ENGINEERING_REPORT.md](docs/FINAL_ENGINEERING_REPORT.md)
- [docs/FINAL_AUDIT_BASELINE.md](docs/FINAL_AUDIT_BASELINE.md)
- [docs/FINAL_AUDIT_REPORT.md](docs/FINAL_AUDIT_REPORT.md)
- [docs/SECURITY_AUDIT.md](docs/SECURITY_AUDIT.md)
- [docs/COMMAND_COMPATIBILITY_MATRIX.md](docs/COMMAND_COMPATIBILITY_MATRIX.md)
- [docs/CONCURRENCY_AND_RELIABILITY_REPORT.md](docs/CONCURRENCY_AND_RELIABILITY_REPORT.md)
- [docs/HARDENING_REPORT.md](docs/HARDENING_REPORT.md)
- [docs/DATA_INTEGRITY_GUARANTEES.md](docs/DATA_INTEGRITY_GUARANTEES.md)
- [docs/PERSISTENCE_FAILURE_SEMANTICS.md](docs/PERSISTENCE_FAILURE_SEMANTICS.md)
- [docs/HARDENING_TEST_MATRIX.md](docs/HARDENING_TEST_MATRIX.md)
- [docs/KNOWN_LIMITATIONS.md](docs/KNOWN_LIMITATIONS.md)

## License

MIT License — see [LICENSE](LICENSE).
