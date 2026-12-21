# Final Engineering Report — Redis-in-Java Engine Upgrade

Date: 2026-12-21  
Branch: `feat/engine-upgrade` (from `main` at `aa78bc2`)  
Build Status: **BUILD SUCCESS** (`mvn clean package`, zero warnings)  
Tests: **29 run, 0 failed, 0 errors, 0 skipped**

## 1. Original Architecture
- 15 main Java classes, 3 test suites (13 tests).
- Raw `ServerSocket` + unbounded `CachedThreadPool`.
- RESP2 codec without size/depth limits.
- Strings and Lists only; no Hashes, Sets, or Sorted Sets.
- No persistence (no AOF, no snapshots, no recovery).
- Empty hardcoded RDB payload during `PSYNC` (pre-existing keys were lost on replica sync).
- No memory limits or eviction.
- No authentication, ACL, TLS, slowlog, or client registry.

## 2. Final Architecture
- **28 main Java classes**, **8 test classes** (including `RedisBenchmark`), **zero external runtime dependencies** (Java 17 baseline; JUnit 5 in test scope only).
- **Single-writer mutation lock (`InMemoryStore.getMutationLock()`)** guaranteeing strict ordering across in-memory mutations, `MULTI`/`EXEC` + `WATCH` validation, AOF appends, and replication propagation.
- **Bounded `ThreadPoolExecutor`** with `maxclients` rejection, configurable socket timeout, optional JSSE TLS listener, and graceful shutdown hooks.

## 3. Newly Created Modules
- `config/EvictionPolicy.java`, `config/AofFsyncPolicy.java`
- `util/ServerLogger.java`, `util/RedisException.java`
- `observability/ServerMetrics.java`
- `security/AclManager.java`
- `server/ClientRegistry.java`
- `command/CommandMetadata.java`
- `storage/SortedSet.java` (`HashMap` + Skip List), `storage/MemoryEstimator.java`
- `persistence/SnapshotEngine.java`, `persistence/AofEngine.java`, `persistence/RecoveryManager.java`
- `.github/workflows/ci.yml`
- `src/test/java/com/adarsh/redis/storage/DataStructuresTest.java`
- `src/test/java/com/adarsh/redis/storage/MemoryAndEvictionTest.java`
- `src/test/java/com/adarsh/redis/persistence/PersistenceAndRecoveryTest.java`
- `src/test/java/com/adarsh/redis/server/ReplicationAndSecurityTest.java`
- `src/test/java/com/adarsh/redis/benchmark/RedisBenchmark.java`

## 4. Modified Modules
- `Main.java`, `config/ServerConfig.java` (config file + env vars + CLI flags + runtime `CONFIG GET/SET`)
- `protocol/RespParser.java` (max line/bulk/array/depth limits + quoted inline args)
- `storage/DataType.java`, `storage/StoredEntry.java`, `storage/InMemoryStore.java`
- `command/CommandDispatcher.java` (80+ commands, ACL, read-only replica, single-writer lock, metrics/slowlog)
- `server/ClientSession.java`, `server/RedisServer.java`
- `replication/ReplicationManager.java`, `replication/ReplicaClient.java`
- `docker-compose.yml`, `k8s/redis-deployment.yaml`, `README.md`

## 5. Implemented Features & Status Matrix

| Subsystem | Status | Notes |
|---|---|---|
| Config (`--config`, `REDIS_*`, CLI, `CONFIG GET/SET`) | Implemented | Backward-compatible constructor kept |
| Structured logging & exception hierarchy | Implemented | `ServerLogger`, `RedisException` |
| Bounded thread pool & `maxclients` | Implemented | Rejects excess connections cleanly |
| Optional TLS listener | Implemented | JSSE keystore flags (`--tls-port`, `--tls-keystore`) |
| RESP2 limits (line, bulk, array, nesting depth) | Implemented | Tested with oversized/deep inputs |
| Strings (`SET NX/XX/GET/KEEPTTL/EX/PX/EXAT/PXAT`, `MGET`, `MSET`, `SETNX`, `GETSET`, `GETDEL`, `GETEX`, `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE`, `INCR`, `INCRBY`, `INCRBYFLOAT`, `DECR`, `DECRBY`) | Implemented | Full unit coverage |
| Lists (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`, `LTRIM`, `BLPOP`, `BRPOP`) | Implemented | Negative indexing & blocking pop |
| Hashes (`HSET`, `HMSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`) | Implemented | Tested |
| Sets (`SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SINTER`, `SUNION`, `SDIFF`, `SPOP`, `SRANDMEMBER`) | Implemented | Tested |
| Sorted Sets (`ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZCARD`, `ZCOUNT`, `ZRANGEBYSCORE`, `ZINCRBY`, `ZPOPMIN`, `ZPOPMAX`) | Implemented | `HashMap` + Skip List |
| Keys & TTL (`DEL`, `EXISTS`, `TYPE`, `KEYS`, `SCAN`, `DBSIZE`, `RANDOMKEY`, `RENAME`, `RENAMENX`, `FLUSHDB`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`) | Implemented | Lazy + 1s active expiry |
| Memory & Eviction (`maxmemory`, all 8 policies, `MEMORY USAGE`, `MEMORY STATS`, `INFO MEMORY`) | Implemented | Logical bytes distinct from JVM heap |
| Snapshot persistence (`RDBJ` v1 binary + CRC32 + `SAVE`/`BGSAVE`/`LASTSAVE`) | Implemented | Native Java format (not Redis C RDB) |
| AOF persistence (`always`/`everysec`/`no`, replay, truncated tail handling, `BGREWRITEAOF`) | Implemented | Tested with simulated truncated tail |
| Transactions (`MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`) | Implemented | Atomic under single-writer lock |
| Real Replication (snapshot full sync, circular backlog partial resync `CONTINUE`, reconnect backoff, read-only replica, `WAIT`, lag stats) | Implemented | Verified pre-existing keys transfer on sync |
| Security (`AUTH`, `ACL LIST/SETUSER/DELUSER/WHOAMI/CAT`, salted SHA-256, rate limiting, audit logs) | Implemented | Tested |
| Observability (`INFO` sections, `CLIENT LIST/INFO/ID/SETNAME/GETNAME`, `SLOWLOG GET/LEN/RESET`) | Implemented | Real runtime counters |
| Java NIO Selector event loop | Unsupported | Kept bounded thread-pool model after baseline |
| RESP3, Streams, Lua, Cluster/Sentinel, Prometheus | Unsupported | Documented future work |

## 6. Test Results
```text
PersistenceAndRecoveryTest : Tests run: 2, Failures: 0, Errors: 0, Skipped: 0
RespCodecTest              : Tests run: 6, Failures: 0, Errors: 0, Skipped: 0
RedisServerIntegrationTest : Tests run: 4, Failures: 0, Errors: 0, Skipped: 0
ReplicationAndSecurityTest : Tests run: 4, Failures: 0, Errors: 0, Skipped: 0
DataStructuresTest         : Tests run: 6, Failures: 0, Errors: 0, Skipped: 0
InMemoryStoreTest          : Tests run: 3, Failures: 0, Errors: 0, Skipped: 0
MemoryAndEvictionTest      : Tests run: 4, Failures: 0, Errors: 0, Skipped: 0
-------------------------------------------------------------------------------
TOTAL                      : Tests run: 29, Failures: 0, Errors: 0, Skipped: 0
```

## 7. Measured Benchmark Results
Single client, 5,000 ops per command, loopback TCP, OpenJDK Temurin 17.0.20.1, Windows (measured via `RedisBenchmark`):

| Command | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|
| `SET` | 13,596 ops/s | 57 µs | 103 µs | 170 µs |
| `GET` | 17,872 ops/s | 47 µs | 73 µs | 89 µs |
| `INCR` | 19,421 ops/s | 42 µs | 75 µs | 97 µs |
| `LPUSH` | 17,393 ops/s | 47 µs | 88 µs | 130 µs |
| `HSET` | 20,761 ops/s | 41 µs | 71 µs | 95 µs |
| `SADD` | 20,379 ops/s | 42 µs | 70 µs | 103 µs |
| `ZADD` | 21,432 ops/s | 39 µs | 68 µs | 92 µs |

*Note: Real Redis comparison was not run because Redis server is not installed in this environment.*

## 8. Deployment & CI Validation
- **Docker:** `Dockerfile` and `docker-compose.yml` updated (persistence volume on master, read-only replica). Live `docker build` / `docker compose up` could **not** be executed because `docker` is not installed in this environment.
- **Kubernetes:** `k8s/redis-deployment.yaml` updated with `PersistentVolumeClaim`, resource requests/limits, and TCP readiness/liveness probes.
- **CI:** `.github/workflows/ci.yml` runs `mvn -B clean verify`, benchmark smoke test, and uploads `target/redis-in-java.jar`.

## 9. Known Limitations & Future Work
1. Snapshot format is native `RDBJ` v1 (CRC32-checksummed), not the official Redis C RDB binary format.
2. Uses bounded thread-per-client networking instead of Java NIO Selector event loops.
3. No Streams, HyperLogLog, Bitmaps, Geo, RESP3, Lua scripting, pattern Pub/Sub (`PSUBSCRIBE`), Sentinel failover, or Cluster sharding.
4. No automatic differential testing against a live C Redis instance yet.
5. `docker` CLI is unavailable locally, so container builds must be validated in CI or on a Docker-enabled host.
