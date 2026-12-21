# Implementation Roadmap

Executed sequentially on branch `feat/engine-upgrade`, keeping all existing tests green at every stage.

## Stage 0 — Repository Audit (Complete)
- Inspect source, tests, Maven, Docker, K8s.
- Document audit findings, architecture, and roadmap.

## Stage 1 — Foundation, Config, Logging & Networking Hardening
- Add `ConfigLoader` supporting CLI flags, `.conf` / `.properties` config file, and environment variables with validation.
- Add structured `ServerLogger` (timestamp, level, thread, component, message).
- Add custom exception hierarchy (`RedisException`, `WrongTypeException`, `SyntaxException`, `OutOfMemoryException`, `AuthException`).
- Add `ServerMetrics` & `SlowLog` & `ClientRegistry`.
- Replace unbounded `CachedThreadPool` with bounded thread pool, max client limit, socket timeout, and graceful shutdown.
- Harden `RespParser` with max line length, max bulk length, max array length, and max nesting depth limits.

## Stage 2 — Storage Engine, Data Structures & Command Engine
- Introduce `RedisObject` / `DataType` supporting `STRING`, `LIST`, `HASH`, `SET`, `ZSET`.
- Implement `SortedSet` backed by `HashMap<String, Double>` + **Skip List** (`SkipList`).
- Add full expiration metadata (`EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `EXPIRETIME`, `PEXPIRETIME`).
- Refactor commands into a modular `Command` interface + `CommandRegistry` + `CommandDispatcher` with permission categories and arity validation.
- Implement missing commands across Strings, Lists, Hashes, Sets, Sorted Sets, Keys, and Server introspection.
- Serialize mutating operations through a single-writer lock for strict memory, transaction, AOF, and replication ordering.

## Stage 3 — Real Persistence & Crash Recovery
- Implement genuine binary snapshot format (`SnapshotEngine`) with magic header, format version, typed entry serialization, expiration timestamps, and CRC32 checksum.
- Implement `AofEngine` with ordered RESP command logging, `always` / `everysec` / `no` fsync policies, integrity checks, and atomic background rewrite (`BGREWRITEAOF`).
- Implement `RecoveryManager` loading snapshot + replaying AOF on startup with corrupt/truncated tail handling and diagnostics.
- Add `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE`.

## Stage 4 — Memory Management & Eviction
- Implement approximate logical key memory accounting (`MemoryManager`) distinct from JVM heap.
- Support `maxmemory` and all 8 eviction policies: `noeviction`, `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl`.
- Add `MEMORY USAGE`, `MEMORY STATS`, and `INFO MEMORY`.

## Stage 5 — Transactions & Reliability
- Guarantee atomic `MULTI`/`EXEC` + `WATCH` validation under the single-writer lock.
- Add `DISCARD`, queue vs runtime error handling (Redis semantics), and stress/concurrency tests.

## Stage 6 — Real Replication, Reconnection & Partial Resync
- Replace empty RDB transfer with real `SnapshotEngine` bytes captured atomically at `PSYNC`.
- Load received snapshot directly into replica storage before applying streamed commands.
- Add circular replication backlog for partial resync (`PSYNC <replid> <offset>`).
- Add automatic replica reconnection with exponential backoff.
- Enforce `replica-read-only` on replicas.
- Report lag and connected replica details in `INFO replication`.

## Stage 7 — Security (AUTH, ACL, TLS) & Monitoring
- Implement `AclManager` (`AUTH`, `ACL LIST`, `ACL SETUSER`, `ACL DELUSER`, `ACL WHOAMI`, `ACL CAT`), salted SHA-256 password hashing, per-user command category permissions, auth rate limiting, and audit logging.
- Add optional TLS listener support via JSSE keystore config (`--tls-port`, `--tls-keystore`, `--tls-keystore-password`).
- Expose real metrics via `INFO`, `INFO MEMORY`, `INFO REPLICATION`, `INFO PERSISTENCE`, `INFO STATS`, `CLIENT LIST`, `CLIENT INFO`, `SLOWLOG GET`, `CONFIG GET`/`SET`.

## Stage 8 — Testing, Benchmarking, CI/CD, Deployment & Final Report
- Expand JUnit 5 test suite covering every subsystem, crash recovery, fuzzing, concurrency, replication, and security.
- Add reproducible Java benchmark runner (`RedisBenchmark.java`) measuring real throughput and P50/P95/P99 latency.
- Add GitHub Actions CI workflow (`.github/workflows/ci.yml`).
- Harden `Dockerfile`, `docker-compose.yml`, and `k8s/redis-deployment.yaml` (probes, resource limits, PVC).
- Update `README.md` and write `docs/FINAL_ENGINEERING_REPORT.md`.
