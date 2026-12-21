# Data-Integrity Guarantees

## Memory Accounting & `noeviction`
- All growing mutations across `STRING`, `LIST`, `HASH`, `SET`, `ZSET`, and `RENAME`/`RENAMENX` compute exact byte deltas using shared `MemoryEstimator` constants *before* modifying `data` or `keyVersions`.
- Under `maxmemory-policy noeviction`, any mutation whose projected logical usage exceeds `maxmemory` fails with `-OOM` leaving stored data, version counters, AOF, and replication streams completely unchanged.
- Shrinking mutations (`DEL`, `LPOP`, `RPOP`, `LREM`, `LTRIM`, `HDEL`, `SREM`, `SPOP`, `ZREM`, `ZPOPMIN`, `ZPOPMAX`, `FLUSHDB`) always succeed and immediately reclaim tracked logical bytes.
- Newly written keys are protected from self-eviction during their own insertion whenever other eligible eviction candidates exist.

## Timestamp & Expiration Semantics
- **Canonical storage unit:** absolute UTC epoch milliseconds (`expiresAtMillis`, `-1L` means no expiration).
- **Persistence & replication wire form:**
  - `SET` with any expiry -> `SET <key> <value> PXAT <absEpochMs>`
  - `EXPIRE` / `PEXPIRE` / `EXPIREAT` / `PEXPIREAT` / `GETEX` (with expiry) -> `PEXPIREAT <key> <absEpochMs>` (or `DEL <key>` if deadline already elapsed)
  - `PERSIST` / `GETEX PERSIST` -> `PERSIST <key>`
- **Offline time:** Elapsed offline wall-clock time naturally reduces remaining TTL on restart; expired keys are immediately absent after recovery.
- **Replay deferral:** `RecoveryManager` enables `store.setReplayMode(true)` during AOF replay so earlier short deadlines cannot delete a key before subsequent `PEXPIREAT`/`PERSIST` commands are replayed, then calls `store.evictExpiredKeys()` once replay completes.

## Single-Writer Ordering
- Strict lock order everywhere: `store.getMutationLock() -> aofEngine.writeLock -> replicationManager.backlogLock`.
- Memory mutation, AOF append, and replication propagation occur in identical order under `store.getMutationLock()`.
- Blocking pops (`BLPOP`/`BRPOP`) never hold `mutationLock` while waiting; after popping, they acquire `mutationLock` briefly to append/replicate deterministic `LPOP`/`RPOP`.

## Non-Guarantees (Explicit Boundaries)
- Logical memory estimation tracks modeled byte overhead, not exact JVM object-header or GC heap usage.
- Wall-clock `System` time jumps (NTP backward/forward steps) affect epoch-millisecond deadlines.
- Native snapshot format (`RDBJ` v1) is not Redis C `.rdb` binary compatible.
