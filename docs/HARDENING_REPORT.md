# Final Data-Integrity Hardening Report

- **Repository:** `https://github.com/adarshh025/REDIS_in-JAVA`
- **Branch:** `feat/engine-upgrade` (`main` untouched at `aa78bc2`)
- **Baseline commit:** `18444b6305a22f3798c24dcf0a675e64b52d1112`
- **Build & Test:** `mvn clean test` (pass), `mvn clean package` (pass), repeat `mvn -q test` (pass)
- **Compiler:** 30 main source files + 10 test source files, Java 17, **zero warnings**
- **Tests:** **43 run, 0 failed, 0 errors, 0 skipped** (all 36 prior tests preserved + 7 new hardening tests)

## Resolved Deferred Findings

### D-01 — Collection Mutation Correctness Under `noeviction`
- **Original root cause:** Only `set`, `setWithOptions`, `mset`, and `append` checked `maxmemory` before mutating under `noeviction`. Collection and remaining string/key mutations (`rpush`, `lpush`, `lset`, `hset`, `hincrBy`, `hincrByFloat`, `sadd`, `zadd`, `zincrBy`, `setRange`, `incrBy`, `incrByFloat`, `rename`, `renameNx`) mutated memory first and called `enforceMemoryPolicy()` afterward.
- **Implementation change:** Shared exact layout constants in `MemoryEstimator` (`ENTRY_OVERHEAD`, `COLLECTION_BASE`, `HASH_BASE`, `ZSET_BASE`, `ELEMENT_OVERHEAD`, `ZSET_ELEMENT_OVERHEAD`). Updated every growing mutation in `InMemoryStore` to compute its exact projected byte delta and call `checkNoEvictionLimit(delta)` *before* creating any entry, altering any collection, or bumping any version counter. Duplicate members in `SADD`, score updates in `ZADD`, duplicate keys in `MSET`, and field overwrites in `HSET` are accounted precisely. Protected the mutated key from self-eviction via `enforceMemoryPolicy(key)`.
- **Verification:** Exact equal-to-limit and 1-byte-over-limit boundary tests across lists, hashes, sets, sorted sets, strings, and renames verified in `DataIntegrityHardeningTest.exactBoundaryAndRejectionAcrossAllCollectionMutations` and `rejectedNoEvictionWriteDoesNotEnterAofOrReplication`.
- **Remaining limitation:** Logical memory accounting remains an estimate of Java object layout (not exact JVM heap bytes including GC metadata).

### D-02 — Relative TTL Persistence & Recovery Consistency
- **Original root cause:** Live `SET ... EX/PX`, `EXPIRE`, `PEXPIRE`, and `GETEX` commands logged relative TTLs to AOF and propagated relative TTLs to replicas. In addition, `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`GETEX` lacked `Math.multiplyExact`/`Math.addExact` overflow checks. During hardening, a second critical defect was discovered: AOF replay lazily deleted keys whose earlier deadline had passed before later `PEXPIREAT` or `PERSIST` records in the same AOF could extend or clear them!
- **Implementation change:**
  - Injected `java.time.Clock` into `InMemoryStore` (default `Clock.systemUTC()`).
  - Converted every TTL-bearing mutating command (`SET`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `GETEX`, `PERSIST`) into canonical absolute timestamps (`PXAT`, `PEXPIREAT`, `PERSIST`, or `DEL` if already past) for both AOF and replication.
  - Added overflow protection (`Math.multiplyExact`/`Math.addExact`) across all TTL commands.
  - Added `replayMode` inside `InMemoryStore` + `RecoveryManager` so lazy expiration is deferred during AOF replay and executed deterministically right after replay completes.
- **Verification:** `DataIntegrityHardeningTest.relativeTtlsPersistAsAbsoluteAndRespectOfflineElapsedTime` and `snapshotPlusSubsequentAofUpdatesAndTruncatedTail` (using deterministic `MutableClock`, zero arbitrary sleeps).
- **Remaining limitation:** Sub-millisecond TTL precision is not supported (epoch milliseconds only); clock jumps on the host OS affect wall-clock expiration.

### D-03 — AOF Write-Failure Consistency
- **Original root cause:** `AofEngine.append()` operated directly on `FileChannel` with no fault-injection abstraction, no partial-write truncation, no pre-image rollback in `CommandDispatcher`, and no degraded write-disabled mode on append/fsync failure.
- **Implementation change:**
  - Extracted `AofStorage` interface + `FileChannelAofStorage` implementation with truncate-on-partial-write recovery (`channel.truncate(startPos)`).
  - Added `AofEngine.appendBatch()` (contiguous single buffer for `MULTI`/`EXEC`), `writeDisabled` degraded mode, `lastError`, and `runFsyncNow()`.
  - Added pure-in-memory pre-image capture/restore (`captureKey`, `captureAllKeys`, `restoreKeys`, `restoreAllKeys`) in `InMemoryStore`.
  - Updated `CommandDispatcher` to:
    1. Reject writes immediately with `MISCONF` when `aofEngine.isWriteDisabled()`.
    2. Roll back touched key(s) (or entire store for `FLUSHDB` / non-`noeviction` evictions) on `AofPersistenceException`.
    3. Skip replication propagation when AOF append/fsync fails.
    4. Batch all canonical write commands in `MULTI`/`EXEC` into one `appendBatch()` call and roll back the entire batch on failure.
    5. Expose `aof_write_disabled` and `aof_last_error` in `INFO persistence`.
    6. Keep live AOF healthy and clear `rewriteInProgress` if `BGREWRITEAOF` / `rewriteSync` fails.
- **Verification:** `DataIntegrityHardeningTest.aofAppendAndFsyncFailuresRollBackMemoryBlockReplicationAndDisableWrites`, `multiExecRollsBackEntireBatchOnAofFailureAndHandlesNoEviction`, and `transactionWithNoEvictionRejectsOnlyOverLimitCommand`.
- **Remaining limitation:** If `FileChannel.force(true)` fails under `ALWAYS` after bytes already reached the OS page cache, in-memory rollback succeeds and the server halts further writes, but a subsequent OS crash before manual intervention could still replay the already-written record from the page cache. See [PERSISTENCE_FAILURE_SEMANTICS.md](PERSISTENCE_FAILURE_SEMANTICS.md).

## Final Verdict

**A. HARDENING COMPLETE — READY FOR FINAL MERGE REVIEW.**

All three deferred findings (D-01, D-02, D-03) plus the newly uncovered AOF replay-expiry defect are resolved, backed by deterministic regression tests, and verified across `mvn clean test`, `mvn clean package`, and a repeat `mvn -q test` run (43/43 passing, zero warnings).
