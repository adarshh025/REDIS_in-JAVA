# Hardening Test Matrix

| Finding / Area | Regression Test | What Is Verified | Status |
|---|---|---|---|
| D-01: `LPUSH`, `RPUSH`, `LSET`, `LPOP` | `DataIntegrityHardeningTest.exactBoundaryAndRejectionAcrossAllCollectionMutations` | Exact equal-to-limit succeeds; 1 byte over rejects with `OOM`; original list, bytes, and version unchanged; shrinking reclaims bytes | Pass |
| D-01: `HSET`, `HDEL`, `HINCRBY`, `HINCRBYFLOAT` | `DataIntegrityHardeningTest.exactBoundaryAndRejectionAcrossAllCollectionMutations` | Exact rejection before mutation; duplicate overwrite delta; `HDEL` shrink frees exact bytes | Pass |
| D-01: `SADD`, `ZADD`, `ZINCRBY` | `DataIntegrityHardeningTest.exactBoundaryAndRejectionAcrossAllCollectionMutations` | New set/zset rejected with zero ghost keys (`type == none`) | Pass |
| D-01: `SETRANGE`, `INCRBY`, `INCRBYFLOAT`, `RENAME`, `RENAMENX` | `DataIntegrityHardeningTest.exactBoundaryAndRejectionAcrossAllCollectionMutations` | Rejected cleanly without dropping or mutating original key | Pass |
| D-01: AOF & replication isolation on `OOM` | `DataIntegrityHardeningTest.rejectedNoEvictionWriteDoesNotEnterAofOrReplication` | Failed `RPUSH` adds 0 bytes to AOF and 0 bytes to replication offset | Pass |
| D-02: Absolute TTL encoding (`SET EX/PX`, `EXPIRE`, `GETEX`) | `DataIntegrityHardeningTest.relativeTtlsPersistAsAbsoluteAndRespectOfflineElapsedTime` | AOF stores `PXAT`/`PEXPIREAT` only; never relative `EX`/`PX`/`EXPIRE`; overflow rejected | Pass |
| D-02: Offline expiry, TTL update, `PERSIST`, replay-mode deferral | `DataIntegrityHardeningTest.relativeTtlsPersistAsAbsoluteAndRespectOfflineElapsedTime` | Deterministic `MutableClock` advances +6s/+10s; extended TTL survives replay; expired keys absent | Pass |
| D-02: Snapshot + AOF + truncated tail | `DataIntegrityHardeningTest.snapshotPlusSubsequentAofUpdatesAndTruncatedTail` | Snapshot loads valid keys, drops expired keys, replays `PERSIST`, stops cleanly at truncated tail | Pass |
| D-03: Append failure rollback & degraded mode | `DataIntegrityHardeningTest.aofAppendAndFsyncFailuresRollBackMemoryBlockReplicationAndDisableWrites` | Returns `MISCONF`, restores memory, skips replication, rejects subsequent writes, exposes `aof_write_disabled:1` | Pass |
| D-03: `ALWAYS` fsync failure | `DataIntegrityHardeningTest.aofAppendAndFsyncFailuresRollBackMemoryBlockReplicationAndDisableWrites` | Returns `MISCONF`, rolls back memory, skips replication, enters degraded mode | Pass |
| D-03: `EVERYSEC` periodic fsync failure | `DataIntegrityHardeningTest.aofAppendAndFsyncFailuresRollBackMemoryBlockReplicationAndDisableWrites` | Marks `aof_last_write_status:err` and `writeDisabled=true` | Pass |
| D-03: `MULTI`/`EXEC` batch AOF failure | `DataIntegrityHardeningTest.multiExecRollsBackEntireBatchOnAofFailureAndHandlesNoEviction` | Entire batch rolled back in memory; zero commands propagated; returns `MISCONF` | Pass |
| D-03: Rewrite failure isolation | `DataIntegrityHardeningTest.multiExecRollsBackEntireBatchOnAofFailureAndHandlesNoEviction` | Live AOF intact; `rewriteInProgress=false`; `lastRewriteStatus=err`; writes stay enabled | Pass |
| Stage 4: `MULTI`/`EXEC` + `noeviction` | `DataIntegrityHardeningTest.transactionWithNoEvictionRejectsOnlyOverLimitCommand` | Valid overwrite succeeds while over-limit new key returns `OOM` without mutating | Pass |
| Existing 36 tests (all suites) | Full Maven Surefire suite | Zero regressions across codec, storage, eviction, persistence, transactions, replication, security, adversarial audit | Pass |
