# Concurrency and Reliability Report

## Locking Hierarchy (Enforced After Audit Fixes)
Strict lock ordering across the entire engine:
1. `store.getMutationLock()` (outermost — single-writer gate for state mutations, `MULTI`/`EXEC` + `WATCH`, AOF append, and snapshot/rewrite capture)
2. `aofEngine.writeLock` (inner — serializes `FileChannel` appends and rewrite buffer swaps)
3. `replicationManager.backlogLock` (inner — serializes circular backlog appends and offset increments)

No path acquires `aofEngine.writeLock` or `backlogLock` before `store.getMutationLock()`. The P0 lock-order inversion in `AofEngine.rewriteInBackground()` / `rewriteSync()` was eliminated.

## Blocking Commands (`BLPOP` / `BRPOP`)
- **Pre-audit defect (P0):** `BLPOP`/`BRPOP` held `store.getMutationLock()` while blocking on `CompletableFuture.get(timeout)`, deadlocking `RPUSH`/`LPUSH` and halting all writes server-wide.
- **Post-audit fix:** `BLPOP`/`BRPOP` acquire `mutationLock` only to check/register the waiter, release it while blocked, and re-acquire it briefly *after* popping to log deterministic `LPOP`/`RPOP` to AOF and replication. Verified by `AdversarialAuditTest.blpopDoesNotDeadlockOtherWritesOrRpush`.

## Transaction Semantics (`MULTI` / `EXEC` / `WATCH`)
- `WATCH` checks key version counters (`AtomicLong`) inside `store.getMutationLock()` immediately before executing all queued commands atomically.
- Verified with 6 concurrent clients running optimistic CAS increment loops (`90/90` exact final count, zero lost updates).
- Following Redis semantics, runtime errors inside `EXEC` do not roll back previously applied commands in the same transaction.

## Durability Contract
- `appendfsync always`: `FileChannel.force(true)` before client ACK.
- `appendfsync everysec`: appended to OS page cache immediately, background `force(false)` every 1 second (~1s crash loss window).
- `appendfsync no`: OS page cache decides flush timing.
- Caveat (D-03): if `AofEngine.append()` throws `IOException` after memory mutation, memory is not rolled back; an error is returned to the client and logged at `ERROR` level.
