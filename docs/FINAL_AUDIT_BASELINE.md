# Final Audit Baseline

- **Date:** 2026-12-21
- **Repository:** `https://github.com/adarshh025/REDIS_in-JAVA`
- **Audit branch:** `feat/engine-upgrade`
- **Audited commit:** `21aa2e6264ac0cf37d1e3098a7fd829a71ec2f9a`
- **Main branch:** `aa78bc2e11a1b64a1650e7ec7f16573674ff4fbd` (untouched)
- **Working tree:** Clean prior to audit edits
- **Runtime:** OpenJDK Temurin 17.0.20.1, Apache Maven 3.9.6, Windows 11
- **Docker CLI:** Not installed (`NOT RUN` for live container build/compose)
- **Baseline `mvn clean test`:** Exit code `0`, 29 tests run, 0 failures, 0 errors, 0 skipped
- **Baseline `mvn clean package`:** Exit code `0`, `target/redis-in-java.jar` built cleanly

## Comparison Against Existing Docs
- `docs/FINAL_ENGINEERING_REPORT.md` claimed atomic `MULTI`/`EXEC`, strict single-writer ordering, `noeviction` OOM enforcement, AUTH rate limiting, and zero deadlocks.
- **Disproven claims found by adversarial source inspection:**
  1. **[P0] Deadlock in `BLPOP`/`BRPOP`:** `CommandDispatcher` holds `store.getMutationLock()` while blocking on `waiter.future.get(timeout)`, starving `RPUSH`/`LPUSH` and freezing all writes server-wide.
  2. **[P0] Lock-order inversion in `AofEngine`:** `CommandDispatcher` acquires `store.mutationLock -> aof.writeLock`, while `AofEngine.rewriteInBackground()` / `rewriteSync()` acquires `aof.writeLock -> store.mutationLock`.
  3. **[P0] `noeviction` OOM data corruption:** `InMemoryStore` inserts/updates entries in `data` *before* calling `enforceMemoryPolicy()`, so failing writes return `-OOM` yet persist in memory.
  4. **[P1] `SET k v GET` data loss / replication divergence:** `CommandDispatcher` suppresses AOF logging and replication propagation whenever `response.isNull()`, skipping `SET k v GET` on newly created keys.
  5. **[P1] AUTH rate-limit bypass:** `AclManager` keys rate-limit buckets by `ip:ephemeralPort` instead of IP address alone, so reconnecting opens a fresh bucket every time.
  6. **[P1] Plaintext password leak in `SLOWLOG`:** `SLOWLOG` redacts `AUTH` but records `ACL SETUSER <user> ><password>` verbatim.
  7. **[P1/P2] Weak password hash:** `AclManager` used single-round salted SHA-256 rather than a slow KDF (`PBKDF2WithHmacSHA256`).
  8. **[P2] Minor edge cases:** `SortedSet` does not normalize `-0.0` to `+0.0`; `EX`/`PX` TTL math in `handleSet` can silently overflow `long`; `SUBSCRIBE`/`UNSUBSCRIBE` inside `MULTI` should fail cleanly instead of queuing an unexecutable command.
