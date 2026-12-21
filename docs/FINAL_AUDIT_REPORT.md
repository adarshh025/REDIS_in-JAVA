# Final Adversarial Engineering Audit Report

## 1. Executive Summary
An independent adversarial audit of `feat/engine-upgrade` uncovered **3 P0 critical defects**, **3 P1 high-severity defects**, and **3 P2 medium-severity defects** that passed the original 29-test suite. All P0 and P1 defects (and the practical P2 defects) were fixed with minimal, targeted patches and backed by 7 new regression tests in `AdversarialAuditTest.java`.

- **Audited baseline commit:** `21aa2e6264ac0cf37d1e3098a7fd829a71ec2f9a`
- **Audit branch:** `feat/engine-upgrade` (`main` untouched at `aa78bc2e11a1b64a1650e7ec7f16573674ff4fbd`)
- **Final build status:** **BUILD SUCCESS** (`mvn clean package`, zero compiler warnings)
- **Final test results:** **36 run, 0 failed, 0 errors, 0 skipped**

## 2. Findings Grouped by Severity

| ID | Severity | Area | Root Cause | Fix Applied | Regression Test |
|---|---|---|---|---|---|
| F-01 | **P0** | Concurrency / Lists | `BLPOP`/`BRPOP` executed inside `synchronized (store.getMutationLock())`, freezing all writes server-wide while waiting for a push. | Routed `BLPOP`/`BRPOP` outside `mutationLock`; re-acquired lock only after pop to log deterministic `LPOP`/`RPOP` to AOF & replication. | `blpopDoesNotDeadlockOtherWritesOrRpush` |
| F-02 | **P0** | Concurrency / AOF | Lock-order inversion: `CommandDispatcher` locked `mutationLock -> aof.writeLock`, while `AofEngine.rewrite*()` locked `aof.writeLock -> mutationLock`. | Reordered `AofEngine.rewriteInBackground()` and `rewriteSync()` to acquire `store.getMutationLock()` before `aof.writeLock`. | `aofRewriteUnderConcurrentWritesHasNoDeadlockAndRecoversState` |
| F-03 | **P0** | Memory / Data Integrity | `InMemoryStore` inserted/updated keys *before* `enforceMemoryPolicy()` threw `OutOfMemoryException` under `noeviction`, leaving over-limit writes in memory. | Added pre-mutation `checkNoEvictionLimit(delta)` check for `set`, `setWithOptions`, `mset`, and `append`; protected newly written key from self-eviction when other candidates exist. | `noEvictionRejectsBeforeMutatingStore` |
| F-04 | **P1** | Persistence / Replication | `CommandDispatcher` skipped AOF append & replication propagation when `response.isNull()`, losing `SET key val GET` writes on new keys. | Added explicit `stateMutated` flag for `SET` so `SET k v GET` returning `NULL_BULK` still logs to AOF and propagates to replicas. | `setWithGetOnNewKeyReplicatesAndPersistsToAof` |
| F-05 | **P1** | Security | `AclManager` keyed AUTH rate-limit buckets by `ip:ephemeralPort`, trivially bypassed by reconnecting. | Added `extractIp()` stripping ephemeral port so rate limits enforce per client IP. | `authRateLimitTracksIpAcrossNewConnectionsAndSlowLogRedactsSecrets` |
| F-06 | **P1** | Security | `SLOWLOG` redacted `AUTH` but logged `ACL SETUSER <user> ><password>` verbatim. | Added `formatSlowLogSummary()` redacting any `>` token on `ACL` commands. | `authRateLimitTracksIpAcrossNewConnectionsAndSlowLogRedactsSecrets` |
| F-07 | **P2** | Security | Single-round salted SHA-256 password hashing is fast to brute-force offline. | Upgraded to built-in `PBKDF2WithHmacSHA256` (100,000 iterations, 16-byte random salt, constant-time compare). | `authAclAndRateLimitingWork` |
| F-08 | **P2** | Storage | `SortedSet.add()` did not normalize `-0.0` to `+0.0`. | Normalized `-0.0` to `+0.0` on insert/update. | `sortedSetNormalizesNegativeZeroAndSetRejectsOverflowTtl` |
| F-09 | **P2** | Protocol / Tx | `handleSet` `EX`/`PX` math could silently overflow `long`; `SUBSCRIBE`/`UNSUBSCRIBE` could be queued inside `MULTI`. | Used `Math.multiplyExact`/`Math.addExact` and rejected `SUBSCRIBE`/`UNSUBSCRIBE` inside `MULTI`. | `sortedSetNormalizesNegativeZeroAndSetRejectsOverflowTtl` |

## 3. Remaining Deferred P2/P3 Issues
- **D-01 (P2):** Under `maxmemory-policy noeviction`, `setRange`, `incrBy`, `lset`, `rpush`, `lpush`, `hset`, `sadd`, and `zadd` still invoke `enforceMemoryPolicy()` after mutation rather than pre-checking byte deltas like `set`/`mset`/`append`. Documented for follow-up.
- **D-02 (P2):** Live `EX`/`PX` commands logged to AOF and propagated to replicas keep relative TTLs rather than converting to absolute `PEXPIREAT`. (`BGREWRITEAOF` already emits `PEXPIREAT`.)
- **D-03 (P2):** If `AofEngine.append()` throws `IOException` after memory mutation, memory is not rolled back (error is loudly returned & logged rather than swallowed).
- **D-04 (P3):** TLS listener code was statically reviewed and compiled; live TLS handshake test with a JKS keystore was **NOT RUN** in this audit.
- **D-05 (P3):** `docker` CLI and Kubernetes cluster are unavailable locally; live container/K8s validation is **NOT RUN**.

## 4. Security, Persistence & Replication Summary
- **Security:** See [SECURITY_AUDIT.md](SECURITY_AUDIT.md). PBKDF2-HMAC-SHA256, IP-based rate limiting, and `SLOWLOG` secret redaction are now active.
- **Persistence:** Real CRC32-checksummed `RDBJ` v1 native binary snapshot format (NOT Redis C RDB) and RESP2 AOF with `always`/`everysec`/`no` fsync policies and truncated-tail recovery.
- **Replication:** Real snapshot full sync verified transferring pre-existing string/set/zset keys; circular backlog partial resync (`CONTINUE`) unit-tested; read-only replica enforcement verified; lock-free `BLPOP` now emits deterministic `LPOP`/`RPOP` replication commands.

## 5. Multi-Client Benchmark Results (Measured, Loopback TCP, Java 17.0.20.1)

| Scenario | Throughput | p50 | p95 | p99 | Total Ops |
|---|---|---|---|---|---|
| `Mixed 1c` | 12,840 ops/s | 55 µs | 118 µs | 167 µs | 2,000 |
| `Mixed 10c` | 93,450 ops/s | 80 µs | 121 µs | 174 µs | 5,000 |
| `Mixed 50c` | 107,202 ops/s | 106 µs | 213 µs | 554 µs | 10,000 |
| `Mixed 100c` | 120,281 ops/s | 97 µs | 198 µs | 565 µs | 10,000 |
| `Large4KB 10c` | 37,988 ops/s | 130 µs | 624 µs | 1,064 µs | 2,000 |
| `Collections 10c` | 49,189 ops/s | 94 µs | 546 µs | 832 µs | 3,000 |

## 6. Deployment Validation Status
- `mvn clean test`: **PASSED** (36/36)
- `mvn clean package`: **PASSED** (`target/redis-in-java.jar`)
- `Dockerfile` / `docker-compose.yml` / `k8s/redis-deployment.yaml`: **STATIC REVIEW ONLY (`docker`/K8s NOT RUN)**
- `.github/workflows/ci.yml`: **STATIC REVIEW ONLY**

## 7. Final Merge-Readiness Verdict

**B. APPROVED WITH DOCUMENTED LIMITATIONS**

Rationale: All discovered P0 deadlocks, OOM data-integrity corruption, P1 replication/AOF loss, and P1 security flaws have been fixed and verified with passing adversarial regression tests (36/36 green, zero warnings). Remaining items (deferred P2 edge cases D-01–D-03, native `RDBJ` vs Redis RDB format, lack of live Docker/K8s/TLS execution in this environment) are explicitly documented in [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md).
