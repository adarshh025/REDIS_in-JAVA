# Stage 0: Repository Audit

Date: 2026-12-21  
Branch: `feat/engine-upgrade` (branched from `main` at `aa78bc2`)  
Baseline Build: `mvn -q test` — **13/13 tests passing** (`RespCodecTest`: 6, `RedisServerIntegrationTest`: 4, `InMemoryStoreTest`: 3).

## Environment Verification
- **Java:** OpenJDK Temurin 17.0.20.1
- **Maven:** Apache Maven 3.9.6
- **Git:** 2.54.0.windows.1
- **Docker:** Not installed in this environment (container builds cannot be executed locally; Docker/K8s files will be statically validated).

## Confirmed Source Inventory
15 main Java classes under `com.adarsh.redis`:
- `Main.java`
- `config/ServerConfig.java`
- `protocol/RespType.java`, `RespValue.java`, `RespParser.java`, `RespSerializer.java`
- `storage/DataType.java`, `StoredEntry.java`, `InMemoryStore.java`
- `command/CommandDispatcher.java`
- `server/ClientSession.java`, `RedisServer.java`
- `pubsub/PubSubBroker.java`
- `replication/ReplicationManager.java`, `ReplicaClient.java`

3 test classes:
- `RespCodecTest.java` (6 tests)
- `InMemoryStoreTest.java` (3 tests)
- `RedisServerIntegrationTest.java` (4 tests)

## Verified Defects & Engineering Risks

### High Severity
1. **Fake initial replication sync:** `ReplicationManager` sends a static Base64 empty RDB payload and `ReplicaClient` discards it (`parser.readRdbPayload()` result ignored). Any keys written before a replica connects are permanently missing on the replica.
2. **Non-atomic `MULTI`/`EXEC` + `WATCH`:** `executeTransaction()` validates `WATCH` versions and executes queued commands without a global write lock. Concurrent clients can interleave writes after passing `WATCH` checks.
3. **Replication ordering race:** `executeSingleCommand()` mutates memory first, then calls `replicationManager.propagateWrite()` outside the mutation lock. Concurrent writers can apply in order `A -> B` in memory while propagating `B -> A` to replicas.
4. **No persistence or crash recovery:** Zero AOF logging, zero snapshot serialization/deserialization, no durability policy.
5. **Unbounded networking & parser resources:** `Executors.newCachedThreadPool()` allows unlimited threads; `RespParser` has no max line length, max bulk string length, max array size, or max nesting depth.

### Medium Severity
6. **Limited data structures & commands:** Only Strings and Lists exist; missing Hashes, Sets, Sorted Sets, and ~50 common Redis commands (`MGET`, `MSET`, `SETNX`, `DECR`, `APPEND`, `RENAME`, `SCAN`, `TTL`, `PERSIST`, `DBSIZE`, etc.).
7. **No memory limits or eviction:** No `maxmemory`, no logical memory accounting, no LRU/LFU/random/TTL eviction policies.
8. **No replica read-only enforcement, partial resync, or reconnection:** Replicas accept writes, have no backlog for `PSYNC <id> <offset>`, and exit permanently if the master link drops.
9. **No security or auth:** No `AUTH`, no ACL users/permissions, no TLS option.
10. **No observability:** No real command counters, slowlog, client list/info, memory stats, or persistence/eviction counters.

### Low Severity
11. **Configuration rigidity:** Only `--port` and `--replicaof` CLI args; no config file or environment variable support; unknown CLI flags silently ignored.
12. **Logging:** Uses raw `System.out.println` / `System.err.println` instead of structured logging.
13. **Deployment gaps:** Kubernetes manifest lacks readiness/liveness probes, resource requests/limits, and PersistentVolumeClaim; no GitHub Actions CI workflow.
