# Redis in Java

A Redis-compatible in-memory database engine built from scratch in Java 17 with zero external runtime dependencies.

Author: Adarsh Aher ([@adarshh025](https://github.com/adarshh025))  
License: [MIT](LICENSE)

## Features

- **Networking & Protocol:** Bounded worker-pool TCP server (plus optional TLS via JSSE keystore) speaking RESP2 with inline command support, max request/bulk/array/depth limits, `maxclients` rejection, and `TCP_NODELAY`.
- **Data Structures:** Strings, Lists, Hashes, Sets, and Sorted Sets (backed by `HashMap` + Skip List).
- **Expiration & Memory Management:** Lazy + active TTL expiry, approximate logical memory accounting (distinct from JVM heap), `maxmemory` enforcement, and all 8 eviction policies (`noeviction`, `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl`).
- **Persistence & Recovery:** Real CRC32-checksummed binary snapshots (`RDBJ` v1 format, `SAVE`/`BGSAVE`/`LASTSAVE`), Append-Only File (`appendonly.aof`) with `always`/`everysec`/`no` fsync policies, truncated-tail recovery, and atomic `BGREWRITEAOF`.
- **Transactions:** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` executed atomically under a single-writer lock.
- **Pub/Sub:** `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`.
- **Replication:** Real snapshot full synchronization on `PSYNC` (transfers pre-existing keys), circular backlog partial resync (`CONTINUE`), automatic reconnect with exponential backoff, read-only replica enforcement, `REPLCONF ACK`, `WAIT`, and lag reporting in `INFO replication`.
- **Security & Observability:** `AUTH`, `ACL` (`LIST`, `SETUSER`, `DELUSER`, `WHOAMI`, `CAT`) with salted SHA-256 hashing and rate limiting, `CONFIG GET`/`SET`, `CLIENT LIST`/`INFO`/`ID`/`SETNAME`/`GETNAME`, `SLOWLOG`, `MEMORY USAGE`/`STATS`, and sectioned `INFO`.
- **Deployment & CI:** `Dockerfile`, `docker-compose.yml`, Kubernetes manifest with PVC/probes/limits in `k8s/`, and GitHub Actions workflow in `.github/workflows/ci.yml`.

## Supported Commands

- **Strings:** `SET` (`EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`/`GET`/`KEEPTTL`), `SETNX`, `GET`, `MGET`, `MSET`, `GETSET`, `GETDEL`, `GETEX`, `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE`, `INCR`, `INCRBY`, `INCRBYFLOAT`, `DECR`, `DECRBY`
- **Keys & TTL:** `DEL`, `EXISTS`, `TYPE`, `KEYS`, `SCAN`, `DBSIZE`, `RANDOMKEY`, `RENAME`, `RENAMENX`, `FLUSHDB`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`
- **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`, `LTRIM`, `BLPOP`, `BRPOP`
- **Hashes:** `HSET`, `HMSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`
- **Sets:** `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SINTER`, `SUNION`, `SDIFF`, `SPOP`, `SRANDMEMBER`
- **Sorted Sets:** `ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZCARD`, `ZCOUNT`, `ZRANGEBYSCORE`, `ZINCRBY`, `ZPOPMIN`, `ZPOPMAX`
- **Transactions / Pub/Sub:** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`
- **Persistence / Memory / Admin / Security / Replication:** `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE`, `MEMORY`, `INFO`, `CONFIG`, `CLIENT`, `SLOWLOG`, `COMMAND`, `AUTH`, `ACL`, `REPLCONF`, `PSYNC`, `WAIT`, `PING`, `ECHO`, `QUIT`

## Build, Test, and Run

```bash
mvn clean package
```

Start master with persistence and memory limit:

```bash
java -jar target/redis-in-java.jar --port 6379 --dir ./data --appendonly yes --appendfsync everysec --snapshot yes --maxmemory 256mb --maxmemory-policy allkeys-lru
```

Start read-only replica:

```bash
java -jar target/redis-in-java.jar --port 6380 --replicaof 127.0.0.1 6379 --replica-read-only yes
```

Run the included TCP benchmark:

```bash
java -cp "target/classes;target/test-classes" com.adarsh.redis.benchmark.RedisBenchmark 5000
```

Configuration can be supplied via `--config <file>`, `REDIS_*` environment variables (`REDIS_PORT`, `REDIS_BIND`, `REDIS_DIR`, `REDIS_APPENDONLY`, `REDIS_APPENDFSYNC`, `REDIS_MAXMEMORY`, `REDIS_MAXMEMORY_POLICY`, `REDIS_MAXCLIENTS`, `REDIS_REQUIREPASS`, `REDIS_LOGLEVEL`), or CLI flags.

## Notes & Known Limitations

- Snapshot format is a native Java CRC32-checksummed binary format (`RDBJ` v1), not Redis C's RDB binary format.
- Uses bounded thread-per-client networking rather than Java NIO Selector event loops.
- RESP3, Streams, Lua scripting, `PSUBSCRIBE`, Sentinel failover, and Cluster sharding are not implemented.

See [docs/PROJECT_AUDIT.md](docs/PROJECT_AUDIT.md), [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/IMPLEMENTATION_ROADMAP.md](docs/IMPLEMENTATION_ROADMAP.md), and [docs/FINAL_ENGINEERING_REPORT.md](docs/FINAL_ENGINEERING_REPORT.md) for full engineering documentation and measured benchmark results.

## Screenshots

### Live Master / Replica Demo (Windows Terminal Split Panes)
![Redis in Java live master and replica demo](docs/images/live-demo-win.png)

### Unit & Integration Tests (`mvn clean package`)
![Redis in Java Maven build and test results](docs/images/test-results-win.png)
