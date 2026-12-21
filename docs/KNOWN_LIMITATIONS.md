# Known Limitations

1. **Native snapshot format (`RDBJ` v1):** CRC32-checksummed binary snapshot format is native to Redis-in-Java and is **not** binary-compatible with Redis C `.rdb` files.
2. **Thread-per-client networking:** Uses a bounded `ThreadPoolExecutor` rather than Java NIO `Selector` event loops. Tested up to 100 concurrent active clients (`120,281 ops/s`), but not designed for 10,000+ idle connections.
3. **Partial `noeviction` pre-check coverage (D-01):** `set`, `setWithOptions`, `mset`, and `append` check `maxmemory` *before* mutating under `noeviction`. Collection commands (`rpush`, `lpush`, `hset`, `sadd`, `zadd`, `setRange`, `incrBy`) still check immediately after mutation.
4. **Relative TTL drift in AOF/replication (D-02):** Live `EX`/`PX` commands are logged verbatim rather than converted to `PEXPIREAT`. (`BGREWRITEAOF` emits absolute `PEXPIREAT`.)
5. **AOF write-failure rollback (D-03):** On `IOException` during `AofEngine.append()`, the in-memory mutation is not reverted; an error is loudly logged and returned.
6. **Unsupported Redis features:** RESP3, Streams (`XADD`/`XREAD`), HyperLogLog, Bitmaps, Geospatial, Lua scripting (`EVAL`), pattern Pub/Sub (`PSUBSCRIBE`), `~keypattern` ACL rules, ACL persistence to disk, Sentinel failover, Cluster sharding, and Prometheus/OpenTelemetry exporters.
7. **Unrun environment validations:** Docker (`docker build`, `docker compose up`), live Kubernetes deployment, live TLS keystore handshake test, and live C Redis differential tests were **NOT RUN** in this Windows environment.
