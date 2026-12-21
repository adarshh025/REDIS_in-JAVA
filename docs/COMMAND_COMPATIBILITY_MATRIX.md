# Command Compatibility Matrix

| Command | Implemented | Tested | Behaviour Verified | Known Limitation |
|---|---|---|---|---|
| `PING`, `ECHO`, `QUIT` | Yes | Yes | Yes | None |
| `AUTH`, `ACL` | Yes | Yes | Yes | No `~keypattern` rules; ACLs not persisted to disk |
| `COMMAND` | Yes | Partial | Yes (`COUNT`) | Returns empty array for full metadata list |
| `CLIENT` | Yes | Partial | Yes (`LIST/INFO/ID/GETNAME/SETNAME`) | No `CLIENT KILL` / `PAUSE` |
| `CONFIG` | Yes | Partial | Yes (`GET`/`SET`) | Only safe runtime parameters writable |
| `SLOWLOG` | Yes | Yes | Yes (`GET`/`LEN`/`RESET`) | Passwords redacted for `AUTH` & `ACL SETUSER` |
| `INFO` | Yes | Yes | Yes (sectioned) | Subset of C Redis fields |
| `SET` | Yes | Yes | Yes (`EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL`) | Relative `EX`/`PX` logged verbatim to AOF |
| `SETNX`, `GET`, `MGET`, `MSET` | Yes | Yes | Yes | `noeviction` pre-checks `SET`/`MSET`/`APPEND` |
| `GETSET`, `GETDEL`, `GETEX` | Yes | Partial | Yes | `GETEX` returns value and updates TTL |
| `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE` | Yes | Yes | Yes | `SETRANGE` post-checks `noeviction` (D-01) |
| `INCR`, `INCRBY`, `INCRBYFLOAT`, `DECR`, `DECRBY` | Yes | Yes | Yes | Overflow returns `ERR` |
| `DEL`, `EXISTS`, `TYPE`, `KEYS`, `SCAN` | Yes | Yes | Yes | `SCAN` uses sorted snapshot index cursor |
| `DBSIZE`, `RANDOMKEY`, `RENAME`, `RENAMENX`, `FLUSHDB` | Yes | Yes | Yes | `FLUSHDB` does not cancel blocked waiters |
| `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST` | Yes | Yes | Yes | Relative expiry replay drift (D-02) |
| `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE` | Yes | Yes | Yes | Post-checks `noeviction` (D-01) |
| `LINDEX`, `LSET`, `LREM`, `LTRIM` | Yes | Yes | Yes | Negative indexes supported |
| `BLPOP`, `BRPOP` | Yes | Yes | Yes | Single-key only; lock-free wait, replicates `LPOP`/`RPOP` |
| `HSET`, `HMSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT` | Yes | Yes | Yes | Post-checks `noeviction` (D-01) |
| `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SINTER`, `SUNION`, `SDIFF`, `SPOP`, `SRANDMEMBER` | Yes | Yes | Yes | Post-checks `noeviction` (D-01) |
| `ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZCARD`, `ZCOUNT`, `ZRANGEBYSCORE`, `ZINCRBY`, `ZPOPMIN`, `ZPOPMAX` | Yes | Yes | Yes | `-0.0` normalized to `+0.0`; no `ZRANGE ... REV/BYSCORE` flags |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | Yes | Yes | Yes | No rollback on runtime errors (matches Redis) |
| `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` | Yes | Yes | Yes | No `PSUBSCRIBE`/`PUNSUBSCRIBE`; rejected inside `MULTI` |
| `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE` | Yes | Yes | Yes | Uses native `RDBJ` v1 binary snapshot |
| `MEMORY` | Yes | Partial | Yes (`USAGE`/`STATS`) | Logical bytes estimate, distinct from JVM heap |
| `REPLCONF`, `PSYNC`, `WAIT` | Yes | Yes | Yes | Real `RDBJ` snapshot sync + circular backlog |
| Streams, HyperLogLog, Bitmaps, Geo, Lua, RESP3 | No | No | Unsupported | Documented future work |
