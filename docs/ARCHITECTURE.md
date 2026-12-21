# Architecture

## High-Level Design

Redis-in-Java uses a **hybrid single-writer engine** with concurrent network I/O and background maintenance tasks, keeping zero external runtime dependencies on Java 17:

```text
Clients (TCP / optional TLS)
        |
   RedisServer (bounded worker pool, maxClients, socket timeout)
        |
   ClientRegistry + RespParser (size/depth limits, byte counting)
        |
   CommandDispatcher (Auth/ACL -> PubSub -> Transaction -> CommandRegistry)
        |
   [Single-Writer ReentrantLock for Mutations & Atomic MULTI/EXEC]
     |            |              |                |
InMemoryStore  AofEngine   ReplicationManager  MemoryManager
 (String/List/  (ordered    (real snapshot +    (logical bytes +
  Hash/Set/      RESP log +  backlog + partial   8 eviction
  ZSet+SkipList  fsync +     resync + ACK/WAIT)  policies)
  + TTL + ver)   rewrite)
        |
   BackgroundTaskManager
     - Active expiration sampling
     - AOF everysec fsync scheduler
     - Async BGSAVE / BGREWRITEAOF
```

## Key Design Decisions

1. **Manual Dependency Injection (`Main.java`):** Keeps startup fast, explicit, and dependency-free.
2. **Single-Writer Lock for Ordering:** All mutating commands (and `MULTI`/`EXEC` blocks) acquire a dedicated write lock so memory state, `WATCH` verification, AOF append order, and replication propagation order are strictly consistent.
3. **Real Binary Snapshot Format (`RDBJ`):** Uses a custom, versioned, CRC32-checksummed binary format (`magic: "RDBJ"`, `version: 1`, typed records for `STRING`, `LIST`, `HASH`, `SET`, `ZSET`, plus expiration epoch millis and trailing CRC32 checksum). **Compatibility note:** this is *not* the official Redis C RDB binary format; it is documented honestly as a native Java snapshot format used for both disk persistence and master-to-replica full resynchronization.
4. **Durability Contract:**
   - `always`: command applied in memory -> appended to AOF -> `FileChannel.force(true)` -> ACK sent to client.
   - `everysec`: command applied in memory -> appended to AOF buffer/channel -> flushed and synced every 1s on background thread -> ACK sent after append (up to ~1s window on OS crash).
   - `no`: command applied in memory -> appended to OS page cache -> OS decides when to fsync.
5. **Logical Memory Accounting:** Tracks estimated bytes per key (key chars + payload + collection overhead) separately from JVM heap usage (`Runtime.totalMemory()/freeMemory()`).
6. **Security Defaults:** Default user permits local commands unless `requirepass` / ACL passwords are configured; TLS is opt-in via JSSE keystore flags. Password hashes use salted SHA-256 (`MessageDigest.isEqual` constant-time compare).
