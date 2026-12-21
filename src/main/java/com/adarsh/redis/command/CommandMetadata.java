package com.adarsh.redis.command;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Command metadata registry defining write/read flags and ACL permission categories.
 */
public final class CommandMetadata {

    public record Meta(String name, boolean write, boolean admin, Set<String> categories) {
    }

    private static final Map<String, Meta> REGISTRY = new HashMap<>();

    static {
        // Connection / Auth
        reg("PING", false, false, "connection");
        reg("ECHO", false, false, "connection");
        reg("QUIT", false, false, "connection");
        reg("AUTH", false, false, "connection");
        reg("COMMAND", false, false, "connection");
        reg("CLIENT", false, true, "admin", "connection");

        // Strings
        reg("GET", false, false, "read");
        reg("MGET", false, false, "read");
        reg("STRLEN", false, false, "read");
        reg("GETRANGE", false, false, "read");
        reg("SET", true, false, "write");
        reg("SETNX", true, false, "write");
        reg("MSET", true, false, "write");
        reg("GETSET", true, false, "write");
        reg("GETDEL", true, false, "write");
        reg("GETEX", true, false, "write");
        reg("APPEND", true, false, "write");
        reg("SETRANGE", true, false, "write");
        reg("INCR", true, false, "write");
        reg("INCRBY", true, false, "write");
        reg("INCRBYFLOAT", true, false, "write");
        reg("DECR", true, false, "write");
        reg("DECRBY", true, false, "write");

        // Keys & Expiry
        reg("DEL", true, false, "write");
        reg("EXISTS", false, false, "read");
        reg("TYPE", false, false, "read");
        reg("KEYS", false, false, "read");
        reg("SCAN", false, false, "read");
        reg("DBSIZE", false, false, "read");
        reg("RANDOMKEY", false, false, "read");
        reg("RENAME", true, false, "write");
        reg("RENAMENX", true, false, "write");
        reg("FLUSHDB", true, true, "write", "admin");
        reg("TTL", false, false, "read");
        reg("PTTL", false, false, "read");
        reg("EXPIRE", true, false, "write");
        reg("PEXPIRE", true, false, "write");
        reg("EXPIREAT", true, false, "write");
        reg("PEXPIREAT", true, false, "write");
        reg("EXPIRETIME", false, false, "read");
        reg("PEXPIRETIME", false, false, "read");
        reg("PERSIST", true, false, "write");

        // Lists
        reg("LPUSH", true, false, "write");
        reg("RPUSH", true, false, "write");
        reg("LPOP", true, false, "write");
        reg("RPOP", true, false, "write");
        reg("LSET", true, false, "write");
        reg("LREM", true, false, "write");
        reg("LTRIM", true, false, "write");
        reg("LLEN", false, false, "read");
        reg("LRANGE", false, false, "read");
        reg("LINDEX", false, false, "read");
        reg("BLPOP", true, false, "write");
        reg("BRPOP", true, false, "write");

        // Hashes
        reg("HSET", true, false, "write");
        reg("HMSET", true, false, "write");
        reg("HDEL", true, false, "write");
        reg("HINCRBY", true, false, "write");
        reg("HINCRBYFLOAT", true, false, "write");
        reg("HGET", false, false, "read");
        reg("HMGET", false, false, "read");
        reg("HGETALL", false, false, "read");
        reg("HEXISTS", false, false, "read");
        reg("HLEN", false, false, "read");
        reg("HKEYS", false, false, "read");
        reg("HVALS", false, false, "read");

        // Sets
        reg("SADD", true, false, "write");
        reg("SREM", true, false, "write");
        reg("SPOP", true, false, "write");
        reg("SMEMBERS", false, false, "read");
        reg("SISMEMBER", false, false, "read");
        reg("SCARD", false, false, "read");
        reg("SINTER", false, false, "read");
        reg("SUNION", false, false, "read");
        reg("SDIFF", false, false, "read");
        reg("SRANDMEMBER", false, false, "read");

        // Sorted Sets
        reg("ZADD", true, false, "write");
        reg("ZREM", true, false, "write");
        reg("ZINCRBY", true, false, "write");
        reg("ZPOPMIN", true, false, "write");
        reg("ZPOPMAX", true, false, "write");
        reg("ZSCORE", false, false, "read");
        reg("ZRANK", false, false, "read");
        reg("ZREVRANK", false, false, "read");
        reg("ZRANGE", false, false, "read");
        reg("ZCARD", false, false, "read");
        reg("ZCOUNT", false, false, "read");
        reg("ZRANGEBYSCORE", false, false, "read");

        // Transactions
        reg("MULTI", false, false, "transaction");
        reg("EXEC", false, false, "transaction");
        reg("DISCARD", false, false, "transaction");
        reg("WATCH", false, false, "transaction");
        reg("UNWATCH", false, false, "transaction");

        // Pub/Sub
        reg("SUBSCRIBE", false, false, "pubsub");
        reg("UNSUBSCRIBE", false, false, "pubsub");
        reg("PUBLISH", false, false, "pubsub");

        // Replication
        reg("REPLCONF", false, false, "replication");
        reg("PSYNC", false, false, "replication");
        reg("WAIT", false, false, "replication");

        // Persistence & Server / Admin
        reg("SAVE", false, true, "admin");
        reg("BGSAVE", false, true, "admin");
        reg("BGREWRITEAOF", false, true, "admin");
        reg("LASTSAVE", false, false, "read");
        reg("MEMORY", false, false, "read");
        reg("INFO", false, false, "read", "admin");
        reg("CONFIG", false, true, "admin");
        reg("SLOWLOG", false, true, "admin");
        reg("ACL", false, true, "admin");
    }

    private CommandMetadata() {
    }

    private static void reg(String name, boolean write, boolean admin, String... cats) {
        REGISTRY.put(name, new Meta(name, write, admin, Set.of(cats)));
    }

    public static Meta get(String upperName) {
        return REGISTRY.get(upperName);
    }

    public static Map<String, Meta> all() {
        return Collections.unmodifiableMap(REGISTRY);
    }
}
