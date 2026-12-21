package com.adarsh.redis.config;

import java.util.Locale;

/**
 * Supported memory eviction policies matching Redis naming.
 */
public enum EvictionPolicy {
    NOEVICTION("noeviction"),
    ALLKEYS_LRU("allkeys-lru"),
    ALLKEYS_LFU("allkeys-lfu"),
    VOLATILE_LRU("volatile-lru"),
    VOLATILE_LFU("volatile-lfu"),
    ALLKEYS_RANDOM("allkeys-random"),
    VOLATILE_RANDOM("volatile-random"),
    VOLATILE_TTL("volatile-ttl");

    private final String redisName;

    EvictionPolicy(String redisName) {
        this.redisName = redisName;
    }

    public String getRedisName() {
        return redisName;
    }

    public static EvictionPolicy fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("Eviction policy cannot be null");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (EvictionPolicy policy : values()) {
            if (policy.redisName.equals(normalized)) {
                return policy;
            }
        }
        throw new IllegalArgumentException("ERR Unsupported maxmemory-policy: " + value);
    }
}
