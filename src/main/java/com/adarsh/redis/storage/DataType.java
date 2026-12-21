package com.adarsh.redis.storage;

/**
 * Supported value types in the in-memory store.
 */
public enum DataType {
    STRING("string"),
    LIST("list");

    private final String redisName;

    DataType(String redisName) {
        this.redisName = redisName;
    }

    public String getRedisName() {
        return redisName;
    }
}
