package com.adarsh.redis.storage;

/**
 * Supported Redis value types in the in-memory store.
 */
public enum DataType {
    STRING("string", (byte) 1),
    LIST("list", (byte) 2),
    HASH("hash", (byte) 3),
    SET("set", (byte) 4),
    ZSET("zset", (byte) 5);

    private final String redisName;
    private final byte snapshotTag;

    DataType(String redisName, byte snapshotTag) {
        this.redisName = redisName;
        this.snapshotTag = snapshotTag;
    }

    public String getRedisName() {
        return redisName;
    }

    public byte getSnapshotTag() {
        return snapshotTag;
    }

    public static DataType fromSnapshotTag(byte tag) {
        for (DataType t : values()) {
            if (t.snapshotTag == tag) {
                return t;
            }
        }
        throw new IllegalArgumentException("Unknown snapshot data type tag: " + tag);
    }
}
