package com.adarsh.redis.storage;

/**
 * Holds a stored value along with its type and optional expiration timestamp in epoch milliseconds.
 */
public final class StoredEntry {

    public static final long NO_EXPIRY = -1L;

    private final DataType type;
    private final Object value;
    private final long expiresAtMillis;

    public StoredEntry(DataType type, Object value, long expiresAtMillis) {
        this.type = type;
        this.value = value;
        this.expiresAtMillis = expiresAtMillis;
    }

    public DataType getType() {
        return type;
    }

    public Object getValue() {
        return value;
    }

    public long getExpiresAtMillis() {
        return expiresAtMillis;
    }

    public boolean isExpired(long nowMillis) {
        return expiresAtMillis != NO_EXPIRY && nowMillis >= expiresAtMillis;
    }
}
