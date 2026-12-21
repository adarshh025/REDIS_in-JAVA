package com.adarsh.redis.storage;

/**
 * Stored value wrapper holding type, expiration timestamp, LRU/LFU access metadata,
 * and approximate logical memory size in bytes.
 */
public final class StoredEntry {

    public static final long NO_EXPIRY = -1L;

    private final DataType type;
    private final Object value;
    private final long expiresAtMillis;
    private volatile long lastAccessNanos;
    private volatile long accessCount;
    private volatile long estimatedBytes;

    public StoredEntry(DataType type, Object value, long expiresAtMillis) {
        this(type, value, expiresAtMillis, 0L);
    }

    public StoredEntry(DataType type, Object value, long expiresAtMillis, long estimatedBytes) {
        this.type = type;
        this.value = value;
        this.expiresAtMillis = expiresAtMillis;
        this.lastAccessNanos = System.nanoTime();
        this.accessCount = 1L;
        this.estimatedBytes = estimatedBytes;
    }

    public DataType getType() { return type; }
    public Object getValue() { return value; }
    public long getExpiresAtMillis() { return expiresAtMillis; }
    public long getLastAccessNanos() { return lastAccessNanos; }
    public long getAccessCount() { return accessCount; }
    public long getEstimatedBytes() { return estimatedBytes; }

    public void touch() {
        this.lastAccessNanos = System.nanoTime();
        if (this.accessCount < Long.MAX_VALUE) {
            this.accessCount++;
        }
    }

    public void setEstimatedBytes(long bytes) {
        this.estimatedBytes = Math.max(0L, bytes);
    }

    public boolean hasExpiry() {
        return expiresAtMillis != NO_EXPIRY;
    }

    public boolean isExpired(long nowMillis) {
        return expiresAtMillis != NO_EXPIRY && nowMillis >= expiresAtMillis;
    }
}
