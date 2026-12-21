package com.adarsh.redis.storage;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;

/**
 * Computes approximate logical memory usage per key (distinct from JVM heap usage).
 * Layout constants are shared with InMemoryStore so pre-mutation noeviction projections
 * match post-mutation accounting to the exact byte.
 */
public final class MemoryEstimator {

    static final long ENTRY_OVERHEAD = 64L;
    static final long COLLECTION_BASE = 40L;
    static final long HASH_BASE = 64L;
    static final long ZSET_BASE = 96L;
    static final long ELEMENT_OVERHEAD = 32L;
    static final long ZSET_ELEMENT_OVERHEAD = 64L;

    private MemoryEstimator() {
    }

    @SuppressWarnings("unchecked")
    public static long estimateKey(String key, StoredEntry entry) {
        if (entry == null) {
            return 0L;
        }
        long bytes = ENTRY_OVERHEAD + stringBytes(key);
        Object val = entry.getValue();
        bytes += switch (entry.getType()) {
            case STRING -> stringBytes((String) val);
            case LIST, SET -> estimateCollection((Collection<String>) val);
            case HASH -> estimateMap((Map<String, String>) val);
            case ZSET -> estimateZSet((SortedSet) val);
        };
        return bytes;
    }

    public static long stringBytes(String s) {
        return s == null ? 0L : 24L + s.getBytes(StandardCharsets.UTF_8).length;
    }

    private static long estimateCollection(Collection<String> col) {
        long bytes = COLLECTION_BASE;
        for (String s : col) {
            bytes += ELEMENT_OVERHEAD + stringBytes(s);
        }
        return bytes;
    }

    private static long estimateMap(Map<String, String> map) {
        long bytes = HASH_BASE;
        for (Map.Entry<String, String> e : map.entrySet()) {
            bytes += ELEMENT_OVERHEAD + stringBytes(e.getKey()) + stringBytes(e.getValue());
        }
        return bytes;
    }

    private static long estimateZSet(SortedSet zset) {
        long bytes = ZSET_BASE;
        for (SortedSet.Entry e : zset.allEntries()) {
            bytes += ZSET_ELEMENT_OVERHEAD + stringBytes(e.member());
        }
        return bytes;
    }
}
