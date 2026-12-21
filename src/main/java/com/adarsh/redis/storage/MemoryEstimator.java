package com.adarsh.redis.storage;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;

/**
 * Estimates approximate logical memory usage per key (distinct from JVM heap usage).
 */
public final class MemoryEstimator {

    private static final long ENTRY_OVERHEAD = 64L;
    private static final long ELEMENT_OVERHEAD = 32L;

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

    @SuppressWarnings("unchecked")
    private static long estimateCollection(Collection<String> col) {
        long bytes = 40L;
        for (String s : col) {
            bytes += ELEMENT_OVERHEAD + stringBytes(s);
        }
        return bytes;
    }

    @SuppressWarnings("unchecked")
    private static long estimateMap(Map<String, String> map) {
        long bytes = 64L;
        for (Map.Entry<String, String> e : map.entrySet()) {
            bytes += ELEMENT_OVERHEAD + stringBytes(e.getKey()) + stringBytes(e.getValue());
        }
        return bytes;
    }

    private static long estimateZSet(SortedSet zset) {
        long bytes = 96L;
        for (SortedSet.Entry e : zset.allEntries()) {
            bytes += 64L + stringBytes(e.member());
        }
        return bytes;
    }
}
