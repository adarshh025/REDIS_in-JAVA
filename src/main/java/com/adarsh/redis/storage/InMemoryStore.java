package com.adarsh.redis.storage;

import com.adarsh.redis.config.EvictionPolicy;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.util.RedisException;

import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Thread-safe in-memory Redis storage engine supporting STRING, LIST, HASH, SET, and ZSET
 * (HashMap + SkipList), injectable Clock for deterministic TTL handling, exact pre-mutation
 * {@code noeviction} memory checks across all data types, and in-memory pre-image rollback
 * for AOF failure consistency.
 */
public class InMemoryStore implements AutoCloseable {

    private final ConcurrentHashMap<String, StoredEntry> data = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> keyVersions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BlockingQueue<ListWaiter>> listWaiters = new ConcurrentHashMap<>();
    private final Object mutationLock = new Object();
    private final ScheduledExecutorService expiryScheduler;

    private final AtomicLong usedMemoryBytes = new AtomicLong(0);
    private final AtomicLong peakMemoryBytes = new AtomicLong(0);
    private final ServerMetrics metrics;
    private final ServerConfig config;
    private volatile Clock clock;
    private volatile boolean replayMode = false;

    public InMemoryStore() {
        this(true, null, null, Clock.systemUTC());
    }

    public InMemoryStore(boolean enableActiveExpiry) {
        this(enableActiveExpiry, null, null, Clock.systemUTC());
    }

    public InMemoryStore(boolean enableActiveExpiry, ServerConfig config, ServerMetrics metrics) {
        this(enableActiveExpiry, config, metrics, Clock.systemUTC());
    }

    public InMemoryStore(boolean enableActiveExpiry, ServerConfig config, ServerMetrics metrics, Clock clock) {
        this.config = config;
        this.metrics = metrics;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        if (enableActiveExpiry) {
            this.expiryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "redis-active-expiry");
                t.setDaemon(true);
                return t;
            });
            this.expiryScheduler.scheduleAtFixedRate(this::evictExpiredKeys, 1, 1, TimeUnit.SECONDS);
        } else {
            this.expiryScheduler = null;
        }
    }

    public Object getMutationLock() {
        return mutationLock;
    }

    public long currentTimeMillis() {
        return clock.millis();
    }

    public void setClock(Clock clock) {
        if (clock != null) {
            this.clock = clock;
        }
    }

    /**
     * When true (during AOF recovery replay), lazy expiration is deferred until replay finishes
     * so subsequent PEXPIREAT / PERSIST records in the AOF can extend or clear an earlier deadline.
     */
    public void setReplayMode(boolean replayMode) {
        this.replayMode = replayMode;
    }

    // ==================== Pre-Image Capture & Rollback (D-03) ====================

    public KeySnapshot captureKey(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = data.get(key);
            long version = getVersion(key);
            if (entry == null) {
                return new KeySnapshot(false, null, version);
            }
            return new KeySnapshot(true, cloneEntry(entry), version);
        }
    }

    public Map<String, KeySnapshot> captureAllKeys() {
        synchronized (mutationLock) {
            Map<String, KeySnapshot> map = new LinkedHashMap<>();
            for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
                map.put(e.getKey(), new KeySnapshot(true, cloneEntry(e.getValue()), getVersion(e.getKey())));
            }
            return map;
        }
    }

    /**
     * Restores exact pre-mutation entries and memory accounting for the given keys.
     * Pure in-memory operation — cannot fail on I/O.
     */
    public void restoreKeys(Map<String, KeySnapshot> snapshots) {
        synchronized (mutationLock) {
            for (Map.Entry<String, KeySnapshot> e : snapshots.entrySet()) {
                String key = e.getKey();
                KeySnapshot snap = e.getValue();
                if (!snap.existed()) {
                    removeKey(key);
                } else {
                    putEntry(key, cloneEntry(snap.entry()));
                }
                if (snap.version() == 0L) {
                    keyVersions.remove(key);
                } else {
                    keyVersions.computeIfAbsent(key, k -> new AtomicLong()).set(snap.version());
                }
            }
        }
    }

    /**
     * Replaces entire store contents from captured pre-images (used to roll back FLUSHDB on AOF failure).
     */
    public void restoreAllKeys(Map<String, KeySnapshot> allKeys) {
        synchronized (mutationLock) {
            data.clear();
            usedMemoryBytes.set(0L);
            for (Map.Entry<String, KeySnapshot> e : allKeys.entrySet()) {
                KeySnapshot snap = e.getValue();
                if (snap.existed()) {
                    putEntry(e.getKey(), cloneEntry(snap.entry()));
                }
                if (snap.version() == 0L) {
                    keyVersions.remove(e.getKey());
                } else {
                    keyVersions.computeIfAbsent(e.getKey(), k -> new AtomicLong()).set(snap.version());
                }
            }
        }
    }

    private static StoredEntry cloneEntry(StoredEntry src) {
        Object clonedVal = switch (src.getType()) {
            case STRING -> src.getValue();
            case LIST -> new ArrayDeque<>(asList(src));
            case HASH -> new LinkedHashMap<>(asHash(src));
            case SET -> new LinkedHashSet<>(asSet(src));
            case ZSET -> {
                SortedSet zs = new SortedSet();
                for (SortedSet.Entry ze : asZSet(src).allEntries()) {
                    zs.add(ze.member(), ze.score());
                }
                yield zs;
            }
        };
        return new StoredEntry(src.getType(), clonedVal, src.getExpiresAtMillis(), src.getEstimatedBytes());
    }

    // ==================== Memory & Eviction (D-01) ====================

    public long getUsedMemoryBytes() {
        return Math.max(0L, usedMemoryBytes.get());
    }

    public long getPeakMemoryBytes() {
        return peakMemoryBytes.get();
    }

    public Long memoryUsage(String key) {
        StoredEntry entry = getActiveEntry(key, false);
        return entry == null ? null : entry.getEstimatedBytes();
    }

    public void enforceMemoryPolicy() {
        enforceMemoryPolicy(null);
    }

    private void checkNoEvictionLimit(long additionalBytes) {
        if (config == null || additionalBytes <= 0) return;
        long limit = config.getMaxMemoryBytes();
        if (limit <= 0 || config.getEvictionPolicy() != EvictionPolicy.NOEVICTION) return;
        evictExpiredKeys();
        long projected;
        try {
            projected = Math.addExact(getUsedMemoryBytes(), additionalBytes);
        } catch (ArithmeticException e) {
            throw new RedisException.OutOfMemoryException();
        }
        if (projected > limit) {
            throw new RedisException.OutOfMemoryException();
        }
    }

    private void enforceMemoryPolicy(String protectedKey) {
        if (config == null) return;
        long limit = config.getMaxMemoryBytes();
        if (limit <= 0) return;
        evictExpiredKeys();
        EvictionPolicy policy = config.getEvictionPolicy();
        while (getUsedMemoryBytes() > limit) {
            if (policy == EvictionPolicy.NOEVICTION) {
                throw new RedisException.OutOfMemoryException();
            }
            if (!evictOne(policy, protectedKey)) {
                throw new RedisException.OutOfMemoryException();
            }
        }
    }

    private boolean evictOne(EvictionPolicy policy, String protectedKey) {
        boolean volatileOnly = policy == EvictionPolicy.VOLATILE_LRU
                || policy == EvictionPolicy.VOLATILE_LFU
                || policy == EvictionPolicy.VOLATILE_RANDOM
                || policy == EvictionPolicy.VOLATILE_TTL;

        String victimKey = null;
        StoredEntry victimEntry = null;
        long now = clock.millis();

        List<Map.Entry<String, StoredEntry>> candidates = new ArrayList<>();
        List<Map.Entry<String, StoredEntry>> fallback = new ArrayList<>();
        for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
            if (e.getValue().isExpired(now)) {
                removeEntry(e.getKey(), e.getValue());
                continue;
            }
            if (!volatileOnly || e.getValue().hasExpiry()) {
                if (protectedKey != null && protectedKey.equals(e.getKey())) {
                    fallback.add(e);
                } else {
                    candidates.add(e);
                }
            }
        }
        if (candidates.isEmpty()) {
            candidates = fallback;
        }
        if (candidates.isEmpty()) {
            return false;
        }

        switch (policy) {
            case ALLKEYS_RANDOM, VOLATILE_RANDOM -> {
                var picked = candidates.get(ThreadLocalRandom.current().nextInt(candidates.size()));
                victimKey = picked.getKey();
                victimEntry = picked.getValue();
            }
            case ALLKEYS_LRU, VOLATILE_LRU -> {
                var picked = Collections.min(candidates, Comparator.comparingLong(e -> e.getValue().getLastAccessNanos()));
                victimKey = picked.getKey();
                victimEntry = picked.getValue();
            }
            case ALLKEYS_LFU, VOLATILE_LFU -> {
                var picked = Collections.min(candidates, Comparator.comparingLong(e -> e.getValue().getAccessCount()));
                victimKey = picked.getKey();
                victimEntry = picked.getValue();
            }
            case VOLATILE_TTL -> {
                var picked = Collections.min(candidates, Comparator.comparingLong(e -> e.getValue().getExpiresAtMillis()));
                victimKey = picked.getKey();
                victimEntry = picked.getValue();
            }
            default -> {
                return false;
            }
        }

        if (victimKey != null && removeEntry(victimKey, victimEntry)) {
            bumpVersion(victimKey);
            if (metrics != null) metrics.onKeyEvicted();
            return true;
        }
        return false;
    }

    private void putEntry(String key, StoredEntry newEntry) {
        newEntry.setEstimatedBytes(MemoryEstimator.estimateKey(key, newEntry));
        StoredEntry prev = data.put(key, newEntry);
        long delta = newEntry.getEstimatedBytes() - (prev == null ? 0L : prev.getEstimatedBytes());
        updateMemoryDelta(delta);
    }

    private void refreshEntryMemory(String key, StoredEntry entry) {
        long oldBytes = entry.getEstimatedBytes();
        long newBytes = MemoryEstimator.estimateKey(key, entry);
        entry.setEstimatedBytes(newBytes);
        updateMemoryDelta(newBytes - oldBytes);
    }

    private boolean removeEntry(String key, StoredEntry expected) {
        boolean removed = expected == null ? (data.remove(key) != null) : data.remove(key, expected);
        if (removed && expected != null) {
            updateMemoryDelta(-expected.getEstimatedBytes());
        }
        return removed;
    }

    private StoredEntry removeKey(String key) {
        StoredEntry prev = data.remove(key);
        if (prev != null) {
            updateMemoryDelta(-prev.getEstimatedBytes());
        }
        return prev;
    }

    private void updateMemoryDelta(long delta) {
        long nowUsed = usedMemoryBytes.addAndGet(delta);
        if (nowUsed < 0) {
            usedMemoryBytes.set(0);
            nowUsed = 0;
        }
        long peak;
        do {
            peak = peakMemoryBytes.get();
            if (nowUsed <= peak) break;
        } while (!peakMemoryBytes.compareAndSet(peak, nowUsed));
    }

    // ==================== String Commands ====================

    public void set(String key, String value) {
        set(key, value, StoredEntry.NO_EXPIRY);
    }

    public void set(String key, String value, long ttlMillis) {
        long expiresAt = ttlMillis > 0 ? addExpirySafe(clock.millis(), ttlMillis) : StoredEntry.NO_EXPIRY;
        synchronized (mutationLock) {
            StoredEntry newEntry = new StoredEntry(DataType.STRING, value, expiresAt);
            long newBytes = MemoryEstimator.estimateKey(key, newEntry);
            StoredEntry prev = getActiveEntry(key, false);
            long delta = newBytes - (prev == null ? 0L : prev.getEstimatedBytes());
            checkNoEvictionLimit(delta);
            putEntry(key, newEntry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
        }
    }

    public SetResult setWithOptions(String key, String value, long expiresAtMillis,
                                    boolean keepTtl, boolean onlyIfAbsent, boolean onlyIfExists, boolean returnOld) {
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, false);
            String oldVal = null;
            if (existing != null && returnOld) {
                if (existing.getType() != DataType.STRING) {
                    throw new WrongTypeException();
                }
                oldVal = (String) existing.getValue();
            }
            if (onlyIfAbsent && existing != null) {
                return new SetResult(false, oldVal, StoredEntry.NO_EXPIRY);
            }
            if (onlyIfExists && existing == null) {
                return new SetResult(false, oldVal, StoredEntry.NO_EXPIRY);
            }
            long finalExpiry = keepTtl && existing != null ? existing.getExpiresAtMillis() : expiresAtMillis;
            StoredEntry newEntry = new StoredEntry(DataType.STRING, value, finalExpiry);
            long newBytes = MemoryEstimator.estimateKey(key, newEntry);
            long delta = newBytes - (existing == null ? 0L : existing.getEstimatedBytes());
            checkNoEvictionLimit(delta);
            putEntry(key, newEntry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return new SetResult(true, oldVal, finalExpiry);
        }
    }

    public String get(String key) {
        StoredEntry entry = getActiveEntry(key, true);
        if (entry == null) {
            if (metrics != null) metrics.onKeyMiss();
            return null;
        }
        if (entry.getType() != DataType.STRING) {
            throw new WrongTypeException();
        }
        if (metrics != null) metrics.onKeyHit();
        return (String) entry.getValue();
    }

    public List<String> mget(List<String> keys) {
        List<String> out = new ArrayList<>(keys.size());
        for (String key : keys) {
            StoredEntry entry = getActiveEntry(key, true);
            if (entry == null || entry.getType() != DataType.STRING) {
                if (metrics != null) metrics.onKeyMiss();
                out.add(null);
            } else {
                if (metrics != null) metrics.onKeyHit();
                out.add((String) entry.getValue());
            }
        }
        return out;
    }

    public void mset(List<String> keysAndValues) {
        synchronized (mutationLock) {
            // Track final value per key so duplicate keys in the same MSET are accounted accurately
            Map<String, String> effective = new LinkedHashMap<>();
            for (int i = 0; i < keysAndValues.size(); i += 2) {
                effective.put(keysAndValues.get(i), keysAndValues.get(i + 1));
            }
            long totalDelta = 0L;
            for (Map.Entry<String, String> kv : effective.entrySet()) {
                StoredEntry temp = new StoredEntry(DataType.STRING, kv.getValue(), StoredEntry.NO_EXPIRY);
                long newBytes = MemoryEstimator.estimateKey(kv.getKey(), temp);
                StoredEntry prev = getActiveEntry(kv.getKey(), false);
                totalDelta += newBytes - (prev == null ? 0L : prev.getEstimatedBytes());
            }
            checkNoEvictionLimit(totalDelta);
            for (Map.Entry<String, String> kv : effective.entrySet()) {
                putEntry(kv.getKey(), new StoredEntry(DataType.STRING, kv.getValue(), StoredEntry.NO_EXPIRY));
                bumpVersion(kv.getKey());
            }
            enforceMemoryPolicy(null);
        }
    }

    public String getDel(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getActiveEntry(key, false);
            if (entry == null) return null;
            if (entry.getType() != DataType.STRING) throw new WrongTypeException();
            removeKey(key);
            bumpVersion(key);
            return (String) entry.getValue();
        }
    }

    public String getEx(String key, boolean updateExpiry, long newExpiresAtMillis) {
        synchronized (mutationLock) {
            StoredEntry entry = getActiveEntry(key, true);
            if (entry == null) return null;
            if (entry.getType() != DataType.STRING) throw new WrongTypeException();
            String val = (String) entry.getValue();
            if (updateExpiry) {
                if (newExpiresAtMillis != StoredEntry.NO_EXPIRY && newExpiresAtMillis <= clock.millis()) {
                    removeKey(key);
                } else {
                    putEntry(key, new StoredEntry(DataType.STRING, val, newExpiresAtMillis));
                }
                bumpVersion(key);
            }
            return val;
        }
    }

    public int append(String key, String suffix) {
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, true);
            String next;
            long exp = StoredEntry.NO_EXPIRY;
            if (existing == null) {
                next = suffix;
            } else {
                if (existing.getType() != DataType.STRING) throw new WrongTypeException();
                next = existing.getValue() + suffix;
                exp = existing.getExpiresAtMillis();
            }
            StoredEntry newEntry = new StoredEntry(DataType.STRING, next, exp);
            long delta = MemoryEstimator.estimateKey(key, newEntry) - (existing == null ? 0L : existing.getEstimatedBytes());
            checkNoEvictionLimit(delta);
            putEntry(key, newEntry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return next.length();
        }
    }

    public int strlen(String key) {
        String v = get(key);
        return v == null ? 0 : v.length();
    }

    public String getRange(String key, int start, int end) {
        String v = get(key);
        if (v == null || v.isEmpty()) return "";
        int len = v.length();
        int from = Math.max(0, start < 0 ? len + start : start);
        int to = Math.min(len - 1, end < 0 ? len + end : end);
        if (from > to || from >= len) return "";
        return v.substring(from, to + 1);
    }

    public int setRange(String key, int offset, String value) {
        if (offset < 0) throw new IllegalArgumentException("ERR offset is out of range");
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, true);
            String cur = "";
            long exp = StoredEntry.NO_EXPIRY;
            if (existing != null) {
                if (existing.getType() != DataType.STRING) throw new WrongTypeException();
                cur = (String) existing.getValue();
                exp = existing.getExpiresAtMillis();
            }
            if (value.isEmpty()) {
                return cur.length();
            }
            StringBuilder sb = new StringBuilder(cur);
            while (sb.length() < offset) {
                sb.append('\0');
            }
            for (int i = 0; i < value.length(); i++) {
                int pos = offset + i;
                if (pos < sb.length()) {
                    sb.setCharAt(pos, value.charAt(i));
                } else {
                    sb.append(value.charAt(i));
                }
            }
            String updated = sb.toString();
            StoredEntry newEntry = new StoredEntry(DataType.STRING, updated, exp);
            long delta = MemoryEstimator.estimateKey(key, newEntry) - (existing == null ? 0L : existing.getEstimatedBytes());
            checkNoEvictionLimit(delta);
            putEntry(key, newEntry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return updated.length();
        }
    }

    public long incr(String key) {
        return incrBy(key, 1L);
    }

    public long incrBy(String key, long delta) {
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, true);
            long current = 0L;
            long exp = StoredEntry.NO_EXPIRY;
            if (existing != null) {
                if (existing.getType() != DataType.STRING) throw new WrongTypeException();
                try {
                    current = Long.parseLong((String) existing.getValue());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("ERR value is not an integer or out of range");
                }
                exp = existing.getExpiresAtMillis();
            }
            long next;
            try {
                next = Math.addExact(current, delta);
            } catch (ArithmeticException e) {
                throw new IllegalArgumentException("ERR increment or decrement would overflow");
            }
            StoredEntry newEntry = new StoredEntry(DataType.STRING, Long.toString(next), exp);
            long byteDelta = MemoryEstimator.estimateKey(key, newEntry)
                    - (existing == null ? 0L : existing.getEstimatedBytes());
            checkNoEvictionLimit(byteDelta);
            putEntry(key, newEntry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return next;
        }
    }

    public double incrByFloat(String key, double delta) {
        if (Double.isNaN(delta) || Double.isInfinite(delta)) {
            throw new IllegalArgumentException("ERR value is not a valid float");
        }
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, true);
            double current = 0.0;
            long exp = StoredEntry.NO_EXPIRY;
            if (existing != null) {
                if (existing.getType() != DataType.STRING) throw new WrongTypeException();
                try {
                    current = Double.parseDouble((String) existing.getValue());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("ERR value is not a valid float");
                }
                exp = existing.getExpiresAtMillis();
            }
            double next = current + delta;
            if (Double.isNaN(next) || Double.isInfinite(next)) {
                throw new IllegalArgumentException("ERR increment would produce NaN or Infinity");
            }
            StoredEntry newEntry = new StoredEntry(DataType.STRING, formatDouble(next), exp);
            long byteDelta = MemoryEstimator.estimateKey(key, newEntry)
                    - (existing == null ? 0L : existing.getEstimatedBytes());
            checkNoEvictionLimit(byteDelta);
            putEntry(key, newEntry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return next;
        }
    }

    // ==================== Key & Expiration Commands ====================

    public int delete(List<String> keys) {
        int removed = 0;
        long now = clock.millis();
        synchronized (mutationLock) {
            for (String key : keys) {
                StoredEntry prev = removeKey(key);
                if (prev != null && !prev.isExpired(now)) {
                    removed++;
                    bumpVersion(key);
                }
            }
        }
        return removed;
    }

    public int exists(List<String> keys) {
        int count = 0;
        for (String key : keys) {
            if (getActiveEntry(key, false) != null) {
                count++;
            }
        }
        return count;
    }

    public String type(String key) {
        StoredEntry entry = getActiveEntry(key, false);
        return entry == null ? "none" : entry.getType().getRedisName();
    }

    public int dbSize() {
        evictExpiredKeys();
        return data.size();
    }

    public String randomKey() {
        evictExpiredKeys();
        if (data.isEmpty()) return null;
        List<String> all = new ArrayList<>(data.keySet());
        return all.get(ThreadLocalRandom.current().nextInt(all.size()));
    }

    public void flushDb() {
        synchronized (mutationLock) {
            for (String k : data.keySet()) {
                bumpVersion(k);
            }
            data.clear();
            usedMemoryBytes.set(0L);
        }
    }

    public void rename(String oldKey, String newKey) {
        synchronized (mutationLock) {
            StoredEntry entry = getActiveEntry(oldKey, false);
            if (entry == null) {
                throw new IllegalArgumentException("ERR no such key");
            }
            if (oldKey.equals(newKey)) return;
            StoredEntry targetExisting = getActiveEntry(newKey, false);
            long newKeyBytes = entry.getEstimatedBytes()
                    - MemoryEstimator.stringBytes(oldKey)
                    + MemoryEstimator.stringBytes(newKey);
            long delta = newKeyBytes - entry.getEstimatedBytes()
                    - (targetExisting == null ? 0L : targetExisting.getEstimatedBytes());
            checkNoEvictionLimit(delta);
            removeKey(oldKey);
            putEntry(newKey, entry);
            enforceMemoryPolicy(newKey);
            bumpVersion(oldKey);
            bumpVersion(newKey);
        }
    }

    public boolean renameNx(String oldKey, String newKey) {
        synchronized (mutationLock) {
            StoredEntry entry = getActiveEntry(oldKey, false);
            if (entry == null) {
                throw new IllegalArgumentException("ERR no such key");
            }
            if (getActiveEntry(newKey, false) != null) {
                return false;
            }
            long delta = MemoryEstimator.stringBytes(newKey) - MemoryEstimator.stringBytes(oldKey);
            checkNoEvictionLimit(delta);
            removeKey(oldKey);
            putEntry(newKey, entry);
            enforceMemoryPolicy(newKey);
            bumpVersion(oldKey);
            bumpVersion(newKey);
            return true;
        }
    }

    public List<String> keys(String pattern) {
        Pattern compiled = Pattern.compile(globToRegex(pattern));
        long now = clock.millis();
        List<String> matched = new ArrayList<>();
        for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
            if (e.getValue().isExpired(now)) {
                if (removeEntry(e.getKey(), e.getValue()) && metrics != null) {
                    metrics.onKeysExpired(1);
                }
                continue;
            }
            if (compiled.matcher(e.getKey()).matches()) {
                matched.add(e.getKey());
            }
        }
        Collections.sort(matched);
        return matched;
    }

    public ScanResult scan(int cursor, String matchPattern, int count) {
        List<String> matched = keys(matchPattern == null ? "*" : matchPattern);
        if (cursor < 0 || cursor >= matched.size()) {
            return new ScanResult(0, List.of());
        }
        int step = Math.max(1, count);
        int end = Math.min(matched.size(), cursor + step);
        int nextCursor = end >= matched.size() ? 0 : end;
        return new ScanResult(nextCursor, List.copyOf(matched.subList(cursor, end)));
    }

    public long pttl(String key) {
        StoredEntry entry = getActiveEntry(key, false);
        if (entry == null) return -2;
        if (!entry.hasExpiry()) return -1;
        return Math.max(0, entry.getExpiresAtMillis() - clock.millis());
    }

    public long ttl(String key) {
        long p = pttl(key);
        return p < 0 ? p : (long) Math.ceil(p / 1000.0);
    }

    public long pexpireTime(String key) {
        StoredEntry entry = getActiveEntry(key, false);
        if (entry == null) return -2;
        return entry.hasExpiry() ? entry.getExpiresAtMillis() : -1;
    }

    public long expireTime(String key) {
        long p = pexpireTime(key);
        return p < 0 ? p : p / 1000L;
    }

    public boolean expire(String key, long ttlMillis) {
        if (ttlMillis <= 0) {
            return delete(List.of(key)) > 0;
        }
        return expireAt(key, addExpirySafe(clock.millis(), ttlMillis));
    }

    public boolean expireAt(String key, long expiresAtMillis) {
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, false);
            if (existing == null) return false;
            if (!replayMode && expiresAtMillis <= clock.millis()) {
                removeKey(key);
            } else {
                putEntry(key, new StoredEntry(existing.getType(), existing.getValue(), expiresAtMillis));
            }
            bumpVersion(key);
            return true;
        }
    }

    public boolean persist(String key) {
        synchronized (mutationLock) {
            StoredEntry existing = getActiveEntry(key, false);
            if (existing == null || !existing.hasExpiry()) return false;
            putEntry(key, new StoredEntry(existing.getType(), existing.getValue(), StoredEntry.NO_EXPIRY));
            bumpVersion(key);
            return true;
        }
    }

    public long countVolatileKeys() {
        long count = 0;
        long now = clock.millis();
        for (StoredEntry e : data.values()) {
            if (!e.isExpired(now) && e.hasExpiry()) {
                count++;
            }
        }
        return count;
    }

    // ==================== List Commands ====================

    public int rpush(String key, List<String> values) {
        return pushList(key, values, false);
    }

    public int lpush(String key, List<String> values) {
        return pushList(key, values, true);
    }

    private int pushList(String key, List<String> values, boolean toLeft) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.LIST, true);
            long delta = existing == null
                    ? MemoryEstimator.ENTRY_OVERHEAD + MemoryEstimator.stringBytes(key) + MemoryEstimator.COLLECTION_BASE
                    : 0L;
            for (String v : values) {
                delta += MemoryEstimator.ELEMENT_OVERHEAD + MemoryEstimator.stringBytes(v);
            }
            checkNoEvictionLimit(delta);

            StoredEntry entry = existing != null ? existing : createAndPutListEntry(key);
            Deque<String> list = asList(entry);
            for (String v : values) {
                if (toLeft) list.addFirst(v);
                else list.addLast(v);
            }
            int size = list.size();
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            notifyListWaiters(key, entry, list);
            return size;
        }
    }

    public List<String> lpop(String key, int count) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) return null;
            Deque<String> list = asList(entry);
            List<String> popped = new ArrayList<>();
            for (int i = 0; i < count && !list.isEmpty(); i++) {
                popped.add(list.removeFirst());
            }
            if (list.isEmpty()) removeKey(key);
            else refreshEntryMemory(key, entry);
            bumpVersion(key);
            return popped;
        }
    }

    public List<String> rpop(String key, int count) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) return null;
            Deque<String> list = asList(entry);
            List<String> popped = new ArrayList<>();
            for (int i = 0; i < count && !list.isEmpty(); i++) {
                popped.add(list.removeLast());
            }
            if (list.isEmpty()) removeKey(key);
            else refreshEntryMemory(key, entry);
            bumpVersion(key);
            return popped;
        }
    }

    public int llen(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            return entry == null ? 0 : asList(entry).size();
        }
    }

    public List<String> lrange(String key, int start, int stop) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) return List.of();
            List<String> snapshot = new ArrayList<>(asList(entry));
            int size = snapshot.size();
            int from = Math.max(0, start < 0 ? size + start : start);
            int to = Math.min(size - 1, stop < 0 ? size + stop : stop);
            if (from > to || from >= size) return List.of();
            return List.copyOf(snapshot.subList(from, to + 1));
        }
    }

    public String lindex(String key, int index) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) return null;
            List<String> snapshot = new ArrayList<>(asList(entry));
            int idx = index < 0 ? snapshot.size() + index : index;
            if (idx < 0 || idx >= snapshot.size()) return null;
            return snapshot.get(idx);
        }
    }

    public void lset(String key, int index, String value) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) throw new IllegalArgumentException("ERR no such key");
            List<String> items = new ArrayList<>(asList(entry));
            int idx = index < 0 ? items.size() + index : index;
            if (idx < 0 || idx >= items.size()) {
                throw new IllegalArgumentException("ERR index out of range");
            }
            long delta = MemoryEstimator.stringBytes(value) - MemoryEstimator.stringBytes(items.get(idx));
            checkNoEvictionLimit(delta);

            items.set(idx, value);
            Deque<String> deque = asList(entry);
            deque.clear();
            deque.addAll(items);
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
        }
    }

    public int lrem(String key, int count, String element) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) return 0;
            List<String> items = new ArrayList<>(asList(entry));
            int removed = 0;
            if (count > 0) {
                for (int i = 0; i < items.size() && removed < count; ) {
                    if (items.get(i).equals(element)) {
                        items.remove(i);
                        removed++;
                    } else {
                        i++;
                    }
                }
            } else if (count < 0) {
                int target = Math.abs(count);
                for (int i = items.size() - 1; i >= 0 && removed < target; i--) {
                    if (items.get(i).equals(element)) {
                        items.remove(i);
                        removed++;
                    }
                }
            } else {
                for (int i = 0; i < items.size(); ) {
                    if (items.get(i).equals(element)) {
                        items.remove(i);
                        removed++;
                    } else {
                        i++;
                    }
                }
            }
            if (removed > 0) {
                Deque<String> deque = asList(entry);
                deque.clear();
                deque.addAll(items);
                if (deque.isEmpty()) removeKey(key);
                else refreshEntryMemory(key, entry);
                bumpVersion(key);
            }
            return removed;
        }
    }

    public void ltrim(String key, int start, int stop) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry == null) return;
            List<String> items = new ArrayList<>(asList(entry));
            int size = items.size();
            int from = Math.max(0, start < 0 ? size + start : start);
            int to = Math.min(size - 1, stop < 0 ? size + stop : stop);
            Deque<String> deque = asList(entry);
            deque.clear();
            if (from <= to && from < size) {
                deque.addAll(items.subList(from, to + 1));
            }
            if (deque.isEmpty()) removeKey(key);
            else refreshEntryMemory(key, entry);
            bumpVersion(key);
        }
    }

    public ListPopResult blpop(String key, double timeoutSeconds) throws InterruptedException {
        return blockingPop(key, timeoutSeconds, true);
    }

    public ListPopResult brpop(String key, double timeoutSeconds) throws InterruptedException {
        return blockingPop(key, timeoutSeconds, false);
    }

    private ListPopResult blockingPop(String key, double timeoutSeconds, boolean fromLeft) throws InterruptedException {
        ListWaiter waiter;
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.LIST, true);
            if (entry != null && !asList(entry).isEmpty()) {
                Deque<String> list = asList(entry);
                String value = fromLeft ? list.removeFirst() : list.removeLast();
                if (list.isEmpty()) removeKey(key);
                else refreshEntryMemory(key, entry);
                bumpVersion(key);
                return new ListPopResult(key, value);
            }
            waiter = new ListWaiter(new CompletableFuture<>(), fromLeft);
            listWaiters.computeIfAbsent(key, k -> new LinkedBlockingQueue<>()).add(waiter);
        }

        try {
            if (timeoutSeconds <= 0) {
                return waiter.future.get();
            }
            long timeoutMillis = Math.max(1L, (long) (timeoutSeconds * 1000));
            return waiter.future.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException e) {
            return null;
        } finally {
            BlockingQueue<ListWaiter> queue = listWaiters.get(key);
            if (queue != null) {
                queue.remove(waiter);
            }
        }
    }

    // ==================== Hash Commands ====================

    public int hset(String key, Map<String, String> fieldValues) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.HASH, true);
            Map<String, String> existingMap = existing == null ? Map.of() : asHash(existing);
            long delta = existing == null
                    ? MemoryEstimator.ENTRY_OVERHEAD + MemoryEstimator.stringBytes(key) + MemoryEstimator.HASH_BASE
                    : 0L;
            for (Map.Entry<String, String> fv : fieldValues.entrySet()) {
                String oldVal = existingMap.get(fv.getKey());
                if (oldVal == null) {
                    delta += MemoryEstimator.ELEMENT_OVERHEAD
                            + MemoryEstimator.stringBytes(fv.getKey())
                            + MemoryEstimator.stringBytes(fv.getValue());
                } else {
                    delta += MemoryEstimator.stringBytes(fv.getValue()) - MemoryEstimator.stringBytes(oldVal);
                }
            }
            checkNoEvictionLimit(delta);

            StoredEntry entry = existing != null ? existing : createAndPutHashEntry(key);
            Map<String, String> map = asHash(entry);
            int added = 0;
            for (Map.Entry<String, String> fv : fieldValues.entrySet()) {
                if (map.put(fv.getKey(), fv.getValue()) == null) {
                    added++;
                }
            }
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return added;
        }
    }

    public String hget(String key, String field) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            return entry == null ? null : asHash(entry).get(field);
        }
    }

    public List<String> hmget(String key, List<String> fields) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            List<String> out = new ArrayList<>(fields.size());
            if (entry == null) {
                for (int i = 0; i < fields.size(); i++) out.add(null);
                return out;
            }
            Map<String, String> map = asHash(entry);
            for (String f : fields) out.add(map.get(f));
            return out;
        }
    }

    public List<String> hgetAll(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            if (entry == null) return List.of();
            List<String> out = new ArrayList<>(asHash(entry).size() * 2);
            for (Map.Entry<String, String> e : asHash(entry).entrySet()) {
                out.add(e.getKey());
                out.add(e.getValue());
            }
            return out;
        }
    }

    public int hdel(String key, List<String> fields) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            if (entry == null) return 0;
            Map<String, String> map = asHash(entry);
            int removed = 0;
            for (String f : fields) {
                if (map.remove(f) != null) removed++;
            }
            if (removed > 0) {
                if (map.isEmpty()) removeKey(key);
                else refreshEntryMemory(key, entry);
                bumpVersion(key);
            }
            return removed;
        }
    }

    public boolean hexists(String key, String field) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            return entry != null && asHash(entry).containsKey(field);
        }
    }

    public int hlen(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            return entry == null ? 0 : asHash(entry).size();
        }
    }

    public List<String> hkeys(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            return entry == null ? List.of() : List.copyOf(asHash(entry).keySet());
        }
    }

    public List<String> hvals(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.HASH, true);
            return entry == null ? List.of() : List.copyOf(asHash(entry).values());
        }
    }

    public long hincrBy(String key, String field, long delta) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.HASH, true);
            String cur = existing == null ? null : asHash(existing).get(field);
            long base = 0L;
            if (cur != null) {
                try {
                    base = Long.parseLong(cur);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("ERR hash value is not an integer");
                }
            }
            long next = Math.addExact(base, delta);
            String nextStr = Long.toString(next);
            long byteDelta = computeHashFieldDelta(key, existing, field, cur, nextStr);
            checkNoEvictionLimit(byteDelta);

            StoredEntry entry = existing != null ? existing : createAndPutHashEntry(key);
            asHash(entry).put(field, nextStr);
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return next;
        }
    }

    public double hincrByFloat(String key, String field, double delta) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.HASH, true);
            String cur = existing == null ? null : asHash(existing).get(field);
            double base = 0.0;
            if (cur != null) {
                try {
                    base = Double.parseDouble(cur);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("ERR hash value is not a valid float");
                }
            }
            double next = base + delta;
            if (Double.isNaN(next) || Double.isInfinite(next)) {
                throw new IllegalArgumentException("ERR increment would produce NaN or Infinity");
            }
            String nextStr = formatDouble(next);
            long byteDelta = computeHashFieldDelta(key, existing, field, cur, nextStr);
            checkNoEvictionLimit(byteDelta);

            StoredEntry entry = existing != null ? existing : createAndPutHashEntry(key);
            asHash(entry).put(field, nextStr);
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return next;
        }
    }

    private static long computeHashFieldDelta(String key, StoredEntry existing, String field,
                                              String oldVal, String newVal) {
        long delta = existing == null
                ? MemoryEstimator.ENTRY_OVERHEAD + MemoryEstimator.stringBytes(key) + MemoryEstimator.HASH_BASE
                : 0L;
        if (oldVal == null) {
            delta += MemoryEstimator.ELEMENT_OVERHEAD
                    + MemoryEstimator.stringBytes(field)
                    + MemoryEstimator.stringBytes(newVal);
        } else {
            delta += MemoryEstimator.stringBytes(newVal) - MemoryEstimator.stringBytes(oldVal);
        }
        return delta;
    }

    // ==================== Set Commands ====================

    public int sadd(String key, List<String> members) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.SET, true);
            Set<String> existingSet = existing == null ? Set.of() : asSet(existing);
            Set<String> toAdd = new LinkedHashSet<>();
            for (String m : members) {
                if (!existingSet.contains(m)) {
                    toAdd.add(m);
                }
            }
            if (toAdd.isEmpty()) {
                return 0;
            }
            long delta = existing == null
                    ? MemoryEstimator.ENTRY_OVERHEAD + MemoryEstimator.stringBytes(key) + MemoryEstimator.COLLECTION_BASE
                    : 0L;
            for (String m : toAdd) {
                delta += MemoryEstimator.ELEMENT_OVERHEAD + MemoryEstimator.stringBytes(m);
            }
            checkNoEvictionLimit(delta);

            StoredEntry entry = existing != null ? existing : createAndPutSetEntry(key);
            asSet(entry).addAll(toAdd);
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return toAdd.size();
        }
    }

    public int srem(String key, List<String> members) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.SET, true);
            if (entry == null) return 0;
            Set<String> set = asSet(entry);
            int removed = 0;
            for (String m : members) {
                if (set.remove(m)) removed++;
            }
            if (removed > 0) {
                if (set.isEmpty()) removeKey(key);
                else refreshEntryMemory(key, entry);
                bumpVersion(key);
            }
            return removed;
        }
    }

    public Set<String> smembers(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.SET, true);
            return entry == null ? Set.of() : Set.copyOf(asSet(entry));
        }
    }

    public boolean sismember(String key, String member) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.SET, true);
            return entry != null && asSet(entry).contains(member);
        }
    }

    public int scard(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.SET, true);
            return entry == null ? 0 : asSet(entry).size();
        }
    }

    public Set<String> sinter(List<String> keys) {
        synchronized (mutationLock) {
            Set<String> result = null;
            for (String k : keys) {
                StoredEntry entry = getTypedEntry(k, DataType.SET, true);
                if (entry == null) return Set.of();
                Set<String> cur = asSet(entry);
                if (result == null) result = new LinkedHashSet<>(cur);
                else result.retainAll(cur);
                if (result.isEmpty()) return Set.of();
            }
            return result == null ? Set.of() : result;
        }
    }

    public Set<String> sunion(List<String> keys) {
        synchronized (mutationLock) {
            Set<String> result = new LinkedHashSet<>();
            for (String k : keys) {
                StoredEntry entry = getTypedEntry(k, DataType.SET, true);
                if (entry != null) result.addAll(asSet(entry));
            }
            return result;
        }
    }

    public Set<String> sdiff(List<String> keys) {
        synchronized (mutationLock) {
            if (keys.isEmpty()) return Set.of();
            StoredEntry first = getTypedEntry(keys.get(0), DataType.SET, true);
            if (first == null) return Set.of();
            Set<String> result = new LinkedHashSet<>(asSet(first));
            for (int i = 1; i < keys.size(); i++) {
                StoredEntry other = getTypedEntry(keys.get(i), DataType.SET, true);
                if (other != null) result.removeAll(asSet(other));
            }
            return result;
        }
    }

    public List<String> spop(String key, int count) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.SET, true);
            if (entry == null) return List.of();
            Set<String> set = asSet(entry);
            List<String> all = new ArrayList<>(set);
            Collections.shuffle(all, ThreadLocalRandom.current());
            List<String> out = new ArrayList<>();
            for (int i = 0; i < count && i < all.size(); i++) {
                String m = all.get(i);
                set.remove(m);
                out.add(m);
            }
            if (set.isEmpty()) removeKey(key);
            else refreshEntryMemory(key, entry);
            bumpVersion(key);
            return out;
        }
    }

    public List<String> srandMember(String key, int count) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.SET, true);
            if (entry == null || count == 0) return List.of();
            List<String> all = new ArrayList<>(asSet(entry));
            if (all.isEmpty()) return List.of();
            if (count > 0) {
                Collections.shuffle(all, ThreadLocalRandom.current());
                return List.copyOf(all.subList(0, Math.min(count, all.size())));
            } else {
                int target = Math.abs(count);
                List<String> out = new ArrayList<>(target);
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                for (int i = 0; i < target; i++) {
                    out.add(all.get(rnd.nextInt(all.size())));
                }
                return out;
            }
        }
    }

    // ==================== Sorted Set Commands ====================

    public int zadd(String key, List<SortedSet.Entry> entries) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.ZSET, true);
            SortedSet existingZSet = existing == null ? null : asZSet(existing);
            Set<String> newMembers = new HashSet<>();
            for (SortedSet.Entry e : entries) {
                if (Double.isNaN(e.score())) {
                    throw new IllegalArgumentException("ERR resulting score is not a number (NaN)");
                }
                if (existingZSet == null || existingZSet.score(e.member()) == null) {
                    newMembers.add(e.member());
                }
            }
            long delta = existing == null
                    ? MemoryEstimator.ENTRY_OVERHEAD + MemoryEstimator.stringBytes(key) + MemoryEstimator.ZSET_BASE
                    : 0L;
            for (String m : newMembers) {
                delta += MemoryEstimator.ZSET_ELEMENT_OVERHEAD + MemoryEstimator.stringBytes(m);
            }
            checkNoEvictionLimit(delta);

            StoredEntry entry = existing != null ? existing : createAndPutZSetEntry(key);
            SortedSet zset = asZSet(entry);
            int added = 0;
            for (SortedSet.Entry e : entries) {
                if (zset.add(e.member(), e.score())) {
                    added++;
                }
            }
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return added;
        }
    }

    public int zrem(String key, List<String> members) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            if (entry == null) return 0;
            SortedSet zset = asZSet(entry);
            int removed = 0;
            for (String m : members) {
                if (zset.remove(m)) removed++;
            }
            if (removed > 0) {
                if (zset.isEmpty()) removeKey(key);
                else refreshEntryMemory(key, entry);
                bumpVersion(key);
            }
            return removed;
        }
    }

    public Double zscore(String key, String member) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? null : asZSet(entry).score(member);
        }
    }

    public Integer zrank(String key, String member) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? null : asZSet(entry).rank(member);
        }
    }

    public Integer zrevRank(String key, String member) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? null : asZSet(entry).revRank(member);
        }
    }

    public List<SortedSet.Entry> zrange(String key, int start, int stop) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? List.of() : asZSet(entry).range(start, stop);
        }
    }

    public int zcard(String key) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? 0 : asZSet(entry).size();
        }
    }

    public int zcount(String key, double min, boolean minInc, double max, boolean maxInc) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? 0 : asZSet(entry).count(min, minInc, max, maxInc);
        }
    }

    public List<SortedSet.Entry> zrangeByScore(String key, double min, boolean minInc, double max, boolean maxInc) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            return entry == null ? List.of() : asZSet(entry).rangeByScore(min, minInc, max, maxInc);
        }
    }

    public double zincrBy(String key, double delta, String member) {
        synchronized (mutationLock) {
            StoredEntry existing = getTypedEntry(key, DataType.ZSET, true);
            Double cur = existing == null ? null : asZSet(existing).score(member);
            double next = (cur == null ? 0.0 : cur) + delta;
            if (Double.isNaN(next)) {
                throw new IllegalArgumentException("ERR resulting score is not a number (NaN)");
            }
            if (cur == null) {
                long byteDelta = (existing == null
                        ? MemoryEstimator.ENTRY_OVERHEAD + MemoryEstimator.stringBytes(key) + MemoryEstimator.ZSET_BASE
                        : 0L) + MemoryEstimator.ZSET_ELEMENT_OVERHEAD + MemoryEstimator.stringBytes(member);
                checkNoEvictionLimit(byteDelta);
            }

            StoredEntry entry = existing != null ? existing : createAndPutZSetEntry(key);
            double res = asZSet(entry).incrementBy(member, delta);
            refreshEntryMemory(key, entry);
            enforceMemoryPolicy(key);
            bumpVersion(key);
            return res;
        }
    }

    public List<SortedSet.Entry> zpopMin(String key, int count) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            if (entry == null) return List.of();
            SortedSet zset = asZSet(entry);
            List<SortedSet.Entry> popped = zset.popMin(count);
            if (zset.isEmpty()) removeKey(key);
            else refreshEntryMemory(key, entry);
            if (!popped.isEmpty()) bumpVersion(key);
            return popped;
        }
    }

    public List<SortedSet.Entry> zpopMax(String key, int count) {
        synchronized (mutationLock) {
            StoredEntry entry = getTypedEntry(key, DataType.ZSET, true);
            if (entry == null) return List.of();
            SortedSet zset = asZSet(entry);
            List<SortedSet.Entry> popped = zset.popMax(count);
            if (zset.isEmpty()) removeKey(key);
            else refreshEntryMemory(key, entry);
            if (!popped.isEmpty()) bumpVersion(key);
            return popped;
        }
    }

    // ==================== Snapshot Export / Import ====================

    public Map<String, StoredEntry> createDeepSnapshotCopy() {
        synchronized (mutationLock) {
            evictExpiredKeys();
            Map<String, StoredEntry> copy = new LinkedHashMap<>();
            long now = clock.millis();
            for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
                StoredEntry src = e.getValue();
                if (src.isExpired(now)) continue;
                copy.put(e.getKey(), cloneEntry(src));
            }
            return copy;
        }
    }

    public void loadFromSnapshot(Map<String, StoredEntry> entries) {
        synchronized (mutationLock) {
            data.clear();
            usedMemoryBytes.set(0L);
            long now = clock.millis();
            for (Map.Entry<String, StoredEntry> e : entries.entrySet()) {
                if (!e.getValue().isExpired(now)) {
                    putEntry(e.getKey(), e.getValue());
                    bumpVersion(e.getKey());
                }
            }
        }
    }

    // ==================== Versioning & Expiry ====================

    public long getVersion(String key) {
        AtomicLong version = keyVersions.get(key);
        return version == null ? 0L : version.get();
    }

    private void bumpVersion(String key) {
        keyVersions.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
    }

    public int evictExpiredKeys() {
        long now = clock.millis();
        int evicted = 0;
        for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
            if (e.getValue().isExpired(now) && removeEntry(e.getKey(), e.getValue())) {
                bumpVersion(e.getKey());
                evicted++;
            }
        }
        if (evicted > 0 && metrics != null) {
            metrics.onKeysExpired(evicted);
        }
        return evicted;
    }

    // ==================== Helpers ====================

    private static long addExpirySafe(long nowMillis, long ttlMillis) {
        try {
            return Math.addExact(nowMillis, ttlMillis);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("ERR invalid expire time");
        }
    }

    private StoredEntry getActiveEntry(String key, boolean touch) {
        StoredEntry entry = data.get(key);
        if (entry == null) return null;
        if (!replayMode && entry.isExpired(clock.millis())) {
            if (removeEntry(key, entry) && metrics != null) {
                metrics.onKeysExpired(1);
            }
            return null;
        }
        if (touch) entry.touch();
        return entry;
    }

    private StoredEntry getTypedEntry(String key, DataType expected, boolean touch) {
        StoredEntry entry = getActiveEntry(key, touch);
        if (entry == null) return null;
        if (entry.getType() != expected) {
            throw new WrongTypeException();
        }
        return entry;
    }

    private StoredEntry createAndPutListEntry(String key) {
        StoredEntry entry = new StoredEntry(DataType.LIST, new ArrayDeque<String>(), StoredEntry.NO_EXPIRY);
        putEntry(key, entry);
        return entry;
    }

    private StoredEntry createAndPutHashEntry(String key) {
        StoredEntry entry = new StoredEntry(DataType.HASH, new LinkedHashMap<String, String>(), StoredEntry.NO_EXPIRY);
        putEntry(key, entry);
        return entry;
    }

    private StoredEntry createAndPutSetEntry(String key) {
        StoredEntry entry = new StoredEntry(DataType.SET, new LinkedHashSet<String>(), StoredEntry.NO_EXPIRY);
        putEntry(key, entry);
        return entry;
    }

    private StoredEntry createAndPutZSetEntry(String key) {
        StoredEntry entry = new StoredEntry(DataType.ZSET, new SortedSet(), StoredEntry.NO_EXPIRY);
        putEntry(key, entry);
        return entry;
    }

    @SuppressWarnings("unchecked")
    private static Deque<String> asList(StoredEntry e) { return (Deque<String>) e.getValue(); }
    @SuppressWarnings("unchecked")
    private static Map<String, String> asHash(StoredEntry e) { return (Map<String, String>) e.getValue(); }
    @SuppressWarnings("unchecked")
    private static Set<String> asSet(StoredEntry e) { return (Set<String>) e.getValue(); }
    private static SortedSet asZSet(StoredEntry e) { return (SortedSet) e.getValue(); }

    private void notifyListWaiters(String key, StoredEntry entry, Deque<String> list) {
        BlockingQueue<ListWaiter> queue = listWaiters.get(key);
        if (queue == null) return;
        while (!list.isEmpty()) {
            ListWaiter waiter = queue.poll();
            if (waiter == null) break;
            String value = waiter.fromLeft ? list.peekFirst() : list.peekLast();
            if (waiter.future.complete(new ListPopResult(key, value))) {
                if (waiter.fromLeft) list.removeFirst();
                else list.removeLast();
            }
        }
        if (list.isEmpty()) removeKey(key);
        else refreshEntryMemory(key, entry);
    }

    public static String formatDouble(double d) {
        if (d == Math.rint(d) && !Double.isInfinite(d) && Math.abs(d) < 1e15) {
            return Long.toString((long) d);
        }
        return Double.toString(d);
    }

    private static String globToRegex(String glob) {
        StringBuilder sb = new StringBuilder("^");
        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);
            switch (c) {
                case '*' -> sb.append(".*");
                case '?' -> sb.append('.');
                case '.', '(', ')', '+', '|', '^', '$', '@', '%', '\\', '[', ']', '{', '}' ->
                        sb.append('\\').append(c);
                default -> sb.append(c);
            }
        }
        sb.append('$');
        return sb.toString();
    }

    @Override
    public void close() {
        if (expiryScheduler != null) {
            expiryScheduler.shutdownNow();
        }
    }

    public record KeySnapshot(boolean existed, StoredEntry entry, long version) {}
    public record ListPopResult(String key, String value) {}
    public record SetResult(boolean applied, String oldValue, long finalExpiresAtMillis) {}
    public record ScanResult(int nextCursor, List<String> keys) {}
    private record ListWaiter(CompletableFuture<ListPopResult> future, boolean fromLeft) {}

    public static class WrongTypeException extends RedisException.WrongTypeException {
        public WrongTypeException() {
            super();
        }
    }
}
