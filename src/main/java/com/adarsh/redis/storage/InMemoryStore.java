package com.adarsh.redis.storage;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Thread-safe in-memory key-value store with TTL expiration, list operations,
 * blocking list pops, and per-key version tracking for optimistic locking.
 */
public class InMemoryStore implements AutoCloseable {

    private final ConcurrentHashMap<String, StoredEntry> data = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> keyVersions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BlockingQueue<CompletableFuture<ListPopResult>>> listWaiters =
            new ConcurrentHashMap<>();
    private final ScheduledExecutorService expiryScheduler;
    private final Object listLock = new Object();

    public InMemoryStore() {
        this(true);
    }

    public InMemoryStore(boolean enableActiveExpiry) {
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

    public void set(String key, String value, long ttlMillis) {
        long expiresAt = ttlMillis > 0 ? System.currentTimeMillis() + ttlMillis : StoredEntry.NO_EXPIRY;
        data.put(key, new StoredEntry(DataType.STRING, value, expiresAt));
        bumpVersion(key);
    }

    public void set(String key, String value) {
        set(key, value, StoredEntry.NO_EXPIRY);
    }

    public String get(String key) {
        StoredEntry entry = getActiveEntry(key);
        if (entry == null) {
            return null;
        }
        if (entry.getType() != DataType.STRING) {
            throw new WrongTypeException();
        }
        return (String) entry.getValue();
    }

    public long incr(String key) {
        AtomicLong result = new AtomicLong();
        data.compute(key, (k, existing) -> {
            long now = System.currentTimeMillis();
            if (existing == null || existing.isExpired(now)) {
                result.set(1L);
                return new StoredEntry(DataType.STRING, "1", StoredEntry.NO_EXPIRY);
            }
            if (existing.getType() != DataType.STRING) {
                throw new WrongTypeException();
            }
            long current;
            try {
                current = Long.parseLong((String) existing.getValue());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("ERR value is not an integer or out of range");
            }
            long next = Math.addExact(current, 1L);
            result.set(next);
            return new StoredEntry(DataType.STRING, Long.toString(next), existing.getExpiresAtMillis());
        });
        bumpVersion(key);
        return result.get();
    }

    public int delete(List<String> keys) {
        int removed = 0;
        long now = System.currentTimeMillis();
        for (String key : keys) {
            StoredEntry prev = data.remove(key);
            if (prev != null && !prev.isExpired(now)) {
                removed++;
                bumpVersion(key);
            }
        }
        return removed;
    }

    public int exists(List<String> keys) {
        int count = 0;
        for (String key : keys) {
            if (getActiveEntry(key) != null) {
                count++;
            }
        }
        return count;
    }

    public String type(String key) {
        StoredEntry entry = getActiveEntry(key);
        return entry == null ? "none" : entry.getType().getRedisName();
    }

    public List<String> keys(String pattern) {
        String regex = globToRegex(pattern);
        Pattern compiled = Pattern.compile(regex);
        long now = System.currentTimeMillis();
        List<String> matched = new ArrayList<>();
        for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
            if (e.getValue().isExpired(now)) {
                data.remove(e.getKey(), e.getValue());
                continue;
            }
            if (compiled.matcher(e.getKey()).matches()) {
                matched.add(e.getKey());
            }
        }
        Collections.sort(matched);
        return matched;
    }

    public long pttl(String key) {
        StoredEntry entry = getActiveEntry(key);
        if (entry == null) {
            return -2;
        }
        if (entry.getExpiresAtMillis() == StoredEntry.NO_EXPIRY) {
            return -1;
        }
        return Math.max(0, entry.getExpiresAtMillis() - System.currentTimeMillis());
    }

    public boolean expire(String key, long ttlMillis) {
        boolean[] updated = {false};
        data.computeIfPresent(key, (k, existing) -> {
            if (existing.isExpired(System.currentTimeMillis())) {
                return null;
            }
            updated[0] = true;
            if (ttlMillis <= 0) {
                return null;
            }
            return new StoredEntry(existing.getType(), existing.getValue(),
                    System.currentTimeMillis() + ttlMillis);
        });
        if (updated[0]) {
            bumpVersion(key);
        }
        return updated[0];
    }

    // ---- List operations ----

    public int rpush(String key, List<String> values) {
        int newSize;
        synchronized (listLock) {
            Deque<String> list = getOrCreateList(key);
            for (String v : values) {
                list.addLast(v);
            }
            newSize = list.size();
            bumpVersion(key);
            notifyListWaiters(key, list);
        }
        return newSize;
    }

    public int lpush(String key, List<String> values) {
        int newSize;
        synchronized (listLock) {
            Deque<String> list = getOrCreateList(key);
            for (String v : values) {
                list.addFirst(v);
            }
            newSize = list.size();
            bumpVersion(key);
            notifyListWaiters(key, list);
        }
        return newSize;
    }

    public List<String> lpop(String key, int count) {
        synchronized (listLock) {
            Deque<String> list = getExistingList(key);
            if (list == null || list.isEmpty()) {
                return null;
            }
            List<String> popped = new ArrayList<>();
            for (int i = 0; i < count && !list.isEmpty(); i++) {
                popped.add(list.removeFirst());
            }
            if (list.isEmpty()) {
                data.remove(key);
            }
            bumpVersion(key);
            return popped;
        }
    }

    public List<String> rpop(String key, int count) {
        synchronized (listLock) {
            Deque<String> list = getExistingList(key);
            if (list == null || list.isEmpty()) {
                return null;
            }
            List<String> popped = new ArrayList<>();
            for (int i = 0; i < count && !list.isEmpty(); i++) {
                popped.add(list.removeLast());
            }
            if (list.isEmpty()) {
                data.remove(key);
            }
            bumpVersion(key);
            return popped;
        }
    }

    public int llen(String key) {
        synchronized (listLock) {
            Deque<String> list = getExistingList(key);
            return list == null ? 0 : list.size();
        }
    }

    public List<String> lrange(String key, int start, int stop) {
        synchronized (listLock) {
            Deque<String> list = getExistingList(key);
            if (list == null || list.isEmpty()) {
                return List.of();
            }
            List<String> snapshot = new ArrayList<>(list);
            int size = snapshot.size();
            int from = start < 0 ? size + start : start;
            int to = stop < 0 ? size + stop : stop;
            from = Math.max(0, from);
            to = Math.min(size - 1, to);
            if (from > to || from >= size) {
                return List.of();
            }
            return List.copyOf(snapshot.subList(from, to + 1));
        }
    }

    public ListPopResult blpop(String key, double timeoutSeconds) throws InterruptedException {
        CompletableFuture<ListPopResult> future;
        synchronized (listLock) {
            Deque<String> list = getExistingList(key);
            if (list != null && !list.isEmpty()) {
                String value = list.removeFirst();
                if (list.isEmpty()) {
                    data.remove(key);
                }
                bumpVersion(key);
                return new ListPopResult(key, value);
            }
            future = new CompletableFuture<>();
            listWaiters.computeIfAbsent(key, k -> new LinkedBlockingQueue<>()).add(future);
        }

        try {
            if (timeoutSeconds <= 0) {
                return future.get();
            }
            long timeoutMillis = Math.max(1L, (long) (timeoutSeconds * 1000));
            return future.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            return null;
        } catch (java.util.concurrent.ExecutionException e) {
            return null;
        } finally {
            BlockingQueue<CompletableFuture<ListPopResult>> queue = listWaiters.get(key);
            if (queue != null) {
                queue.remove(future);
            }
        }
    }

    // ---- Optimistic locking support ----

    public long getVersion(String key) {
        AtomicLong version = keyVersions.get(key);
        return version == null ? 0L : version.get();
    }

    private void bumpVersion(String key) {
        keyVersions.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
    }

    // ---- Internal helpers ----

    private StoredEntry getActiveEntry(String key) {
        StoredEntry entry = data.get(key);
        if (entry == null) {
            return null;
        }
        if (entry.isExpired(System.currentTimeMillis())) {
            data.remove(key, entry);
            return null;
        }
        return entry;
    }

    @SuppressWarnings("unchecked")
    private Deque<String> getOrCreateList(String key) {
        StoredEntry entry = getActiveEntry(key);
        if (entry == null) {
            Deque<String> deque = new ArrayDeque<>();
            data.put(key, new StoredEntry(DataType.LIST, deque, StoredEntry.NO_EXPIRY));
            return deque;
        }
        if (entry.getType() != DataType.LIST) {
            throw new WrongTypeException();
        }
        return (Deque<String>) entry.getValue();
    }

    @SuppressWarnings("unchecked")
    private Deque<String> getExistingList(String key) {
        StoredEntry entry = getActiveEntry(key);
        if (entry == null) {
            return null;
        }
        if (entry.getType() != DataType.LIST) {
            throw new WrongTypeException();
        }
        return (Deque<String>) entry.getValue();
    }

    private void notifyListWaiters(String key, Deque<String> list) {
        BlockingQueue<CompletableFuture<ListPopResult>> queue = listWaiters.get(key);
        if (queue == null) {
            return;
        }
        while (!list.isEmpty()) {
            CompletableFuture<ListPopResult> waiter = queue.poll();
            if (waiter == null) {
                break;
            }
            String value = list.peekFirst();
            if (waiter.complete(new ListPopResult(key, value))) {
                list.removeFirst();
            }
        }
        if (list.isEmpty()) {
            data.remove(key);
        }
    }

    public int evictExpiredKeys() {
        long now = System.currentTimeMillis();
        int evicted = 0;
        for (Map.Entry<String, StoredEntry> e : data.entrySet()) {
            if (e.getValue().isExpired(now) && data.remove(e.getKey(), e.getValue())) {
                bumpVersion(e.getKey());
                evicted++;
            }
        }
        return evicted;
    }

    private static String globToRegex(String glob) {
        StringBuilder sb = new StringBuilder("^");
        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);
            switch (c) {
                case '*' -> sb.append(".*");
                case '?' -> sb.append('.');
                case '.', '(', ')', '+', '|', '^', '$', '@', '%', '\\', '[', ']', '{', '}' -> {
                    sb.append('\\').append(c);
                }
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

    public record ListPopResult(String key, String value) {
    }

    public static class WrongTypeException extends RuntimeException {
        public WrongTypeException() {
            super("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
    }
}
