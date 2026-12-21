package com.adarsh.redis.persistence;

import com.adarsh.redis.config.AofFsyncPolicy;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.SortedSet;
import com.adarsh.redis.storage.StoredEntry;
import com.adarsh.redis.util.ServerLogger;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Append-Only File (AOF) persistence engine logging mutating commands in RESP2 wire format.
 *
 * <p>Guarantees:
 * <ul>
 *   <li>Uses {@link AofStorage} abstraction for clean fault injection and truncate-on-partial-write.</li>
 *   <li>Enters explicit write-disabled (degraded) mode on unrecoverable append or fsync failure so
 *       subsequent writes cannot silently diverge from disk.</li>
 *   <li>Strict lock order: callers acquire {@code store.getMutationLock()} before {@code writeLock}.</li>
 * </ul>
 */
public class AofEngine implements AutoCloseable {

    private static final ServerLogger LOG = new ServerLogger("aof");

    private final Path aofPath;
    private final ServerConfig config;
    private final AofStorage storage;
    private final Object writeLock = new Object();
    private final AtomicBoolean dirty = new AtomicBoolean(false);
    private final AtomicBoolean rewriteInProgress = new AtomicBoolean(false);
    private final AtomicBoolean writeDisabled = new AtomicBoolean(false);
    private final AtomicLong aofCurrentSize = new AtomicLong(0);
    private final List<byte[]> rewriteDeltaBuffer = new ArrayList<>();
    private volatile String lastWriteStatus = "ok";
    private volatile String lastRewriteStatus = "ok";
    private volatile String lastError = "";

    private ScheduledExecutorService fsyncScheduler;
    private volatile boolean enabled;

    public AofEngine(ServerConfig config) {
        this(config, new FileChannelAofStorage());
    }

    public AofEngine(ServerConfig config, AofStorage storage) {
        this.config = config;
        this.aofPath = config.getAofPath();
        this.enabled = config.isAofEnabled();
        this.storage = storage;
    }

    public void open() throws IOException {
        if (!enabled) return;
        synchronized (writeLock) {
            storage.open(aofPath);
            aofCurrentSize.set(storage.size());
            writeDisabled.set(false);
            lastWriteStatus = "ok";
            lastError = "";
        }

        this.fsyncScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "redis-aof-fsync");
            t.setDaemon(true);
            return t;
        });
        this.fsyncScheduler.scheduleAtFixedRate(this::periodicFsync, 1, 1, TimeUnit.SECONDS);
        LOG.info("AOF opened path=" + aofPath + " fsync=" + config.getAofFsyncPolicy().getConfigValue());
    }

    public boolean isEnabled() { return enabled; }
    public boolean isRewriteInProgress() { return rewriteInProgress.get(); }
    public boolean isWriteDisabled() { return writeDisabled.get(); }
    public long getCurrentSizeBytes() { return aofCurrentSize.get(); }
    public String getLastWriteStatus() { return lastWriteStatus; }
    public String getLastRewriteStatus() { return lastRewriteStatus; }
    public String getLastError() { return lastError; }

    public void append(List<String> commandArgs) {
        appendBatch(List.of(commandArgs));
    }

    /**
     * Appends one or more commands as a single contiguous byte buffer.
     * Throws {@link AofPersistenceException} if persistence fails and transitions AOF into
     * write-disabled degraded mode.
     */
    public void appendBatch(List<List<String>> commands) {
        if (!enabled || commands.isEmpty()) return;
        if (writeDisabled.get()) {
            throw new AofPersistenceException(
                    "MISCONF AOF writes are disabled due to prior persistence error: " + lastError);
        }

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try {
            for (List<String> cmd : commands) {
                baos.write(RespSerializer.serializeCommand(cmd));
            }
        } catch (IOException e) {
            throw new AofPersistenceException("ERR failed to encode AOF batch: " + e.getMessage(), e);
        }
        byte[] encoded = baos.toByteArray();

        synchronized (writeLock) {
            if (writeDisabled.get()) {
                throw new AofPersistenceException(
                        "MISCONF AOF writes are disabled due to prior persistence error: " + lastError);
            }
            if (!storage.isOpen()) {
                markDegraded("AOF storage is closed");
                throw new AofPersistenceException("MISCONF AOF storage is closed");
            }
            try {
                storage.writeFully(encoded);
                dirty.set(true);
                if (config.getAofFsyncPolicy() == AofFsyncPolicy.ALWAYS) {
                    storage.flush(true);
                    dirty.set(false);
                }
                aofCurrentSize.addAndGet(encoded.length);
                if (rewriteInProgress.get()) {
                    rewriteDeltaBuffer.add(encoded);
                }
                lastWriteStatus = "ok";
            } catch (IOException e) {
                String msg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                markDegraded(msg);
                LOG.error("AOF append/fsync failed; entering write-disabled degraded mode", e);
                throw new AofPersistenceException("MISCONF AOF persistence failed: " + msg, e);
            }
        }
    }

    /**
     * Triggers an immediate fsync check (useful for testing {@code everysec} failure handling deterministically).
     */
    public void runFsyncNow() {
        periodicFsync();
    }

    private void markDegraded(String reason) {
        this.lastWriteStatus = "err";
        this.lastError = reason == null ? "unknown error" : reason;
        this.writeDisabled.set(true);
    }

    /**
     * Replays all valid RESP2 commands from the AOF file, stopping cleanly on a truncated/corrupt tail.
     */
    public ReplayStats replay(Path path, Consumer<List<String>> executor) throws IOException {
        if (!Files.exists(path)) {
            return new ReplayStats(0, false);
        }
        long replayed = 0;
        boolean truncatedTail = false;
        try (BufferedInputStream in = new BufferedInputStream(Files.newInputStream(path))) {
            RespParser parser = new RespParser(in);
            while (true) {
                try {
                    RespParser.ParsedCommand cmd = parser.readCommand();
                    if (cmd == null) break;
                    if (!cmd.isEmpty()) {
                        executor.accept(cmd.args());
                        replayed++;
                    }
                } catch (EOFException e) {
                    truncatedTail = true;
                    LOG.warn("Detected truncated tail in AOF at offset=" + parser.getBytesRead()
                            + " after replaying " + replayed + " commands");
                    break;
                } catch (IOException e) {
                    truncatedTail = true;
                    LOG.warn("Detected corrupt record in AOF at offset=" + parser.getBytesRead()
                            + ": " + e.getMessage());
                    break;
                }
            }
        }
        LOG.info("AOF replay complete path=" + path + " commands=" + replayed + " truncatedTail=" + truncatedTail);
        return new ReplayStats(replayed, truncatedTail);
    }

    /**
     * Compacts the AOF file from the current point-in-time store state without losing concurrent writes.
     * Lock order MUST always be {@code store.getMutationLock() -> writeLock}.
     */
    public boolean rewriteInBackground(InMemoryStore store) {
        if (!enabled) return false;
        if (!rewriteInProgress.compareAndSet(false, true)) {
            return false;
        }
        Map<String, StoredEntry> snapshot;
        synchronized (store.getMutationLock()) {
            synchronized (writeLock) {
                rewriteDeltaBuffer.clear();
                snapshot = store.createDeepSnapshotCopy();
            }
        }
        Thread t = new Thread(() -> performRewrite(snapshot, store.currentTimeMillis()), "redis-aof-rewrite");
        t.setDaemon(true);
        t.start();
        return true;
    }

    public void rewriteSync(InMemoryStore store) throws IOException {
        if (!enabled) return;
        if (!rewriteInProgress.compareAndSet(false, true)) {
            throw new IOException("ERR Background append only file rewriting already in progress");
        }
        Map<String, StoredEntry> snapshot;
        synchronized (store.getMutationLock()) {
            synchronized (writeLock) {
                rewriteDeltaBuffer.clear();
                snapshot = store.createDeepSnapshotCopy();
            }
        }
        try {
            performRewriteInternal(snapshot, store.currentTimeMillis());
        } catch (IOException e) {
            lastRewriteStatus = "err";
            lastError = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            synchronized (writeLock) {
                rewriteDeltaBuffer.clear();
                rewriteInProgress.set(false);
            }
            throw e;
        }
    }

    private void performRewrite(Map<String, StoredEntry> snapshot, long nowMillis) {
        try {
            performRewriteInternal(snapshot, nowMillis);
        } catch (IOException e) {
            lastRewriteStatus = "err";
            lastError = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            LOG.error("AOF rewrite failed; live AOF preserved", e);
            synchronized (writeLock) {
                rewriteDeltaBuffer.clear();
                rewriteInProgress.set(false);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void performRewriteInternal(Map<String, StoredEntry> snapshot, long nowMillis) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        for (Map.Entry<String, StoredEntry> e : snapshot.entrySet()) {
            String key = e.getKey();
            StoredEntry entry = e.getValue();
            if (entry.isExpired(nowMillis)) continue;

            switch (entry.getType()) {
                case STRING -> out.write(RespSerializer.serializeCommand("SET", key, (String) entry.getValue()));
                case LIST -> {
                    Deque<String> list = (Deque<String>) entry.getValue();
                    if (!list.isEmpty()) {
                        List<String> args = new ArrayList<>(list.size() + 2);
                        args.add("RPUSH");
                        args.add(key);
                        args.addAll(list);
                        out.write(RespSerializer.serializeCommand(args));
                    }
                }
                case HASH -> {
                    Map<String, String> map = (Map<String, String>) entry.getValue();
                    if (!map.isEmpty()) {
                        List<String> args = new ArrayList<>(map.size() * 2 + 2);
                        args.add("HSET");
                        args.add(key);
                        for (Map.Entry<String, String> f : map.entrySet()) {
                            args.add(f.getKey());
                            args.add(f.getValue());
                        }
                        out.write(RespSerializer.serializeCommand(args));
                    }
                }
                case SET -> {
                    Set<String> set = (Set<String>) entry.getValue();
                    if (!set.isEmpty()) {
                        List<String> args = new ArrayList<>(set.size() + 2);
                        args.add("SADD");
                        args.add(key);
                        args.addAll(set);
                        out.write(RespSerializer.serializeCommand(args));
                    }
                }
                case ZSET -> {
                    SortedSet zset = (SortedSet) entry.getValue();
                    var entries = zset.allEntries();
                    if (!entries.isEmpty()) {
                        List<String> args = new ArrayList<>(entries.size() * 2 + 2);
                        args.add("ZADD");
                        args.add(key);
                        for (SortedSet.Entry ze : entries) {
                            args.add(InMemoryStore.formatDouble(ze.score()));
                            args.add(ze.member());
                        }
                        out.write(RespSerializer.serializeCommand(args));
                    }
                }
            }
            if (entry.hasExpiry()) {
                out.write(RespSerializer.serializeCommand("PEXPIREAT", key, Long.toString(entry.getExpiresAtMillis())));
            }
        }

        synchronized (writeLock) {
            for (byte[] delta : rewriteDeltaBuffer) {
                out.write(delta);
            }
            byte[] finalBytes = out.toByteArray();
            storage.replaceAtomically(aofPath, finalBytes);
            aofCurrentSize.set(finalBytes.length);
            dirty.set(false);
            rewriteDeltaBuffer.clear();
            rewriteInProgress.set(false);
            lastRewriteStatus = "ok";
            LOG.info("AOF rewrite completed path=" + aofPath + " bytes=" + finalBytes.length);
        }
    }

    private void periodicFsync() {
        if (!enabled || config.getAofFsyncPolicy() != AofFsyncPolicy.EVERYSEC) return;
        if (!dirty.get() || writeDisabled.get()) return;
        synchronized (writeLock) {
            if (storage.isOpen() && dirty.get() && !writeDisabled.get()) {
                try {
                    storage.flush(false);
                    dirty.set(false);
                    lastWriteStatus = "ok";
                } catch (IOException e) {
                    String msg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    markDegraded("everysec fsync failed: " + msg);
                    LOG.error("Periodic AOF fsync failed; entering write-disabled degraded mode", e);
                }
            }
        }
    }

    @Override
    public void close() {
        if (fsyncScheduler != null) {
            fsyncScheduler.shutdownNow();
        }
        synchronized (writeLock) {
            try {
                if (storage.isOpen()) {
                    if (dirty.get() && !writeDisabled.get() && config.getAofFsyncPolicy() != AofFsyncPolicy.NO) {
                        storage.flush(true);
                    }
                    storage.close();
                }
            } catch (IOException e) {
                markDegraded("close/fsync failed: " + e.getMessage());
                LOG.error("Error closing AOF storage", e);
            }
        }
    }

    public record ReplayStats(long commandsReplayed, boolean hadTruncatedTail) {
    }

    public static class AofPersistenceException extends RuntimeException {
        public AofPersistenceException(String message) {
            super(message);
        }

        public AofPersistenceException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
