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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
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
 * Supports {@code always}, {@code everysec}, and {@code no} fsync policies plus safe compaction (rewrite).
 */
public class AofEngine implements AutoCloseable {

    private static final ServerLogger LOG = new ServerLogger("aof");

    private final Path aofPath;
    private final ServerConfig config;
    private final Object writeLock = new Object();
    private final AtomicBoolean dirty = new AtomicBoolean(false);
    private final AtomicBoolean rewriteInProgress = new AtomicBoolean(false);
    private final AtomicLong aofCurrentSize = new AtomicLong(0);
    private final List<byte[]> rewriteDeltaBuffer = new ArrayList<>();
    private volatile String lastWriteStatus = "ok";
    private volatile String lastRewriteStatus = "ok";

    private FileChannel channel;
    private ScheduledExecutorService fsyncScheduler;
    private volatile boolean enabled;

    public AofEngine(ServerConfig config) {
        this.config = config;
        this.aofPath = config.getAofPath();
        this.enabled = config.isAofEnabled();
    }

    public void open() throws IOException {
        if (!enabled) return;
        Path parent = aofPath.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.channel = FileChannel.open(aofPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND);
        this.aofCurrentSize.set(channel.size());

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
    public long getCurrentSizeBytes() { return aofCurrentSize.get(); }
    public String getLastWriteStatus() { return lastWriteStatus; }
    public String getLastRewriteStatus() { return lastRewriteStatus; }

    public void append(List<String> commandArgs) {
        if (!enabled || channel == null) return;
        byte[] encoded = RespSerializer.serializeCommand(commandArgs);
        synchronized (writeLock) {
            try {
                ByteBuffer buf = ByteBuffer.wrap(encoded);
                while (buf.hasRemaining()) {
                    channel.write(buf);
                }
                aofCurrentSize.addAndGet(encoded.length);
                dirty.set(true);
                if (rewriteInProgress.get()) {
                    rewriteDeltaBuffer.add(encoded);
                }
                if (config.getAofFsyncPolicy() == AofFsyncPolicy.ALWAYS) {
                    channel.force(true);
                    dirty.set(false);
                }
                lastWriteStatus = "ok";
            } catch (IOException e) {
                lastWriteStatus = "err";
                LOG.error("Failed to append to AOF", e);
                throw new IllegalStateException("ERR AOF write failed: " + e.getMessage(), e);
            }
        }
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
     */
    public boolean rewriteInBackground(InMemoryStore store) {
        if (!enabled) return false;
        if (!rewriteInProgress.compareAndSet(false, true)) {
            return false;
        }
        Map<String, StoredEntry> snapshot;
        // Lock order MUST always be store.mutationLock -> aof.writeLock to match CommandDispatcher
        synchronized (store.getMutationLock()) {
            synchronized (writeLock) {
                rewriteDeltaBuffer.clear();
                snapshot = store.createDeepSnapshotCopy();
            }
        }
        Thread t = new Thread(() -> performRewrite(snapshot), "redis-aof-rewrite");
        t.setDaemon(true);
        t.start();
        return true;
    }

    public void rewriteSync(InMemoryStore store) throws IOException {
        if (!enabled) return;
        Map<String, StoredEntry> snapshot;
        synchronized (store.getMutationLock()) {
            synchronized (writeLock) {
                rewriteInProgress.set(true);
                rewriteDeltaBuffer.clear();
                snapshot = store.createDeepSnapshotCopy();
            }
        }
        performRewriteInternal(snapshot);
    }

    private void performRewrite(Map<String, StoredEntry> snapshot) {
        try {
            performRewriteInternal(snapshot);
        } catch (IOException e) {
            lastRewriteStatus = "err";
            LOG.error("AOF rewrite failed", e);
            synchronized (writeLock) {
                rewriteDeltaBuffer.clear();
                rewriteInProgress.set(false);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void performRewriteInternal(Map<String, StoredEntry> snapshot) throws IOException {
        Path tmp = aofPath.resolveSibling(aofPath.getFileName() + ".rewrite.tmp");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        long now = System.currentTimeMillis();

        for (Map.Entry<String, StoredEntry> e : snapshot.entrySet()) {
            String key = e.getKey();
            StoredEntry entry = e.getValue();
            if (entry.isExpired(now)) continue;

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
            Files.write(tmp, finalBytes);

            if (channel != null) {
                channel.close();
            }
            try {
                Files.move(tmp, aofPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, aofPath, StandardCopyOption.REPLACE_EXISTING);
            }
            channel = FileChannel.open(aofPath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND);
            channel.force(true);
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
        if (!dirty.get()) return;
        synchronized (writeLock) {
            if (channel != null && dirty.get()) {
                try {
                    channel.force(false);
                    dirty.set(false);
                } catch (IOException e) {
                    lastWriteStatus = "err";
                    LOG.error("Periodic AOF fsync failed", e);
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
            if (channel != null) {
                try {
                    if (dirty.get() && config.getAofFsyncPolicy() != AofFsyncPolicy.NO) {
                        channel.force(true);
                    }
                    channel.close();
                } catch (IOException e) {
                    LOG.error("Error closing AOF channel", e);
                }
                channel = null;
            }
        }
    }

    public record ReplayStats(long commandsReplayed, boolean hadTruncatedTail) {
    }
}
