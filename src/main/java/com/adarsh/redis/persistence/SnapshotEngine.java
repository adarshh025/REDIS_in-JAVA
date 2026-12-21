package com.adarsh.redis.persistence;

import com.adarsh.redis.storage.DataType;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.SortedSet;
import com.adarsh.redis.storage.StoredEntry;
import com.adarsh.redis.util.ServerLogger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/**
 * Native binary snapshot engine ("RDBJ" v1 format) with typed entry serialization,
 * expiration timestamps, and CRC32 integrity verification.
 *
 * <p>Reused for both disk persistence (SAVE/BGSAVE) and real master-to-replica full sync (PSYNC).
 * Note: This is a native Java snapshot format, distinct from Redis C RDB binary format.
 */
public class SnapshotEngine {

    private static final ServerLogger LOG = new ServerLogger("snapshot");
    private static final byte[] MAGIC = "RDBJ".getBytes(StandardCharsets.US_ASCII);
    private static final int FORMAT_VERSION = 1;

    private final AtomicLong lastSaveEpochSeconds = new AtomicLong(0);
    private final AtomicBoolean bgSaveInProgress = new AtomicBoolean(false);
    private volatile String lastSaveStatus = "ok";

    public long getLastSaveEpochSeconds() { return lastSaveEpochSeconds.get(); }
    public boolean isBgSaveInProgress() { return bgSaveInProgress.get(); }
    public String getLastSaveStatus() { return lastSaveStatus; }

    public byte[] serialize(InMemoryStore store) throws IOException {
        Map<String, StoredEntry> entries = store.createDeepSnapshotCopy();
        return serializeEntries(entries);
    }

    public byte[] serializeEntries(Map<String, StoredEntry> entries) throws IOException {
        ByteArrayOutputStream rawOut = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(rawOut)) {
            dos.write(MAGIC);
            dos.writeInt(FORMAT_VERSION);
            dos.writeLong(System.currentTimeMillis());
            dos.writeInt(entries.size());

            for (Map.Entry<String, StoredEntry> e : entries.entrySet()) {
                writeString(dos, e.getKey());
                StoredEntry entry = e.getValue();
                dos.writeByte(entry.getType().getSnapshotTag());
                dos.writeLong(entry.getExpiresAtMillis());
                writeValue(dos, entry);
            }
            dos.flush();
        }
        byte[] payload = rawOut.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(payload);

        ByteArrayOutputStream finalOut = new ByteArrayOutputStream(payload.length + 8);
        finalOut.write(payload);
        try (DataOutputStream dos = new DataOutputStream(finalOut)) {
            dos.writeLong(crc.getValue());
        }
        return finalOut.toByteArray();
    }

    public Map<String, StoredEntry> deserialize(byte[] data) throws IOException {
        if (data == null || data.length < MAGIC.length + 4 + 8 + 4 + 8) {
            throw new IOException("Snapshot file is truncated or too small");
        }
        int payloadLen = data.length - 8;
        CRC32 crc = new CRC32();
        crc.update(data, 0, payloadLen);
        long computedChecksum = crc.getValue();

        long storedChecksum;
        try (DataInputStream checkIn = new DataInputStream(new ByteArrayInputStream(data, payloadLen, 8))) {
            storedChecksum = checkIn.readLong();
        }
        if (computedChecksum != storedChecksum) {
            throw new IOException("Snapshot CRC32 checksum mismatch (expected " + storedChecksum
                    + ", computed " + computedChecksum + ")");
        }

        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data, 0, payloadLen))) {
            byte[] magic = new byte[MAGIC.length];
            dis.readFully(magic);
            for (int i = 0; i < MAGIC.length; i++) {
                if (magic[i] != MAGIC[i]) {
                    throw new IOException("Invalid snapshot magic header");
                }
            }
            int version = dis.readInt();
            if (version != FORMAT_VERSION) {
                throw new IOException("Unsupported snapshot format version: " + version);
            }
            dis.readLong(); // snapshot creation timestamp
            int count = dis.readInt();
            if (count < 0) {
                throw new IOException("Invalid snapshot entry count: " + count);
            }
            Map<String, StoredEntry> entries = new LinkedHashMap<>(Math.min(count, 1024));
            for (int i = 0; i < count; i++) {
                String key = readString(dis);
                DataType type = DataType.fromSnapshotTag(dis.readByte());
                long expiresAt = dis.readLong();
                Object value = readValue(dis, type);
                entries.put(key, new StoredEntry(type, value, expiresAt));
            }
            return entries;
        }
    }

    public void saveToFile(InMemoryStore store, Path path) throws IOException {
        byte[] bytes = serialize(store);
        writeAtomically(path, bytes);
        lastSaveEpochSeconds.set(System.currentTimeMillis() / 1000L);
        lastSaveStatus = "ok";
        LOG.info("Snapshot saved path=" + path + " bytes=" + bytes.length);
    }

    public boolean saveInBackground(InMemoryStore store, Path path) {
        if (!bgSaveInProgress.compareAndSet(false, true)) {
            return false;
        }
        // Capture deep copy synchronously on caller thread for point-in-time consistency
        Map<String, StoredEntry> snapshotCopy = store.createDeepSnapshotCopy();
        Thread t = new Thread(() -> {
            try {
                byte[] bytes = serializeEntries(snapshotCopy);
                writeAtomically(path, bytes);
                lastSaveEpochSeconds.set(System.currentTimeMillis() / 1000L);
                lastSaveStatus = "ok";
                LOG.info("Background snapshot saved path=" + path + " keys=" + snapshotCopy.size()
                        + " bytes=" + bytes.length);
            } catch (Exception e) {
                lastSaveStatus = "err";
                LOG.error("Background snapshot failed", e);
            } finally {
                bgSaveInProgress.set(false);
            }
        }, "redis-bgsave");
        t.setDaemon(true);
        t.start();
        return true;
    }

    public int loadFromFile(InMemoryStore store, Path path) throws IOException {
        if (!Files.exists(path)) {
            return 0;
        }
        byte[] data = Files.readAllBytes(path);
        Map<String, StoredEntry> entries = deserialize(data);
        store.loadFromSnapshot(entries);
        LOG.info("Snapshot loaded path=" + path + " keys=" + entries.size());
        return entries.size();
    }

    private static void writeAtomically(Path target, byte[] bytes) throws IOException {
        Path parent = target.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        Files.write(tmp, bytes);
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    @SuppressWarnings("unchecked")
    private static void writeValue(DataOutputStream dos, StoredEntry entry) throws IOException {
        switch (entry.getType()) {
            case STRING -> writeString(dos, (String) entry.getValue());
            case LIST -> {
                Deque<String> list = (Deque<String>) entry.getValue();
                dos.writeInt(list.size());
                for (String item : list) writeString(dos, item);
            }
            case HASH -> {
                Map<String, String> map = (Map<String, String>) entry.getValue();
                dos.writeInt(map.size());
                for (Map.Entry<String, String> e : map.entrySet()) {
                    writeString(dos, e.getKey());
                    writeString(dos, e.getValue());
                }
            }
            case SET -> {
                Set<String> set = (Set<String>) entry.getValue();
                dos.writeInt(set.size());
                for (String item : set) writeString(dos, item);
            }
            case ZSET -> {
                SortedSet zset = (SortedSet) entry.getValue();
                var entries = zset.allEntries();
                dos.writeInt(entries.size());
                for (SortedSet.Entry ze : entries) {
                    writeString(dos, ze.member());
                    dos.writeDouble(ze.score());
                }
            }
        }
    }

    private static Object readValue(DataInputStream dis, DataType type) throws IOException {
        return switch (type) {
            case STRING -> readString(dis);
            case LIST -> {
                int len = readCount(dis);
                Deque<String> list = new ArrayDeque<>(Math.min(len, 1024));
                for (int i = 0; i < len; i++) list.addLast(readString(dis));
                yield list;
            }
            case HASH -> {
                int len = readCount(dis);
                Map<String, String> map = new LinkedHashMap<>(Math.min(len, 1024));
                for (int i = 0; i < len; i++) {
                    String k = readString(dis);
                    String v = readString(dis);
                    map.put(k, v);
                }
                yield map;
            }
            case SET -> {
                int len = readCount(dis);
                Set<String> set = new LinkedHashSet<>(Math.min(len, 1024));
                for (int i = 0; i < len; i++) set.add(readString(dis));
                yield set;
            }
            case ZSET -> {
                int len = readCount(dis);
                SortedSet zset = new SortedSet();
                for (int i = 0; i < len; i++) {
                    String member = readString(dis);
                    double score = dis.readDouble();
                    zset.add(member, score);
                }
                yield zset;
            }
        };
    }

    private static int readCount(DataInputStream dis) throws IOException {
        int n = dis.readInt();
        if (n < 0) throw new IOException("Negative collection length in snapshot: " + n);
        return n;
    }

    private static void writeString(DataOutputStream dos, String s) throws IOException {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        dos.writeInt(bytes.length);
        dos.write(bytes);
    }

    private static String readString(DataInputStream dis) throws IOException {
        int len = dis.readInt();
        if (len < 0) throw new IOException("Negative string length in snapshot: " + len);
        byte[] bytes = new byte[len];
        dis.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
