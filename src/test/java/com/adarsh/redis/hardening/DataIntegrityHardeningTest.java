package com.adarsh.redis.hardening;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.AofFsyncPolicy;
import com.adarsh.redis.config.EvictionPolicy;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.AofEngine;
import com.adarsh.redis.persistence.AofStorage;
import com.adarsh.redis.persistence.RecoveryManager;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespType;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.server.ClientRegistry;
import com.adarsh.redis.server.ClientSession;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.SortedSet;
import com.adarsh.redis.util.RedisException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Exhaustive regression suite for D-01 (collection noeviction), D-02 (absolute TTL persistence),
 * D-03 (AOF failure consistency), and cross-feature interactions.
 */
class DataIntegrityHardeningTest {

    @TempDir
    Path tempDir;

    // ==================== D-01: Collection noeviction correctness ====================

    @Test
    void exactBoundaryAndRejectionAcrossAllCollectionMutations() {
        // 1. Measure exact footprint of a seeded list/hash/set/zset
        long listWithOne;
        try (InMemoryStore measure = new InMemoryStore(false)) {
            measure.rpush("l", List.of("item1"));
            listWithOne = measure.getUsedMemoryBytes();
        }
        ServerConfig exactCfg = ServerConfig.builder()
                .maxMemoryBytes(listWithOne)
                .evictionPolicy(EvictionPolicy.NOEVICTION)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, exactCfg, new ServerMetrics())) {
            // Equal-to-limit succeeds
            assertEquals(1, store.rpush("l", List.of("item1")));
            assertEquals(listWithOne, store.getUsedMemoryBytes());
            long v1 = store.getVersion("l");

            // 1 byte over limit rejected without altering list or version
            assertThrows(RedisException.OutOfMemoryException.class, () -> store.rpush("l", List.of("x")));
            assertThrows(RedisException.OutOfMemoryException.class, () -> store.lpush("l", List.of("x")));
            assertThrows(RedisException.OutOfMemoryException.class, () -> store.lset("l", 0, "item12"));
            assertEquals(List.of("item1"), store.lrange("l", 0, -1));
            assertEquals(listWithOne, store.getUsedMemoryBytes());
            assertEquals(v1, store.getVersion("l"));

            // Same-size LSET succeeds cleanly
            store.lset("l", 0, "item2");
            assertEquals(List.of("item2"), store.lrange("l", 0, -1));

            // Shrinking frees memory so another write fits
            assertEquals(List.of("item2"), store.lpop("l", 1));
            assertEquals(0L, store.getUsedMemoryBytes());
            assertEquals(1, store.lpush("l", List.of("fit")));
        }

        // 2. Hash, Set, SortedSet, String range/incr, Rename all reject cleanly before mutation
        try (InMemoryStore measure = new InMemoryStore(false)) {
            measure.hset("h", Map.of("f", "v"));
            long hashBytes = measure.getUsedMemoryBytes();

            ServerConfig cfg = ServerConfig.builder()
                    .maxMemoryBytes(hashBytes)
                    .evictionPolicy(EvictionPolicy.NOEVICTION)
                    .build();
            try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics())) {
                assertEquals(1, store.hset("h", Map.of("f", "v")));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.hset("h", Map.of("f2", "v2")));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.hincrBy("h", "cnt", 1));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.hincrByFloat("h", "fl", 1.5));
                assertEquals(List.of("f", "v"), store.hgetAll("h"));
                assertEquals(hashBytes, store.getUsedMemoryBytes());

                // Longer rename rejected cleanly without dropping original key
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.rename("h", "much_longer_hash_key"));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.renameNx("h", "much_longer_hash_key"));
                assertEquals("v", store.hget("h", "f"));

                // New set / zset / string rejected with zero ghost keys
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.sadd("s", List.of("m1")));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.zadd("z", List.of(new SortedSet.Entry("m1", 1.0))));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.zincrBy("z", 2.0, "m1"));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.setRange("sr", 10, "abc"));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.incrBy("num", 1));
                assertThrows(RedisException.OutOfMemoryException.class,
                        () -> store.incrByFloat("flt", 0.5));
                assertEquals("none", store.type("s"));
                assertEquals("none", store.type("z"));
                assertEquals("none", store.type("sr"));
                assertEquals("none", store.type("num"));
                assertEquals("none", store.type("flt"));
                assertEquals(hashBytes, store.getUsedMemoryBytes());

                // Duplicate HSET overwrite of same size & HDEL shrink
                assertEquals(0, store.hset("h", Map.of("f", "w")));
                assertEquals(1, store.hdel("h", List.of("f")));
                assertEquals(0L, store.getUsedMemoryBytes());
            }
        }
    }

    @Test
    void rejectedNoEvictionWriteDoesNotEnterAofOrReplication() throws Exception {
        long oneKeyBytes;
        try (InMemoryStore m = new InMemoryStore(false)) {
            m.set("k1", "val1");
            oneKeyBytes = m.getUsedMemoryBytes();
        }
        ServerConfig cfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .maxMemoryBytes(oneKeyBytes)
                .evictionPolicy(EvictionPolicy.NOEVICTION)
                .build();

        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics());
             AofEngine aof = new AofEngine(cfg)) {
            aof.open();
            ReplicationManager repl = new ReplicationManager(cfg);
            CommandDispatcher disp = new CommandDispatcher(store, new PubSubBroker(), repl,
                    cfg, new ServerMetrics(), new ClientRegistry(), new AclManager(null), aof, new SnapshotEngine());

            List<RespValue> replies = new ArrayList<>();
            ClientSession session = capturingSession(replies);

            disp.handleCommand(session, List.of("SET", "k1", "val1"));
            long offsetAfterFirst = repl.getMasterOffset();
            long aofAfterFirst = aof.getCurrentSizeBytes();

            disp.handleCommand(session, List.of("RPUSH", "mylist", "a", "b"));
            assertEquals(RespType.ERROR, replies.get(replies.size() - 1).getType());
            assertTrue(replies.get(replies.size() - 1).asString().startsWith("OOM"));
            assertEquals("none", store.type("mylist"));
            assertEquals(offsetAfterFirst, repl.getMasterOffset());
            assertEquals(aofAfterFirst, aof.getCurrentSizeBytes());
        }
    }

    // ==================== D-02: Absolute TTL persistence & recovery ====================

    @Test
    void relativeTtlsPersistAsAbsoluteAndRespectOfflineElapsedTime() throws Exception {
        MutableClock clock = new MutableClock(1_700_000_000_000L);
        ServerConfig cfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .snapshotEnabled(true)
                .build();

        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics(), clock);
             AofEngine aof = new AofEngine(cfg)) {
            aof.open();
            ReplicationManager repl = new ReplicationManager(cfg);
            CommandDispatcher disp = new CommandDispatcher(store, new PubSubBroker(), repl,
                    cfg, new ServerMetrics(), new ClientRegistry(), new AclManager(null), aof, new SnapshotEngine());
            ClientSession session = capturingSession(new ArrayList<>());

            disp.handleCommand(session, List.of("SET", "shortEx", "v1", "EX", "10"));
            disp.handleCommand(session, List.of("SET", "shortPx", "v2", "PX", "4000"));
            disp.handleCommand(session, List.of("SET", "updated", "v3", "EX", "5"));
            disp.handleCommand(session, List.of("EXPIRE", "updated", "30"));
            disp.handleCommand(session, List.of("SET", "persisted", "v4", "EX", "5"));
            disp.handleCommand(session, List.of("PERSIST", "persisted"));
            disp.handleCommand(session, List.of("SET", "gx", "v5"));
            disp.handleCommand(session, List.of("GETEX", "gx", "EX", "15"));

            // Overflow must return ERR cleanly
            List<RespValue> overflowReplies = new ArrayList<>();
            disp.handleCommand(capturingSession(overflowReplies), List.of("EXPIRE", "persisted", "99999999999999999"));
            assertEquals(RespType.ERROR, overflowReplies.get(0).getType());

            // AOF must contain absolute PXAT / PEXPIREAT, NEVER relative EX / PX / EXPIRE
            String aofText = Files.readString(cfg.getAofPath(), StandardCharsets.UTF_8);
            assertTrue(aofText.contains("PXAT"));
            assertTrue(aofText.contains("PEXPIREAT"));
            assertFalse(aofText.contains("\r\nEX\r\n"));
            assertFalse(aofText.contains("\r\nPX\r\n"));
            assertFalse(aofText.contains("\r\nEXPIRE\r\n"));
        }

        // Simulate 6 seconds offline: shortPx (4s) MUST be expired; shortEx (10s) MUST have ~4s left
        clock.advanceMillis(6_000L);
        try (InMemoryStore recovered = new InMemoryStore(false, cfg, new ServerMetrics(), clock);
             AofEngine aof2 = new AofEngine(cfg)) {
            CommandDispatcher disp = new CommandDispatcher(recovered, new PubSubBroker(), new ReplicationManager(cfg));
            new RecoveryManager(cfg, new SnapshotEngine(), aof2).recover(recovered, disp::executeReplicatedCommand);

            assertNull(recovered.get("shortPx"));
            assertEquals("v1", recovered.get("shortEx"));
            assertEquals(4_000L, recovered.pttl("shortEx"));
            assertEquals(24_000L, recovered.pttl("updated"));
            assertEquals(-1L, recovered.pttl("persisted"));
            assertEquals(9_000L, recovered.pttl("gx"));
        }

        // Simulate another 10 seconds offline (16s total): shortEx & gx expired, updated has 14s left
        clock.advanceMillis(10_000L);
        try (InMemoryStore recovered2 = new InMemoryStore(false, cfg, new ServerMetrics(), clock);
             AofEngine aof3 = new AofEngine(cfg)) {
            CommandDispatcher disp = new CommandDispatcher(recovered2, new PubSubBroker(), new ReplicationManager(cfg));
            new RecoveryManager(cfg, new SnapshotEngine(), aof3).recover(recovered2, disp::executeReplicatedCommand);

            assertNull(recovered2.get("shortEx"));
            assertNull(recovered2.get("gx"));
            assertEquals(14_000L, recovered2.pttl("updated"));
            assertEquals("v4", recovered2.get("persisted"));
        }
    }

    @Test
    void snapshotPlusSubsequentAofUpdatesAndTruncatedTail() throws Exception {
        MutableClock clock = new MutableClock(1_700_000_000_000L);
        ServerConfig cfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .snapshotEnabled(true)
                .build();

        SnapshotEngine snap = new SnapshotEngine();
        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics(), clock)) {
            store.set("snapKey", "initial", 10_000L);
            store.set("expireOffline", "gone", 3_000L);
            snap.saveToFile(store, cfg.getSnapshotPath());
        }
        // Later AOF persists snapKey and appends a truncated tail
        Files.writeString(cfg.getAofPath(),
                "*2\r\n$7\r\nPERSIST\r\n$7\r\nsnapKey\r\n*3\r\n$3\r\nSET\r\n$3\r\nbad",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        clock.advanceMillis(5_000L);
        try (InMemoryStore recovered = new InMemoryStore(false, cfg, new ServerMetrics(), clock);
             AofEngine aof = new AofEngine(cfg)) {
            CommandDispatcher disp = new CommandDispatcher(recovered, new PubSubBroker(), new ReplicationManager(cfg));
            var report = new RecoveryManager(cfg, snap, aof).recover(recovered, disp::executeReplicatedCommand);

            assertEquals(2, report.snapshotKeysLoaded());
            assertTrue(report.aofHadTruncatedTail());
            assertNull(recovered.get("expireOffline"));
            assertEquals("initial", recovered.get("snapKey"));
            assertEquals(-1L, recovered.pttl("snapKey"));
        }
    }

    // ==================== D-03: AOF failure consistency ====================

    @Test
    void aofAppendAndFsyncFailuresRollBackMemoryBlockReplicationAndDisableWrites() throws Exception {
        FaultyAofStorage faulty = new FaultyAofStorage();
        ServerConfig cfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .build();

        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics());
             AofEngine aof = new AofEngine(cfg, faulty)) {
            aof.open();
            ReplicationManager repl = new ReplicationManager(cfg);
            CommandDispatcher disp = new CommandDispatcher(store, new PubSubBroker(), repl,
                    cfg, new ServerMetrics(), new ClientRegistry(), new AclManager(null), aof, new SnapshotEngine());
            List<RespValue> replies = new ArrayList<>();
            ClientSession session = capturingSession(replies);

            // Normal write succeeds
            disp.handleCommand(session, List.of("SET", "base", "ok"));
            long offsetBefore = repl.getMasterOffset();
            int aofBefore = faulty.committedBytes.size();

            // 1. Inject append failure -> rolled back, not replicated, degraded mode entered
            faulty.failWrite.set(true);
            disp.handleCommand(session, List.of("SET", "base", "mutated"));
            assertEquals(RespType.ERROR, replies.get(replies.size() - 1).getType());
            assertTrue(replies.get(replies.size() - 1).asString().startsWith("MISCONF"));
            assertEquals("ok", store.get("base"));
            assertEquals(offsetBefore, repl.getMasterOffset());
            assertEquals(aofBefore, faulty.committedBytes.size());
            assertTrue(aof.isWriteDisabled());

            // Subsequent writes must be rejected while degraded
            faulty.failWrite.set(false);
            disp.handleCommand(session, List.of("SET", "after", "blocked"));
            assertTrue(replies.get(replies.size() - 1).asString().startsWith("MISCONF"));
            assertNull(store.get("after"));

            // INFO persistence reports degraded mode honestly
            disp.handleCommand(session, List.of("INFO", "persistence"));
            assertTrue(replies.get(replies.size() - 1).asString().contains("aof_write_disabled:1"));
        }

        // 2. Inject ALWAYS fsync failure -> memory rolled back, not replicated, degraded mode entered
        FaultyAofStorage fsyncFault = new FaultyAofStorage();
        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics());
             AofEngine aof = new AofEngine(cfg, fsyncFault)) {
            aof.open();
            ReplicationManager repl = new ReplicationManager(cfg);
            CommandDispatcher disp = new CommandDispatcher(store, new PubSubBroker(), repl,
                    cfg, new ServerMetrics(), new ClientRegistry(), new AclManager(null), aof, new SnapshotEngine());
            List<RespValue> replies = new ArrayList<>();
            ClientSession session = capturingSession(replies);

            fsyncFault.failFlush.set(true);
            disp.handleCommand(session, List.of("SET", "k", "v"));
            assertTrue(replies.get(0).asString().startsWith("MISCONF"));
            assertNull(store.get("k"));
            assertEquals(0L, repl.getMasterOffset());
            assertTrue(aof.isWriteDisabled());
        }

        // 3. Inject EVERYSEC periodic fsync failure -> enters degraded mode
        ServerConfig everySecCfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.EVERYSEC)
                .build();
        FaultyAofStorage everySecFault = new FaultyAofStorage();
        try (InMemoryStore store = new InMemoryStore(false, everySecCfg, new ServerMetrics());
             AofEngine aof = new AofEngine(everySecCfg, everySecFault)) {
            aof.open();
            aof.append(List.of("SET", "a", "1"));
            everySecFault.failFlush.set(true);
            aof.runFsyncNow();
            assertTrue(aof.isWriteDisabled());
            assertEquals("err", aof.getLastWriteStatus());
        }
    }

    @Test
    void multiExecRollsBackEntireBatchOnAofFailureAndHandlesNoEviction() throws Exception {
        FaultyAofStorage faulty = new FaultyAofStorage();
        ServerConfig cfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .build();

        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics());
             AofEngine aof = new AofEngine(cfg, faulty)) {
            aof.open();
            ReplicationManager repl = new ReplicationManager(cfg);
            CommandDispatcher disp = new CommandDispatcher(store, new PubSubBroker(), repl,
                    cfg, new ServerMetrics(), new ClientRegistry(), new AclManager(null), aof, new SnapshotEngine());
            List<RespValue> replies = new ArrayList<>();
            ClientSession session = capturingSession(replies);

            disp.handleCommand(session, List.of("SET", "x", "10"));
            long offsetBefore = repl.getMasterOffset();

            faulty.failWrite.set(true);
            disp.handleCommand(session, List.of("MULTI"));
            disp.handleCommand(session, List.of("SET", "x", "20"));
            disp.handleCommand(session, List.of("RPUSH", "l", "a", "b"));
            disp.handleCommand(session, List.of("EXEC"));

            assertTrue(replies.get(replies.size() - 1).asString().startsWith("MISCONF"));
            assertEquals("10", store.get("x"));
            assertEquals("none", store.type("l"));
            assertEquals(offsetBefore, repl.getMasterOffset());
        }

        // Rewrite failure preserves live AOF and clears rewriteInProgress flag
        FaultyAofStorage rewriteFault = new FaultyAofStorage();
        rewriteFault.failReplace.set(true);
        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics());
             AofEngine aof = new AofEngine(cfg, rewriteFault)) {
            aof.open();
            store.set("keep", "yes");
            aof.append(List.of("SET", "keep", "yes"));
            int sizeBefore = rewriteFault.committedBytes.size();
            assertThrows(IOException.class, () -> aof.rewriteSync(store));
            assertFalse(aof.isRewriteInProgress());
            assertEquals("err", aof.getLastRewriteStatus());
            assertEquals(sizeBefore, rewriteFault.committedBytes.size());
            assertFalse(aof.isWriteDisabled()); // live AOF still healthy!
        }
    }

    @Test
    void transactionWithNoEvictionRejectsOnlyOverLimitCommand() {
        long oneKeyBytes;
        try (InMemoryStore m = new InMemoryStore(false)) {
            m.set("k1", "v1");
            oneKeyBytes = m.getUsedMemoryBytes();
        }
        ServerConfig cfg = ServerConfig.builder()
                .maxMemoryBytes(oneKeyBytes)
                .evictionPolicy(EvictionPolicy.NOEVICTION)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics())) {
            CommandDispatcher disp = new CommandDispatcher(store, new PubSubBroker(), new ReplicationManager(cfg),
                    cfg, new ServerMetrics(), new ClientRegistry(), new AclManager(null), new AofEngine(cfg), new SnapshotEngine());
            List<RespValue> replies = new ArrayList<>();
            ClientSession s = capturingSession(replies);

            disp.handleCommand(s, List.of("MULTI"));
            disp.handleCommand(s, List.of("SET", "k1", "v2"));
            disp.handleCommand(s, List.of("SET", "k2", "too-big"));
            disp.handleCommand(s, List.of("EXEC"));

            RespValue tx = replies.get(replies.size() - 1);
            assertEquals(RespValue.OK, tx.asArray().get(0));
            assertEquals(RespType.ERROR, tx.asArray().get(1).getType());
            assertTrue(tx.asArray().get(1).asString().startsWith("OOM"));
            assertEquals("v2", store.get("k1"));
            assertNull(store.get("k2"));
        }
    }

    // ==================== Helpers ====================

    private static ClientSession capturingSession(List<RespValue> sink) {
        return new ClientSession(1L, null, new ByteArrayOutputStream(), true) {
            @Override
            public boolean sendAsync(RespValue value) {
                sink.add(value);
                return true;
            }
        };
    }

    private static final class FaultyAofStorage implements AofStorage {
        final ByteArrayOutputStream committedBytes = new ByteArrayOutputStream();
        final AtomicBoolean open = new AtomicBoolean(false);
        final AtomicBoolean failWrite = new AtomicBoolean(false);
        final AtomicBoolean failFlush = new AtomicBoolean(false);
        final AtomicBoolean failReplace = new AtomicBoolean(false);

        @Override public void open(Path path) { open.set(true); }

        @Override
        public void writeFully(byte[] bytes) throws IOException {
            if (!open.get()) throw new IOException("storage closed");
            if (failWrite.get()) throw new IOException("injected disk write failure");
            committedBytes.write(bytes);
        }

        @Override
        public void flush(boolean includeMetadata) throws IOException {
            if (!open.get()) throw new IOException("storage closed");
            if (failFlush.get()) throw new IOException("injected fsync failure");
        }

        @Override public long size() { return committedBytes.size(); }

        @Override
        public void replaceAtomically(Path path, byte[] contents) throws IOException {
            if (failReplace.get()) throw new IOException("injected rewrite failure");
            committedBytes.reset();
            committedBytes.write(contents);
        }

        @Override public boolean isOpen() { return open.get(); }
        @Override public void close() { open.set(false); }
    }

    private static final class MutableClock extends Clock {
        private long nowMillis;
        MutableClock(long startMillis) { this.nowMillis = startMillis; }
        void advanceMillis(long delta) { this.nowMillis += delta; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(nowMillis); }
    }
}
