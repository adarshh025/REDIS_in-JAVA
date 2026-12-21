package com.adarsh.redis.persistence;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.AofFsyncPolicy;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.SortedSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class PersistenceAndRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void binarySnapshotRoundTripAllTypesAndDetectsCorruption() throws Exception {
        SnapshotEngine engine = new SnapshotEngine();
        Path file = tempDir.resolve("dump.rdbj");

        try (InMemoryStore src = new InMemoryStore(false);
             InMemoryStore dst = new InMemoryStore(false)) {
            src.set("str", "hello", 60_000);
            src.rpush("list", List.of("one", "two"));
            src.hset("hash", Map.of("k1", "v1", "k2", "v2"));
            src.sadd("set", List.of("x", "y"));
            src.zadd("zset", List.of(new SortedSet.Entry("p1", 10.5), new SortedSet.Entry("p2", 20.0)));

            engine.saveToFile(src, file);
            assertTrue(Files.exists(file));

            int loaded = engine.loadFromFile(dst, file);
            assertEquals(5, loaded);
            assertEquals("hello", dst.get("str"));
            assertTrue(dst.pttl("str") > 0);
            assertEquals(List.of("one", "two"), dst.lrange("list", 0, -1));
            assertEquals("v1", dst.hget("hash", "k1"));
            assertTrue(dst.sismember("set", "x"));
            assertEquals(10.5, dst.zscore("zset", "p1"));

            // Corrupt a single byte and confirm CRC32 detects it
            byte[] bytes = Files.readAllBytes(file);
            bytes[10] ^= 0xFF;
            Path corrupt = tempDir.resolve("corrupt.rdbj");
            Files.write(corrupt, bytes);
            assertThrows(Exception.class, () -> engine.loadFromFile(dst, corrupt));
        }
    }

    @Test
    void aofAppendReplayTruncatedTailAndCompaction() throws Exception {
        ServerConfig cfg = ServerConfig.builder()
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .snapshotEnabled(true)
                .build();

        try (InMemoryStore src = new InMemoryStore(false);
             AofEngine aof = new AofEngine(cfg)) {
            aof.open();
            src.set("counter", "1");
            aof.append(List.of("SET", "counter", "1"));
            src.incr("counter");
            aof.append(List.of("INCR", "counter"));
            src.rpush("items", List.of("a", "b"));
            aof.append(List.of("RPUSH", "items", "a", "b"));
            src.hset("profile", Map.of("name", "Adarsh"));
            aof.append(List.of("HSET", "profile", "name", "Adarsh"));

            long beforeRewrite = aof.getCurrentSizeBytes();
            // Add overwritten keys to make rewrite compact meaningfully
            for (int i = 0; i < 20; i++) {
                src.set("temp", "val-" + i);
                aof.append(List.of("SET", "temp", "val-" + i));
            }
            aof.rewriteSync(src);
            assertTrue(aof.getCurrentSizeBytes() < beforeRewrite + 300);
        }

        // Simulate crash leaving a truncated command tail
        Files.writeString(cfg.getAofPath(), "*3\r\n$3\r\nSET\r\n$3\r\nbad", StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);

        try (InMemoryStore recovered = new InMemoryStore(false);
             AofEngine aof2 = new AofEngine(cfg)) {
            SnapshotEngine snap = new SnapshotEngine();
            CommandDispatcher dispatcher = new CommandDispatcher(recovered, new PubSubBroker(), new ReplicationManager(cfg));
            RecoveryManager recovery = new RecoveryManager(cfg, snap, aof2);
            var report = recovery.recover(recovered, dispatcher::executeReplicatedCommand);

            assertTrue(report.aofHadTruncatedTail());
            assertTrue(report.aofCommandsReplayed() >= 4);
            assertEquals("2", recovered.get("counter"));
            assertEquals(List.of("a", "b"), recovered.lrange("items", 0, -1));
            assertEquals("Adarsh", recovered.hget("profile", "name"));
            assertEquals("val-19", recovered.get("temp"));
        }
    }
}
