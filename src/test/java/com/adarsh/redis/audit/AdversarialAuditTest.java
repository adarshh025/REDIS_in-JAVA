package com.adarsh.redis.audit;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.AofFsyncPolicy;
import com.adarsh.redis.config.EvictionPolicy;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.AofEngine;
import com.adarsh.redis.persistence.RecoveryManager;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespType;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.server.ClientRegistry;
import com.adarsh.redis.server.RedisServer;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.SortedSet;
import com.adarsh.redis.util.RedisException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression suite covering every P0/P1/P2 defect discovered during the adversarial audit.
 */
class AdversarialAuditTest {

    @TempDir
    Path tempDir;

    @Test
    void blpopDoesNotDeadlockOtherWritesOrRpush() throws Exception {
        ServerConfig cfg = ServerConfig.builder().port(0).build();
        try (StartedServer s = startServer(cfg)) {
            int port = s.server.getBoundPort();

            CompletableFuture<RespValue> blpopFuture = CompletableFuture.supplyAsync(() -> {
                try (TestClient c1 = new TestClient(port)) {
                    return c1.send("BLPOP", "jobs", "5");
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            Thread.sleep(100);
            try (TestClient c2 = new TestClient(port)) {
                // Other unrelated writes must proceed immediately
                assertEquals(RespValue.OK, c2.send("SET", "unrelated", "alive"));
                assertEquals(RespValue.integer(1), c2.send("RPUSH", "jobs", "task-alpha"));
            }

            RespValue popped = blpopFuture.get(3, TimeUnit.SECONDS);
            assertEquals("jobs", popped.asArray().get(0).asString());
            assertEquals("task-alpha", popped.asArray().get(1).asString());
        }
    }

    @Test
    void aofRewriteUnderConcurrentWritesHasNoDeadlockAndRecoversState() throws Exception {
        ServerConfig cfg = ServerConfig.builder()
                .port(0)
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.EVERYSEC)
                .build();

        try (StartedServer s = startServer(cfg)) {
            int port = s.server.getBoundPort();
            ExecutorService pool = Executors.newFixedThreadPool(4);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    try (TestClient c = new TestClient(port)) {
                        for (int i = 0; i < 40; i++) {
                            c.send("INCR", "sum");
                            c.send("SET", "w:" + tid + ":" + i, "v" + i);
                        }
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            // Repeatedly trigger sync AOF rewrites concurrently with active writers
            for (int r = 0; r < 5; r++) {
                s.aof.rewriteSync(s.store);
                Thread.sleep(10);
            }
            for (Future<?> f : futures) f.get(10, TimeUnit.SECONDS);
            pool.shutdown();

            try (TestClient c = new TestClient(port)) {
                assertEquals("160", c.send("GET", "sum").asString());
            }
        }

        // Verify recovery matches exact final state
        try (InMemoryStore recovered = new InMemoryStore(false);
             AofEngine aof2 = new AofEngine(cfg)) {
            CommandDispatcher disp = new CommandDispatcher(recovered, new PubSubBroker(), new ReplicationManager(cfg));
            new RecoveryManager(cfg, new SnapshotEngine(), aof2).recover(recovered, disp::executeReplicatedCommand);
            assertEquals("160", recovered.get("sum"));
            assertEquals("v39", recovered.get("w:3:39"));
        }
    }

    @Test
    void noEvictionRejectsBeforeMutatingStore() {
        ServerConfig cfg = ServerConfig.builder()
                .maxMemoryBytes(220)
                .evictionPolicy(EvictionPolicy.NOEVICTION)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics())) {
            store.set("k1", "a".repeat(60));
            assertThrows(RedisException.OutOfMemoryException.class,
                    () -> store.set("k2", "b".repeat(120)));
            // Critical: failed write must NOT be present in memory
            assertNull(store.get("k2"));
            assertNotNull(store.get("k1"));

            // MSET must also reject before mutating any key
            assertThrows(RedisException.OutOfMemoryException.class,
                    () -> store.mset(List.of("m1", "x".repeat(80), "m2", "y".repeat(80))));
            assertNull(store.get("m1"));
            assertNull(store.get("m2"));
        }
    }

    @Test
    void setWithGetOnNewKeyReplicatesAndPersistsToAof() throws Exception {
        ServerConfig masterCfg = ServerConfig.builder()
                .port(0)
                .dataDir(tempDir.toString())
                .aofEnabled(true)
                .aofFsyncPolicy(AofFsyncPolicy.ALWAYS)
                .build();

        try (StartedServer master = startServer(masterCfg)) {
            int masterPort = master.server.getBoundPort();
            ServerConfig replicaCfg = ServerConfig.builder()
                    .port(0)
                    .replicaOf("127.0.0.1", masterPort)
                    .build();

            try (StartedServer replica = startServer(replicaCfg);
                 TestClient m = new TestClient(masterPort);
                 TestClient r = new TestClient(replica.server.getBoundPort())) {
                long deadline = System.currentTimeMillis() + 3000;
                while (System.currentTimeMillis() < deadline) {
                    if (m.send("INFO", "replication").asString().contains("connected_slaves:1")) break;
                    Thread.sleep(20);
                }

                // SET k v GET on a new key returns NULL_BULK but MUST still replicate & persist
                assertTrue(m.send("SET", "fresh", "persisted", "GET").isNull());
                assertEquals(1L, m.send("WAIT", "1", "2000").asInteger());
                assertEquals("persisted", r.send("GET", "fresh").asString());
            }
        }

        try (InMemoryStore recovered = new InMemoryStore(false);
             AofEngine aof2 = new AofEngine(masterCfg)) {
            CommandDispatcher disp = new CommandDispatcher(recovered, new PubSubBroker(), new ReplicationManager(masterCfg));
            new RecoveryManager(masterCfg, new SnapshotEngine(), aof2).recover(recovered, disp::executeReplicatedCommand);
            assertEquals("persisted", recovered.get("fresh"));
        }
    }

    @Test
    void authRateLimitTracksIpAcrossNewConnectionsAndSlowLogRedactsSecrets() throws Exception {
        ServerConfig cfg = ServerConfig.builder()
                .port(0)
                .requirePass("TopSecret!1")
                .slowLogSlowerThanMicros(0)
                .build();
        try (StartedServer s = startServer(cfg)) {
            int port = s.server.getBoundPort();

            // Fail 10 times across 10 brand-new TCP connections (different ephemeral ports)
            for (int i = 0; i < 10; i++) {
                try (TestClient c = new TestClient(port)) {
                    assertEquals(RespType.ERROR, c.send("AUTH", "wrong-" + i).getType());
                }
            }
            // 11th connection MUST be rate-limited even with the correct password
            try (TestClient c = new TestClient(port)) {
                assertEquals(RespType.ERROR, c.send("AUTH", "TopSecret!1").getType());
            }

            // Direct AclManager test on separate IP works & verify SLOWLOG redacts ACL SETUSER >pw
            AclManager acl = s.acl;
            assertTrue(acl.authenticate("default", "TopSecret!1", "10.0.0.5:55555"));
            s.dispatcher.handleCommand(
                    new com.adarsh.redis.server.ClientSession(99, null, new java.io.ByteArrayOutputStream(), true),
                    List.of("ACL", "SETUSER", "auditor", "on", ">UltraSecretPw", "+@read")
            );
            String slowDump = s.metrics.getSlowLogEntries(50).toString();
            assertFalse(slowDump.contains("TopSecret!1"));
            assertFalse(slowDump.contains("UltraSecretPw"));
        }
    }

    @Test
    void sortedSetNormalizesNegativeZeroAndSetRejectsOverflowTtl() throws Exception {
        SortedSet zs = new SortedSet();
        assertTrue(zs.add("x", -0.0));
        assertFalse(zs.add("x", +0.0));
        assertEquals(1, zs.size());

        ServerConfig cfg = ServerConfig.builder().port(0).build();
        try (StartedServer s = startServer(cfg);
             TestClient c = new TestClient(s.server.getBoundPort())) {
            assertEquals(RespType.ERROR, c.send("SET", "k", "v", "EX", "99999999999999999").getType());
            assertEquals(RespValue.OK, c.send("MULTI"));
            assertEquals(RespType.ERROR, c.send("SUBSCRIBE", "ch").getType());
            assertEquals(RespValue.OK, c.send("DISCARD"));
        }
    }

    @Test
    void concurrentWatchMultiExecOptimisticCasHasZeroLostUpdates() throws Exception {
        ServerConfig cfg = ServerConfig.builder().port(0).build();
        try (StartedServer s = startServer(cfg)) {
            int port = s.server.getBoundPort();
            try (TestClient init = new TestClient(port)) {
                assertEquals(RespValue.OK, init.send("SET", "cas", "0"));
            }

            int clients = 6;
            int targetPerClient = 15;
            AtomicInteger totalSucceeded = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(clients);
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < clients; t++) {
                futures.add(pool.submit(() -> {
                    try (TestClient c = new TestClient(port)) {
                        int done = 0;
                        while (done < targetPerClient) {
                            c.send("WATCH", "cas");
                            int cur = Integer.parseInt(c.send("GET", "cas").asString());
                            c.send("MULTI");
                            c.send("SET", "cas", Integer.toString(cur + 1));
                            RespValue res = c.send("EXEC");
                            if (!res.isNull()) {
                                done++;
                                totalSucceeded.incrementAndGet();
                            }
                        }
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            for (Future<?> f : futures) f.get(15, TimeUnit.SECONDS);
            pool.shutdown();

            try (TestClient verify = new TestClient(port)) {
                assertEquals(clients * targetPerClient, totalSucceeded.get());
                assertEquals(Integer.toString(clients * targetPerClient), verify.send("GET", "cas").asString());
            }
        }
    }

    private StartedServer startServer(ServerConfig config) throws Exception {
        ServerMetrics metrics = new ServerMetrics();
        ClientRegistry registry = new ClientRegistry();
        AclManager acl = new AclManager(config.getRequirePass());
        InMemoryStore store = new InMemoryStore(false, config, metrics);
        PubSubBroker broker = new PubSubBroker();
        SnapshotEngine snapshot = new SnapshotEngine();
        AofEngine aof = new AofEngine(config);
        aof.open();
        ReplicationManager repl = new ReplicationManager(config, snapshot);
        CommandDispatcher dispatcher = new CommandDispatcher(store, broker, repl, config, metrics, registry, acl, aof, snapshot);
        RedisServer server = new RedisServer(config, store, broker, repl, dispatcher, metrics, registry, acl, snapshot);

        Thread thread = new Thread(() -> {
            try { server.start(); } catch (IOException ignored) {}
        }, "audit-test-server");
        thread.setDaemon(true);
        thread.start();

        long deadline = System.currentTimeMillis() + 3000;
        while (server.getBoundPort() <= 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(server.getBoundPort() > 0);
        return new StartedServer(server, store, aof, acl, metrics, dispatcher);
    }

    private record StartedServer(RedisServer server, InMemoryStore store, AofEngine aof,
                                 AclManager acl, ServerMetrics metrics, CommandDispatcher dispatcher)
            implements AutoCloseable {
        @Override
        public void close() {
            server.close();
            aof.close();
        }
    }

    private static final class TestClient implements AutoCloseable {
        private final Socket socket;
        private final BufferedOutputStream out;
        private final RespParser parser;

        private TestClient(int port) throws IOException {
            this.socket = new Socket("127.0.0.1", port);
            this.socket.setSoTimeout(6000);
            this.out = new BufferedOutputStream(socket.getOutputStream());
            this.parser = new RespParser(new BufferedInputStream(socket.getInputStream()));
        }

        private RespValue send(String... args) throws IOException {
            out.write(RespSerializer.serializeCommand(args));
            out.flush();
            RespValue value = parser.readValue();
            assertNotNull(value);
            return value;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
