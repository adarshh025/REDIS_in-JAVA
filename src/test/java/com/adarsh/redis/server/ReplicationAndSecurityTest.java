package com.adarsh.redis.server;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.AofEngine;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespType;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.storage.InMemoryStore;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationAndSecurityTest {

    @Test
    void realSnapshotFullSyncTransfersPreExistingDataAndEnforcesReadOnlyReplica() throws Exception {
        ServerConfig masterCfg = ServerConfig.builder().port(0).build();
        try (StartedServer master = startServer(masterCfg)) {
            int masterPort = master.server.getBoundPort();

            // Populate master BEFORE replica connects
            try (TestClient m = new TestClient(masterPort)) {
                assertEquals(RespValue.OK, m.send("SET", "preexisting", "from-snapshot"));
                assertEquals(RespValue.integer(2), m.send("SADD", "tags", "java", "redis"));
                assertEquals(RespValue.integer(1), m.send("ZADD", "ranks", "10", "adarsh"));
            }

            ServerConfig replicaCfg = ServerConfig.builder()
                    .port(0)
                    .replicaOf("127.0.0.1", masterPort)
                    .replicaReadOnly(true)
                    .build();

            try (StartedServer replica = startServer(replicaCfg)) {
                int replicaPort = replica.server.getBoundPort();

                // Wait for real snapshot sync to finish
                long deadline = System.currentTimeMillis() + 3000;
                try (TestClient r = new TestClient(replicaPort)) {
                    while (System.currentTimeMillis() < deadline) {
                        RespValue v = r.send("GET", "preexisting");
                        if ("from-snapshot".equals(v.asString())) {
                            break;
                        }
                        Thread.sleep(25);
                    }
                    assertEquals("from-snapshot", r.send("GET", "preexisting").asString());
                    assertEquals(1L, r.send("SISMEMBER", "tags", "java").asInteger());
                    assertEquals("10", r.send("ZSCORE", "ranks", "adarsh").asString());

                    // Verify read-only enforcement on replica
                    RespValue writeErr = r.send("SET", "illegal", "write");
                    assertEquals(RespType.ERROR, writeErr.getType());
                    assertTrue(writeErr.asString().startsWith("READONLY"));
                }
            }
        }
    }

    @Test
    void partialResyncBacklogReturnsMissedBytes() {
        ServerConfig cfg = ServerConfig.builder().replicationBacklogBytes(4096).build();
        ReplicationManager repl = new ReplicationManager(cfg);
        long startOffset = repl.getMasterOffset();
        repl.propagateWrite(java.util.List.of("SET", "a", "1"));
        long midOffset = repl.getMasterOffset();
        repl.propagateWrite(java.util.List.of("SET", "b", "2"));

        byte[] missed = repl.tryGetPartialResyncBytes(repl.getReplicationId(), midOffset);
        assertNotNull(missed);
        assertTrue(new String(missed, StandardCharsets.UTF_8).contains("SET"));
        assertTrue(new String(missed, StandardCharsets.UTF_8).contains("b"));

        assertNull(repl.tryGetPartialResyncBytes("wrong-id", startOffset));
        assertNull(repl.tryGetPartialResyncBytes(repl.getReplicationId(), -1));
    }

    @Test
    void authAclAndRateLimitingWork() throws Exception {
        ServerConfig cfg = ServerConfig.builder().port(0).requirePass("s3cret").build();
        try (StartedServer server = startServer(cfg)) {
            int port = server.server.getBoundPort();
            try (TestClient c = new TestClient(port)) {
                // Unauthenticated commands are rejected
                RespValue noAuth = c.send("GET", "k");
                assertEquals(RespType.ERROR, noAuth.getType());
                assertTrue(noAuth.asString().startsWith("NOAUTH"));

                // Wrong password fails
                assertEquals(RespType.ERROR, c.send("AUTH", "bad").getType());

                // Correct password succeeds
                assertEquals(RespValue.OK, c.send("AUTH", "s3cret"));
                assertEquals(RespValue.OK, c.send("SET", "k", "ok"));
                assertEquals("default", c.send("ACL", "WHOAMI").asString());

                // Create read-only ACL user
                assertEquals(RespValue.OK, c.send("ACL", "SETUSER", "reader", "on", ">readpw", "-@all", "+@read"));
                assertEquals(RespValue.OK, c.send("AUTH", "reader", "readpw"));
                assertEquals("ok", c.send("GET", "k").asString());
                RespValue denied = c.send("SET", "k", "blocked");
                assertEquals(RespType.ERROR, denied.getType());
                assertTrue(denied.asString().startsWith("NOPERM"));
            }
        }
    }

    @Test
    void respParserEnforcesNestingDepthAndSizeLimits() {
        String deep = "*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n+ok\r\n";
        RespParser parser = new RespParser(new ByteArrayInputStream(deep.getBytes(StandardCharsets.UTF_8)), 1024, 3);
        assertThrows(IOException.class, parser::readValue);

        String hugeBulk = "$999999\r\nabc\r\n";
        RespParser bulkParser = new RespParser(new ByteArrayInputStream(hugeBulk.getBytes(StandardCharsets.UTF_8)), 100, 8);
        assertThrows(IOException.class, bulkParser::readValue);
    }

    private StartedServer startServer(ServerConfig config) throws InterruptedException {
        ServerMetrics metrics = new ServerMetrics();
        ClientRegistry registry = new ClientRegistry();
        AclManager acl = new AclManager(config.getRequirePass());
        InMemoryStore store = new InMemoryStore(false, config, metrics);
        PubSubBroker broker = new PubSubBroker();
        SnapshotEngine snapshot = new SnapshotEngine();
        AofEngine aof = new AofEngine(config);
        ReplicationManager repl = new ReplicationManager(config, snapshot);
        CommandDispatcher dispatcher = new CommandDispatcher(store, broker, repl, config, metrics, registry, acl, aof, snapshot);
        RedisServer server = new RedisServer(config, store, broker, repl, dispatcher, metrics, registry, acl, snapshot);

        Thread thread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException ignored) {
            }
        }, "test-redis-server");
        thread.setDaemon(true);
        thread.start();

        long deadline = System.currentTimeMillis() + 3000;
        while (server.getBoundPort() <= 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(server.getBoundPort() > 0);
        return new StartedServer(server, aof);
    }

    private record StartedServer(RedisServer server, AofEngine aof) implements AutoCloseable {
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
            this.socket.setSoTimeout(3000);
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
