package com.adarsh.redis.server;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.storage.InMemoryStore;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RedisServerIntegrationTest {

    @Test
    void basicCommandsTransactionsOptimisticLockingAndPubSub() throws Exception {
        try (StartedServer master = startServer(new ServerConfig(0, null, -1))) {
            int port = master.server.getBoundPort();

            try (TestClient c1 = new TestClient(port); TestClient c2 = new TestClient(port)) {
                assertEquals(RespValue.PONG, c1.send("PING"));
                assertEquals(RespValue.bulkString("hi"), c1.send("ECHO", "hi"));
                assertEquals(RespValue.OK, c1.send("SET", "k", "10"));
                assertEquals(RespValue.bulkString("10"), c1.send("GET", "k"));

                // Transaction succeeds when WATCHed key is unmodified
                assertEquals(RespValue.OK, c1.send("WATCH", "k"));
                assertEquals(RespValue.OK, c1.send("MULTI"));
                assertEquals(RespValue.QUEUED, c1.send("INCR", "k"));
                assertEquals(RespValue.QUEUED, c1.send("GET", "k"));
                RespValue txResult = c1.send("EXEC");
                assertEquals(List.of(RespValue.integer(11), RespValue.bulkString("11")), txResult.asArray());

                // Optimistic locking aborts transaction when another client modifies WATCHed key
                assertEquals(RespValue.OK, c1.send("WATCH", "k"));
                assertEquals(RespValue.OK, c1.send("MULTI"));
                assertEquals(RespValue.QUEUED, c1.send("SET", "k", "999"));
                assertEquals(RespValue.OK, c2.send("SET", "k", "42"));
                assertEquals(RespValue.NULL_ARRAY, c1.send("EXEC"));
                assertEquals(RespValue.bulkString("42"), c2.send("GET", "k"));

                // Pub/Sub delivery
                RespValue subAck = c2.send("SUBSCRIBE", "news");
                assertEquals("subscribe", subAck.asArray().get(0).asString());
                assertEquals("news", subAck.asArray().get(1).asString());
                assertEquals(1L, subAck.asArray().get(2).asInteger());

                assertEquals(RespValue.integer(1), c1.send("PUBLISH", "news", "hello-world"));
                RespValue msg = c2.read();
                assertEquals("message", msg.asArray().get(0).asString());
                assertEquals("news", msg.asArray().get(1).asString());
                assertEquals("hello-world", msg.asArray().get(2).asString());
            }
        }
    }

    @Test
    void masterReplicaReplicationAndWait() throws Exception {
        try (StartedServer master = startServer(new ServerConfig(0, null, -1))) {
            int masterPort = master.server.getBoundPort();
            try (StartedServer replica = startServer(new ServerConfig(0, "127.0.0.1", masterPort))) {
                int replicaPort = replica.server.getBoundPort();

                // Wait briefly for replica handshake to complete
                long deadline = System.currentTimeMillis() + 3000;
                try (TestClient masterClient = new TestClient(masterPort);
                     TestClient replicaClient = new TestClient(replicaPort)) {
                    while (System.currentTimeMillis() < deadline) {
                        RespValue info = masterClient.send("INFO", "replication");
                        if (info.asString().contains("connected_slaves:1")) {
                            break;
                        }
                        Thread.sleep(25);
                    }

                    assertTrue(masterClient.send("INFO", "replication").asString().contains("role:master"));
                    assertTrue(replicaClient.send("INFO", "replication").asString().contains("role:slave"));

                    assertEquals(RespValue.OK, masterClient.send("SET", "replicated", "yes"));
                    assertEquals(RespValue.integer(3), masterClient.send("RPUSH", "tasks", "build", "test", "ship"));
                    assertEquals(RespValue.OK, masterClient.send("MULTI"));
                    assertEquals(RespValue.QUEUED, masterClient.send("INCR", "hits"));
                    assertEquals(RespValue.QUEUED, masterClient.send("INCR", "hits"));
                    assertEquals(List.of(RespValue.integer(1), RespValue.integer(2)),
                            masterClient.send("EXEC").asArray());

                    assertEquals(RespValue.integer(1), masterClient.send("WAIT", "1", "2000"));
                    assertEquals(RespValue.bulkString("yes"), replicaClient.send("GET", "replicated"));
                    assertEquals(List.of(
                            RespValue.bulkString("build"),
                            RespValue.bulkString("test"),
                            RespValue.bulkString("ship")),
                            replicaClient.send("LRANGE", "tasks", "0", "-1").asArray());
                    assertEquals(RespValue.bulkString("2"), replicaClient.send("GET", "hits"));
                }
            }
        }
    }

    @Test
    void errorHandlingDiscardAndTypeChecks() throws Exception {
        try (StartedServer server = startServer(new ServerConfig(0, null, -1))) {
            try (TestClient client = new TestClient(server.server.getBoundPort())) {
                assertEquals(RespValue.OK, client.send("SET", "name", "Adarsh"));
                assertEquals(com.adarsh.redis.protocol.RespType.ERROR,
                        client.send("INCR", "name").getType());
                assertEquals(com.adarsh.redis.protocol.RespType.ERROR,
                        client.send("LRANGE", "name", "0", "-1").getType());
                assertEquals(com.adarsh.redis.protocol.RespType.ERROR,
                        client.send("EXEC").getType());

                assertEquals(RespValue.OK, client.send("MULTI"));
                assertEquals(RespValue.QUEUED, client.send("SET", "name", "changed"));
                assertEquals(RespValue.OK, client.send("DISCARD"));
                assertEquals(RespValue.bulkString("Adarsh"), client.send("GET", "name"));

                // Unquoted trailing token fails syntax check (SET option parser rejects unknown option)
                assertEquals(com.adarsh.redis.protocol.RespType.ERROR,
                        client.send("SET", "author", "Adarsh", "Aher").getType());
            }
        }
    }

    @Test
    void concurrentClientsIncrementAtomically() throws Exception {
        try (StartedServer server = startServer(new ServerConfig(0, null, -1))) {
            int port = server.server.getBoundPort();
            int threads = 8;
            int incrementsPerThread = 25;
            java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(threads);
            java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();

            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    try (TestClient client = new TestClient(port)) {
                        for (int i = 0; i < incrementsPerThread; i++) {
                            client.send("INCR", "shared");
                        }
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            for (java.util.concurrent.Future<?> f : futures) {
                f.get();
            }
            pool.shutdown();

            try (TestClient client = new TestClient(port)) {
                assertEquals(RespValue.bulkString(Integer.toString(threads * incrementsPerThread)),
                        client.send("GET", "shared"));
            }
        }
    }

    private StartedServer startServer(ServerConfig config) throws InterruptedException {
        InMemoryStore store = new InMemoryStore(false);
        PubSubBroker broker = new PubSubBroker();
        ReplicationManager repl = new ReplicationManager(config);
        CommandDispatcher dispatcher = new CommandDispatcher(store, broker, repl);
        RedisServer server = new RedisServer(config, store, broker, repl, dispatcher);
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
        assertTrue(server.getBoundPort() > 0, "Server failed to bind port");
        return new StartedServer(server, thread);
    }

    private record StartedServer(RedisServer server, Thread thread) implements AutoCloseable {
        @Override
        public void close() {
            server.close();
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
            return read();
        }

        private RespValue read() throws IOException {
            RespValue value = parser.readValue();
            assertNotNull(value, "Unexpected EOF from server");
            return value;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
