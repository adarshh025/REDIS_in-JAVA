package com.adarsh.redis.benchmark;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.AofEngine;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.server.ClientRegistry;
import com.adarsh.redis.server.RedisServer;
import com.adarsh.redis.storage.InMemoryStore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Multi-client TCP benchmark measuring throughput (ops/sec) and P50/P95/P99 latency.
 */
public final class RedisBenchmark {

    public static void main(String[] args) throws Exception {
        ServerConfig cfg = ServerConfig.builder().port(0).maxClients(500).workerThreads(200).build();
        ServerMetrics metrics = new ServerMetrics();
        ClientRegistry registry = new ClientRegistry();
        AclManager acl = new AclManager(null);
        InMemoryStore store = new InMemoryStore(false, cfg, metrics);
        SnapshotEngine snapshot = new SnapshotEngine();
        AofEngine aof = new AofEngine(cfg);
        ReplicationManager repl = new ReplicationManager(cfg, snapshot);
        CommandDispatcher dispatcher = new CommandDispatcher(store, new PubSubBroker(), repl, cfg, metrics, registry, acl, aof, snapshot);
        RedisServer server = new RedisServer(cfg, store, new PubSubBroker(), repl, dispatcher, metrics, registry, acl, snapshot);

        Thread t = new Thread(() -> {
            try { server.start(); } catch (IOException ignored) {}
        });
        t.setDaemon(true);
        t.start();
        while (server.getBoundPort() <= 0) Thread.sleep(10);

        int port = server.getBoundPort();
        String bigVal = "X".repeat(4096);
        try {
            System.out.println("Redis-in-Java Multi-Client Benchmark (Java " + System.getProperty("java.version") + ")");
            runScenario(port, "Mixed 1c", 1, 2000, (c, i) -> (i % 2 == 0)
                    ? new String[]{"SET", "mk:" + (i % 500), "val-" + i}
                    : new String[]{"GET", "mk:" + (i % 500)});
            runScenario(port, "Mixed 10c", 10, 500, (c, i) -> (i % 2 == 0)
                    ? new String[]{"SET", "mk:" + ((c * 100 + i) % 500), "val-" + i}
                    : new String[]{"GET", "mk:" + ((c * 100 + i) % 500)});
            runScenario(port, "Mixed 50c", 50, 200, (c, i) -> (i % 2 == 0)
                    ? new String[]{"SET", "mk:" + ((c * 100 + i) % 500), "val-" + i}
                    : new String[]{"GET", "mk:" + ((c * 100 + i) % 500)});
            runScenario(port, "Mixed 100c", 100, 100, (c, i) -> (i % 2 == 0)
                    ? new String[]{"SET", "mk:" + ((c * 100 + i) % 500), "val-" + i}
                    : new String[]{"GET", "mk:" + ((c * 100 + i) % 500)});
            runScenario(port, "Large4KB 10c", 10, 200, (c, i) ->
                    new String[]{"SET", "big:" + (i % 50), bigVal});
            runScenario(port, "Collections 10c", 10, 300, (c, i) -> switch (i % 3) {
                case 0 -> new String[]{"HSET", "h:" + (i % 50), "f" + (i % 10), "v" + i};
                case 1 -> new String[]{"SADD", "s:" + (i % 50), "m" + i};
                default -> new String[]{"ZADD", "z:" + (i % 50), Integer.toString(i), "m" + i};
            });
        } finally {
            server.close();
            aof.close();
        }
    }

    @FunctionalInterface
    private interface CmdGen { String[] build(int clientId, int i); }

    private static void runScenario(int port, String label, int clients, int opsPerClient, CmdGen gen) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(clients);
        CountDownLatch ready = new CountDownLatch(clients);
        CountDownLatch go = new CountDownLatch(1);
        List<long[]> allLatencies = new CopyOnWriteArrayList<>();
        List<Future<?>> futures = new ArrayList<>();

        for (int c = 0; c < clients; c++) {
            final int cid = c;
            futures.add(pool.submit(() -> {
                try (Socket sock = new Socket("127.0.0.1", port)) {
                    sock.setTcpNoDelay(true);
                    BufferedOutputStream out = new BufferedOutputStream(sock.getOutputStream());
                    RespParser parser = new RespParser(new BufferedInputStream(sock.getInputStream()));
                    long[] lat = new long[opsPerClient];
                    ready.countDown();
                    go.await();
                    for (int i = 0; i < opsPerClient; i++) {
                        byte[] wire = RespSerializer.serializeCommand(gen.build(cid, i));
                        long s = System.nanoTime();
                        out.write(wire);
                        out.flush();
                        parser.readValue();
                        lat[i] = (System.nanoTime() - s) / 1000L;
                    }
                    allLatencies.add(lat);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
        }

        ready.await();
        long startAll = System.nanoTime();
        go.countDown();
        for (Future<?> f : futures) f.get();
        double elapsedSec = (System.nanoTime() - startAll) / 1e9;
        pool.shutdown();

        int totalOps = clients * opsPerClient;
        long[] merged = new long[totalOps];
        int idx = 0;
        for (long[] arr : allLatencies) {
            System.arraycopy(arr, 0, merged, idx, arr.length);
            idx += arr.length;
        }
        Arrays.sort(merged);
        System.out.printf("%-16s | %9.0f ops/s | p50=%5d us | p95=%5d us | p99=%5d us | total=%d%n",
                label, totalOps / elapsedSec,
                merged[totalOps / 2],
                merged[(int) (totalOps * 0.95)],
                merged[(int) (totalOps * 0.99)],
                totalOps);
    }
}
