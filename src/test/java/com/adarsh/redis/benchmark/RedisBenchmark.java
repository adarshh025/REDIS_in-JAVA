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
import java.util.Arrays;

/**
 * Reproducible in-process TCP benchmark measuring real throughput (ops/sec) and P50/P95/P99 latency.
 * Run with: mvn -q test-compile exec:java -Dexec.mainClass=... OR java -cp target/classes;target/test-classes com.adarsh.redis.benchmark.RedisBenchmark
 */
public final class RedisBenchmark {

    public static void main(String[] args) throws Exception {
        int iterations = args.length > 0 ? Integer.parseInt(args[0]) : 5000;
        ServerConfig cfg = ServerConfig.builder().port(0).build();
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
        try (Socket sock = new Socket("127.0.0.1", port)) {
            sock.setTcpNoDelay(true);
            BufferedOutputStream out = new BufferedOutputStream(sock.getOutputStream());
            RespParser parser = new RespParser(new BufferedInputStream(sock.getInputStream()));

            System.out.println("Redis-in-Java Benchmark (1 client, " + iterations + " ops per command, Java " + System.getProperty("java.version") + ")");
            bench(out, parser, "SET", iterations, i -> new String[]{"SET", "k:" + (i % 1000), "val-" + i});
            bench(out, parser, "GET", iterations, i -> new String[]{"GET", "k:" + (i % 1000)});
            bench(out, parser, "INCR", iterations, i -> new String[]{"INCR", "cnt:" + (i % 100)});
            bench(out, parser, "LPUSH", iterations, i -> new String[]{"LPUSH", "list:" + (i % 10), "v" + i});
            bench(out, parser, "HSET", iterations, i -> new String[]{"HSET", "h:" + (i % 100), "f" + (i % 10), "v" + i});
            bench(out, parser, "SADD", iterations, i -> new String[]{"SADD", "s:" + (i % 100), "m" + i});
            bench(out, parser, "ZADD", iterations, i -> new String[]{"ZADD", "z:" + (i % 100), Integer.toString(i), "m" + i});
        } finally {
            server.close();
            aof.close();
        }
    }

    @FunctionalInterface
    private interface CmdGen { String[] build(int i); }

    private static void bench(BufferedOutputStream out, RespParser parser, String name, int n, CmdGen gen) throws IOException {
        long[] latenciesMicros = new long[n];
        long startAll = System.nanoTime();
        for (int i = 0; i < n; i++) {
            byte[] wire = RespSerializer.serializeCommand(gen.build(i));
            long s = System.nanoTime();
            out.write(wire);
            out.flush();
            parser.readValue();
            latenciesMicros[i] = (System.nanoTime() - s) / 1000L;
        }
        double totalSec = (System.nanoTime() - startAll) / 1e9;
        Arrays.sort(latenciesMicros);
        double ops = n / totalSec;
        System.out.printf("%-6s : %9.0f ops/s | p50=%4d us | p95=%4d us | p99=%4d us%n",
                name, ops,
                latenciesMicros[n / 2],
                latenciesMicros[(int) (n * 0.95)],
                latenciesMicros[(int) (n * 0.99)]);
    }
}
