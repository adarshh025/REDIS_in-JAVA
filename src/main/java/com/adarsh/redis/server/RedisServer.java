package com.adarsh.redis.server;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicaClient;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.util.ServerLogger;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocketFactory;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Multi-threaded TCP (and optional TLS) Redis server with bounded worker pool,
 * max-client enforcement, protocol size limits, structured logging, and graceful shutdown.
 */
public class RedisServer implements AutoCloseable {

    private static final ServerLogger LOG = new ServerLogger("server");

    private final ServerConfig config;
    private final InMemoryStore store;
    private final PubSubBroker pubSubBroker;
    private final ReplicationManager replicationManager;
    private final CommandDispatcher dispatcher;
    private final ServerMetrics metrics;
    private final ClientRegistry clientRegistry;
    private final AclManager aclManager;
    private final SnapshotEngine snapshotEngine;
    private final ExecutorService clientExecutor;

    private volatile boolean running = false;
    private ServerSocket serverSocket;
    private ServerSocket tlsServerSocket;
    private ReplicaClient replicaClient;

    /**
     * Backward-compatible constructor.
     */
    public RedisServer(ServerConfig config, InMemoryStore store, PubSubBroker pubSubBroker,
                       ReplicationManager replicationManager, CommandDispatcher dispatcher) {
        this(config, store, pubSubBroker, replicationManager, dispatcher,
                new ServerMetrics(), new ClientRegistry(), new AclManager(config.getRequirePass()), new SnapshotEngine());
    }

    public RedisServer(ServerConfig config, InMemoryStore store, PubSubBroker pubSubBroker,
                       ReplicationManager replicationManager, CommandDispatcher dispatcher,
                       ServerMetrics metrics, ClientRegistry clientRegistry,
                       AclManager aclManager, SnapshotEngine snapshotEngine) {
        this.config = config;
        this.store = store;
        this.pubSubBroker = pubSubBroker;
        this.replicationManager = replicationManager;
        this.dispatcher = dispatcher;
        this.metrics = metrics;
        this.clientRegistry = clientRegistry;
        this.aclManager = aclManager;
        this.snapshotEngine = snapshotEngine;

        int maxThreads = Math.max(config.getWorkerThreads(), config.getMaxClients());
        this.clientExecutor = new ThreadPoolExecutor(
                Math.min(16, maxThreads),
                maxThreads,
                60L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(Math.max(64, config.getMaxClients())),
                r -> {
                    Thread t = new Thread(r, "redis-client-worker");
                    t.setDaemon(true);
                    return t;
                }
        );
    }

    public void start() throws IOException {
        InetAddress bindAddr = InetAddress.getByName(config.getBindAddress());
        this.serverSocket = new ServerSocket(config.getPort(), 128, bindAddr);
        this.serverSocket.setReuseAddress(true);
        this.running = true;

        String modeLabel = config.isReplica() ? "replica" : "master";
        System.out.println("Redis-in-Java server by Adarsh Aher listening on port "
                + serverSocket.getLocalPort() + " (" + modeLabel + ")");

        if (config.isTlsEnabled()) {
            startTlsListener(bindAddr);
        }

        if (config.isReplica()) {
            this.replicaClient = new ReplicaClient(config, store, snapshotEngine, replicationManager, dispatcher);
            Thread replicaThread = new Thread(replicaClient, "redis-replica-sync");
            replicaThread.setDaemon(true);
            replicaThread.start();
        }

        acceptLoop(serverSocket);
    }

    private void startTlsListener(InetAddress bindAddr) {
        try {
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            char[] pw = config.getTlsKeystorePassword().toCharArray();
            try (InputStream in = Files.newInputStream(Path.of(config.getTlsKeystorePath()))) {
                ks.load(in, pw);
            }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, pw);
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(kmf.getKeyManagers(), null, null);
            SSLServerSocketFactory ssf = ctx.getServerSocketFactory();
            this.tlsServerSocket = ssf.createServerSocket(config.getTlsPort(), 128, bindAddr);
            LOG.info("TLS listener enabled on port " + tlsServerSocket.getLocalPort());
            Thread t = new Thread(() -> acceptLoop(tlsServerSocket), "redis-tls-accept");
            t.setDaemon(true);
            t.start();
        } catch (Exception e) {
            LOG.error("Failed to start TLS listener on port " + config.getTlsPort(), e);
            throw new IllegalStateException("TLS initialization failed: " + e.getMessage(), e);
        }
    }

    private void acceptLoop(ServerSocket listener) {
        while (running) {
            try {
                Socket clientSocket = listener.accept();
                clientSocket.setTcpNoDelay(true);
                if (config.getSocketTimeoutMillis() > 0) {
                    clientSocket.setSoTimeout(config.getSocketTimeoutMillis());
                }
                if (clientRegistry.count() >= config.getMaxClients()) {
                    metrics.onConnectionRejected();
                    rejectClient(clientSocket, "ERR max number of clients reached");
                    continue;
                }
                try {
                    clientExecutor.submit(() -> handleClient(clientSocket));
                } catch (RejectedExecutionException e) {
                    metrics.onConnectionRejected();
                    rejectClient(clientSocket, "ERR server busy");
                }
            } catch (IOException e) {
                if (running) {
                    LOG.error("Error accepting client connection", e);
                }
            }
        }
    }

    private static void rejectClient(Socket socket, String errMsg) {
        try (socket) {
            socket.getOutputStream().write(com.adarsh.redis.protocol.RespSerializer.serialize(RespValue.error(errMsg)));
            socket.getOutputStream().flush();
        } catch (IOException ignored) {
        }
    }

    public int getBoundPort() {
        return serverSocket == null ? -1 : serverSocket.getLocalPort();
    }

    public int getBoundTlsPort() {
        return tlsServerSocket == null ? -1 : tlsServerSocket.getLocalPort();
    }

    private void handleClient(Socket socket) {
        ClientSession session = null;
        try {
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream());
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream());
            boolean defaultAuthed = aclManager.isUserNoPass("default");
            session = new ClientSession(clientRegistry.assignId(), socket, out, defaultAuthed);
            clientRegistry.register(session);
            metrics.onClientConnected();

            RespParser parser = new RespParser(in, config.getMaxRequestBytes(), config.getMaxArrayDepth());

            while (running && !socket.isClosed()) {
                RespParser.ParsedCommand cmd = parser.readCommand();
                if (cmd == null) break;
                if (cmd.isEmpty()) continue;
                dispatcher.handleCommand(session, cmd.args());
                if ("QUIT".equalsIgnoreCase(cmd.args().get(0))) {
                    break;
                }
            }
        } catch (IOException e) {
            if (running && e.getMessage() != null && e.getMessage().startsWith("ERR ")) {
                metrics.onProtocolError();
                if (session != null) {
                    session.sendAsync(RespValue.error(e.getMessage()));
                }
                LOG.warn("Protocol error closing client: " + e.getMessage());
            }
        } finally {
            if (session != null) {
                pubSubBroker.removeClient(session);
                if (session.isReplicaConnection()) {
                    replicationManager.unregisterReplica(session);
                }
                clientRegistry.unregister(session);
                metrics.onClientDisconnected();
                session.closeQuietly();
            }
        }
    }

    @Override
    public void close() {
        running = false;
        if (replicaClient != null) replicaClient.close();
        closeSocketQuietly(serverSocket);
        closeSocketQuietly(tlsServerSocket);
        clientRegistry.closeAll();
        clientExecutor.shutdownNow();
        store.close();
    }

    private static void closeSocketQuietly(ServerSocket s) {
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
        }
    }
}
