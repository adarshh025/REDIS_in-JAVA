package com.adarsh.redis.server;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicaClient;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.storage.InMemoryStore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Multi-threaded TCP Redis server listening for RESP2 clients and optionally syncing with a master.
 */
public class RedisServer implements AutoCloseable {

    private final ServerConfig config;
    private final InMemoryStore store;
    private final PubSubBroker pubSubBroker;
    private final ReplicationManager replicationManager;
    private final CommandDispatcher dispatcher;
    private final ExecutorService clientExecutor = Executors.newCachedThreadPool();

    private volatile boolean running = false;
    private ServerSocket serverSocket;
    private ReplicaClient replicaClient;

    public RedisServer(
            ServerConfig config,
            InMemoryStore store,
            PubSubBroker pubSubBroker,
            ReplicationManager replicationManager,
            CommandDispatcher dispatcher
    ) {
        this.config = config;
        this.store = store;
        this.pubSubBroker = pubSubBroker;
        this.replicationManager = replicationManager;
        this.dispatcher = dispatcher;
    }

    public void start() throws IOException {
        this.serverSocket = new ServerSocket(config.getPort());
        this.serverSocket.setReuseAddress(true);
        this.running = true;

        String modeLabel = config.isReplica() ? "replica" : "master";
        System.out.println("Redis-in-Java server by Adarsh Aher listening on port "
                + serverSocket.getLocalPort() + " (" + modeLabel + ")");

        if (config.isReplica()) {
            this.replicaClient = new ReplicaClient(config, replicationManager, dispatcher);
            Thread replicaThread = new Thread(replicaClient, "redis-replica-sync");
            replicaThread.setDaemon(true);
            replicaThread.start();
        }

        while (running) {
            try {
                Socket clientSocket = serverSocket.accept();
                clientSocket.setTcpNoDelay(true);
                clientExecutor.submit(() -> handleClient(clientSocket));
            } catch (IOException e) {
                if (running) {
                    System.err.println("Error accepting client connection: " + e.getMessage());
                }
            }
        }
    }

    public int getBoundPort() {
        return serverSocket == null ? -1 : serverSocket.getLocalPort();
    }

    private void handleClient(Socket socket) {
        ClientSession session = null;
        try {
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream());
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream());
            session = new ClientSession(socket, out);
            RespParser parser = new RespParser(in);

            while (running && !socket.isClosed()) {
                RespParser.ParsedCommand cmd = parser.readCommand();
                if (cmd == null) {
                    break;
                }
                if (cmd.isEmpty()) {
                    continue;
                }
                dispatcher.handleCommand(session, cmd.args());
            }
        } catch (IOException ignored) {
            // Client disconnected or sent malformed frame
        } finally {
            if (session != null) {
                pubSubBroker.removeClient(session);
                if (session.isReplicaConnection()) {
                    replicationManager.unregisterReplica(session);
                }
                session.closeQuietly();
            }
        }
    }

    @Override
    public void close() {
        running = false;
        if (replicaClient != null) {
            replicaClient.close();
        }
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }
        clientExecutor.shutdownNow();
        store.close();
    }
}
