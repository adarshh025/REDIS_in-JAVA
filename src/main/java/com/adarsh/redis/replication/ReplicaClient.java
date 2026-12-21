package com.adarsh.redis.replication;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.StoredEntry;
import com.adarsh.redis.util.ServerLogger;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.List;
import java.util.Map;

/**
 * Connects to a master instance, performs handshake (PING -> REPLCONF -> PSYNC),
 * supports both REAL snapshot full resync and partial resync (CONTINUE),
 * and automatically reconnects with exponential backoff on disconnect.
 */
public class ReplicaClient implements Runnable, AutoCloseable {

    private static final ServerLogger LOG = new ServerLogger("replica");
    private static final long INITIAL_BACKOFF_MS = 200L;
    private static final long MAX_BACKOFF_MS = 10_000L;

    private final ServerConfig config;
    private final InMemoryStore store;
    private final SnapshotEngine snapshotEngine;
    private final ReplicationManager replicationManager;
    private final CommandDispatcher dispatcher;
    private volatile Socket socket;
    private volatile boolean running = true;

    public ReplicaClient(ServerConfig config, InMemoryStore store, SnapshotEngine snapshotEngine,
                         ReplicationManager replicationManager, CommandDispatcher dispatcher) {
        this.config = config;
        this.store = store;
        this.snapshotEngine = snapshotEngine;
        this.replicationManager = replicationManager;
        this.dispatcher = dispatcher;
    }

    @Override
    public void run() {
        long backoffMs = INITIAL_BACKOFF_MS;
        while (running) {
            try {
                connectAndSync();
                backoffMs = INITIAL_BACKOFF_MS;
            } catch (IOException e) {
                if (!running) break;
                LOG.warn("Replication link disconnected (" + e.getMessage()
                        + "); retrying in " + backoffMs + "ms");
                sleepQuietly(backoffMs);
                backoffMs = Math.min(MAX_BACKOFF_MS, backoffMs * 2);
            }
        }
    }

    private void connectAndSync() throws IOException {
        try (Socket masterSocket = new Socket(config.getReplicaOfHost(), config.getReplicaOfPort())) {
            this.socket = masterSocket;
            BufferedInputStream in = new BufferedInputStream(masterSocket.getInputStream());
            BufferedOutputStream out = new BufferedOutputStream(masterSocket.getOutputStream());
            RespParser parser = new RespParser(in, Math.max(config.getMaxRequestBytes(), 64 * 1024 * 1024),
                    config.getMaxArrayDepth());

            // 1. PING
            sendCommand(out, "PING");
            readResponse(parser);

            // 2. REPLCONF listening-port
            sendCommand(out, "REPLCONF", "listening-port", Integer.toString(config.getPort()));
            readResponse(parser);

            // 3. REPLCONF capa psync2
            sendCommand(out, "REPLCONF", "capa", "psync2");
            readResponse(parser);

            // 4. PSYNC <replid> <offset> (requests partial resync if we have prior state)
            String reqId = replicationManager.getTrackedMasterReplId();
            long reqOffset = "?".equals(reqId) ? -1L : replicationManager.getReplicaProcessedOffset();
            sendCommand(out, "PSYNC", reqId, Long.toString(reqOffset));
            RespValue psyncResp = readResponse(parser);
            String psyncLine = psyncResp.asString();

            if (psyncLine != null && psyncLine.startsWith("FULLRESYNC")) {
                String[] parts = psyncLine.split("\\s+");
                String newReplId = parts.length >= 2 ? parts[1] : "?";
                long baseOffset = parts.length >= 3 ? Long.parseLong(parts[2]) : 0L;

                // Read and genuinely deserialize snapshot payload into store!
                byte[] snapshotBytes = parser.readRdbPayload();
                if (snapshotBytes.length > 0) {
                    Map<String, StoredEntry> entries = snapshotEngine.deserialize(snapshotBytes);
                    store.loadFromSnapshot(entries);
                    LOG.info("Replica loaded full snapshot from master "
                            + config.getReplicaOfHost() + ":" + config.getReplicaOfPort()
                            + " keys=" + entries.size() + " bytes=" + snapshotBytes.length
                            + " offset=" + baseOffset);
                }
                replicationManager.setTrackedMasterState(newReplId, baseOffset);
                parser.resetBytesRead();
            } else if (psyncLine != null && psyncLine.startsWith("CONTINUE")) {
                LOG.info("Replica partial resync (CONTINUE) succeeded with master "
                        + config.getReplicaOfHost() + ":" + config.getReplicaOfPort()
                        + " offset=" + replicationManager.getReplicaProcessedOffset());
                parser.resetBytesRead();
            } else {
                throw new IOException("Unexpected PSYNC response: " + psyncLine);
            }

            System.out.println("Replica synced with master "
                    + config.getReplicaOfHost() + ":" + config.getReplicaOfPort());

            // 5. Stream propagated commands
            while (running && !masterSocket.isClosed()) {
                RespParser.ParsedCommand cmd = parser.readCommand();
                if (cmd == null) {
                    throw new IOException("Master closed replication stream");
                }
                if (cmd.isEmpty()) {
                    continue;
                }
                List<String> args = cmd.args();
                String name = args.get(0).toUpperCase();
                if ("REPLCONF".equals(name) && args.size() >= 3 && "GETACK".equalsIgnoreCase(args.get(1))) {
                    long offset = replicationManager.getReplicaProcessedOffset();
                    sendCommand(out, "REPLCONF", "ACK", Long.toString(offset));
                } else {
                    dispatcher.executeReplicatedCommand(args);
                }
                replicationManager.addReplicaProcessedBytes(cmd.byteLength());
            }
        }
    }

    private void sendCommand(BufferedOutputStream out, String... args) throws IOException {
        out.write(RespSerializer.serializeCommand(args));
        out.flush();
    }

    private RespValue readResponse(RespParser parser) throws IOException {
        RespValue value = parser.readValue();
        if (value == null) {
            throw new IOException("Master closed connection during replication handshake");
        }
        return value;
    }

    private void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        running = false;
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }
}
