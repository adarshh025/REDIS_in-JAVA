package com.adarsh.redis.replication;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.protocol.RespParser;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespValue;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.List;

/**
 * Connects to a master Redis instance, performs the replication handshake
 * (PING -> REPLCONF -> PSYNC), reads the initial RDB snapshot, and applies propagated commands.
 */
public class ReplicaClient implements Runnable, AutoCloseable {

    private final ServerConfig config;
    private final ReplicationManager replicationManager;
    private final CommandDispatcher dispatcher;
    private volatile Socket socket;
    private volatile boolean running = true;

    public ReplicaClient(ServerConfig config, ReplicationManager replicationManager, CommandDispatcher dispatcher) {
        this.config = config;
        this.replicationManager = replicationManager;
        this.dispatcher = dispatcher;
    }

    @Override
    public void run() {
        try (Socket masterSocket = new Socket(config.getReplicaOfHost(), config.getReplicaOfPort())) {
            this.socket = masterSocket;
            BufferedInputStream in = new BufferedInputStream(masterSocket.getInputStream());
            BufferedOutputStream out = new BufferedOutputStream(masterSocket.getOutputStream());
            RespParser parser = new RespParser(in);

            // Step 1: PING
            sendCommand(out, "PING");
            readResponse(parser);

            // Step 2: REPLCONF listening-port <port>
            sendCommand(out, "REPLCONF", "listening-port", Integer.toString(config.getPort()));
            readResponse(parser);

            // Step 3: REPLCONF capa psync2
            sendCommand(out, "REPLCONF", "capa", "psync2");
            readResponse(parser);

            // Step 4: PSYNC ? -1
            sendCommand(out, "PSYNC", "?", "-1");
            readResponse(parser); // +FULLRESYNC <replid> <offset>

            // Step 5: Read RDB snapshot payload
            parser.readRdbPayload();
            parser.resetBytesRead();

            System.out.println("Replica synced with master "
                    + config.getReplicaOfHost() + ":" + config.getReplicaOfPort());

            // Step 6: Process propagated commands
            while (running && !masterSocket.isClosed()) {
                RespParser.ParsedCommand cmd = parser.readCommand();
                if (cmd == null) {
                    break;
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
        } catch (IOException e) {
            if (running) {
                System.err.println("Replication link error: " + e.getMessage());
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
