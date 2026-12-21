package com.adarsh.redis.replication;

import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.server.ClientSession;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages master-replica replication state, command propagation, offsets, and WAIT acknowledgments.
 */
public class ReplicationManager {

    /**
     * Minimal valid empty RDB file (Redis 7 header + EOF + checksum).
     */
    private static final byte[] EMPTY_RDB_BYTES = Base64.getDecoder().decode(
            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
    );

    private final ServerConfig config;
    private final String replicationId;
    private final AtomicLong masterOffset = new AtomicLong(0);
    private final AtomicLong replicaProcessedOffset = new AtomicLong(0);
    private final CopyOnWriteArrayList<ReplicaConnection> replicas = new CopyOnWriteArrayList<>();

    public ReplicationManager(ServerConfig config) {
        this.config = config;
        this.replicationId = generateReplicationId();
    }

    public boolean isReplica() {
        return config.isReplica();
    }

    public String getRole() {
        return config.isReplica() ? "slave" : "master";
    }

    public String getReplicationId() {
        return replicationId;
    }

    public long getMasterOffset() {
        return masterOffset.get();
    }

    public long getReplicaProcessedOffset() {
        return replicaProcessedOffset.get();
    }

    public void addReplicaProcessedBytes(long bytes) {
        replicaProcessedOffset.addAndGet(bytes);
    }

    public byte[] getEmptyRdbBytes() {
        return EMPTY_RDB_BYTES;
    }

    public void registerReplica(ClientSession session) {
        replicas.add(new ReplicaConnection(session));
    }

    public void unregisterReplica(ClientSession session) {
        replicas.removeIf(r -> r.session == session);
    }

    public void recordReplicaAck(ClientSession session, long offset) {
        for (ReplicaConnection replica : replicas) {
            if (replica.session == session) {
                replica.ackOffset.set(offset);
                break;
            }
        }
    }

    public int getConnectedReplicaCount() {
        return replicas.size();
    }

    public void propagateWrite(List<String> commandArgs) {
        if (config.isReplica() || replicas.isEmpty()) {
            return;
        }
        byte[] payload = RespSerializer.serializeCommand(commandArgs);
        masterOffset.addAndGet(payload.length);
        for (ReplicaConnection replica : replicas) {
            if (!replica.session.sendRaw(payload)) {
                replicas.remove(replica);
            }
        }
    }

    /**
     * Waits up to {@code timeoutMillis} for at least {@code requiredReplicas} replicas
     * to acknowledge the current master replication offset.
     */
    public int waitForAcks(int requiredReplicas, long timeoutMillis) {
        if (replicas.isEmpty()) {
            return 0;
        }
        long targetOffset = masterOffset.get();
        if (targetOffset == 0) {
            return replicas.size();
        }

        int alreadyAcked = countAcked(targetOffset);
        if (alreadyAcked >= requiredReplicas) {
            return alreadyAcked;
        }

        byte[] getAckCmd = RespSerializer.serializeCommand("REPLCONF", "GETACK", "*");
        for (ReplicaConnection replica : replicas) {
            if (replica.ackOffset.get() < targetOffset) {
                replica.session.sendRaw(getAckCmd);
            }
        }

        long deadline = System.currentTimeMillis() + Math.max(0, timeoutMillis);
        while (System.currentTimeMillis() < deadline) {
            int acked = countAcked(targetOffset);
            if (acked >= requiredReplicas) {
                return acked;
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return countAcked(targetOffset);
    }

    public String buildInfoReplicationSection() {
        StringBuilder sb = new StringBuilder();
        sb.append("# Replication\r\n");
        sb.append("role:").append(getRole()).append("\r\n");
        sb.append("connected_slaves:").append(replicas.size()).append("\r\n");
        sb.append("master_replid:").append(replicationId).append("\r\n");
        sb.append("master_repl_offset:").append(masterOffset.get()).append("\r\n");
        return sb.toString();
    }

    private int countAcked(long targetOffset) {
        int count = 0;
        for (ReplicaConnection replica : replicas) {
            if (replica.ackOffset.get() >= targetOffset) {
                count++;
            }
        }
        return count;
    }

    private static String generateReplicationId() {
        byte[] bytes = new byte[20];
        new SecureRandom().nextBytes(bytes);
        StringBuilder sb = new StringBuilder(40);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private static final class ReplicaConnection {
        private final ClientSession session;
        private final AtomicLong ackOffset = new AtomicLong(0);

        private ReplicaConnection(ClientSession session) {
            this.session = session;
        }
    }
}
