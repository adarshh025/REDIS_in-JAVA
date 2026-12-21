package com.adarsh.redis.replication;

import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.server.ClientSession;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.util.ServerLogger;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages master-replica replication state: real binary snapshot full resync,
 * circular backlog for partial resync (PSYNC &lt;replid&gt; &lt;offset&gt;), ordered command propagation,
 * ACK tracking, WAIT, and replication lag reporting.
 */
public class ReplicationManager {

    private static final ServerLogger LOG = new ServerLogger("replication");

    private final ServerConfig config;
    private final SnapshotEngine snapshotEngine;
    private final String replicationId;
    private final AtomicLong masterOffset = new AtomicLong(0);
    private final AtomicLong replicaProcessedOffset = new AtomicLong(0);
    private volatile String trackedMasterReplId = "?";
    private final CopyOnWriteArrayList<ReplicaConnection> replicas = new CopyOnWriteArrayList<>();

    // Circular replication backlog for partial resynchronization
    private final byte[] backlog;
    private final int backlogCapacity;
    private long backlogStartOffset = 0L;
    private int backlogWritePos = 0;
    private int backlogLength = 0;
    private final Object backlogLock = new Object();

    public ReplicationManager(ServerConfig config) {
        this(config, new SnapshotEngine());
    }

    public ReplicationManager(ServerConfig config, SnapshotEngine snapshotEngine) {
        this.config = config;
        this.snapshotEngine = snapshotEngine;
        this.replicationId = generateReplicationId();
        this.backlogCapacity = Math.max(1024, config.getReplicationBacklogBytes());
        this.backlog = new byte[this.backlogCapacity];
    }

    public boolean isReplica() { return config.isReplica(); }
    public boolean isReadOnlyReplica() { return config.isReplica() && config.isReplicaReadOnly(); }
    public String getRole() { return config.isReplica() ? "slave" : "master"; }
    public String getReplicationId() { return replicationId; }
    public long getMasterOffset() { return masterOffset.get(); }
    public long getReplicaProcessedOffset() { return replicaProcessedOffset.get(); }
    public String getTrackedMasterReplId() { return trackedMasterReplId; }

    public void setTrackedMasterState(String replId, long offset) {
        this.trackedMasterReplId = replId == null ? "?" : replId;
        this.replicaProcessedOffset.set(offset);
    }

    public void addReplicaProcessedBytes(long bytes) {
        replicaProcessedOffset.addAndGet(bytes);
    }

    public byte[] buildFullSyncSnapshot(InMemoryStore store) throws IOException {
        return snapshotEngine.serialize(store);
    }

    /**
     * Attempts to return missed backlog bytes for a partial resync request.
     * Returns null if full resynchronization is required.
     */
    public byte[] tryGetPartialResyncBytes(String requestedReplId, long requestedOffset) {
        if (!replicationId.equals(requestedReplId) || requestedOffset < 0) {
            return null;
        }
        synchronized (backlogLock) {
            long currentOffset = masterOffset.get();
            if (requestedOffset < backlogStartOffset || requestedOffset > currentOffset) {
                return null;
            }
            int missedLen = (int) (currentOffset - requestedOffset);
            if (missedLen == 0) {
                return new byte[0];
            }
            int startOffsetFromBacklog = (int) (requestedOffset - backlogStartOffset);
            int readPos = (backlogWritePos - backlogLength + startOffsetFromBacklog + backlogCapacity) % backlogCapacity;
            byte[] out = new byte[missedLen];
            int firstChunk = Math.min(missedLen, backlogCapacity - readPos);
            System.arraycopy(backlog, readPos, out, 0, firstChunk);
            if (firstChunk < missedLen) {
                System.arraycopy(backlog, 0, out, firstChunk, missedLen - firstChunk);
            }
            return out;
        }
    }

    public void registerReplica(ClientSession session, long initialOffset) {
        ReplicaConnection conn = new ReplicaConnection(session, initialOffset);
        replicas.add(conn);
        LOG.info("Replica registered id=" + session.getId() + " addr=" + session.getRemoteAddress()
                + " offset=" + initialOffset);
    }

    public void unregisterReplica(ClientSession session) {
        replicas.removeIf(r -> r.session == session);
    }

    public void recordReplicaAck(ClientSession session, long offset) {
        long now = System.currentTimeMillis();
        for (ReplicaConnection replica : replicas) {
            if (replica.session == session) {
                replica.ackOffset.set(offset);
                replica.lastAckMillis.set(now);
                break;
            }
        }
    }

    public int getConnectedReplicaCount() {
        return replicas.size();
    }

    public void propagateWrite(List<String> commandArgs) {
        if (config.isReplica()) {
            return;
        }
        byte[] payload = RespSerializer.serializeCommand(commandArgs);
        synchronized (backlogLock) {
            appendToBacklog(payload);
            masterOffset.addAndGet(payload.length);
        }
        for (ReplicaConnection replica : replicas) {
            if (!replica.session.sendRaw(payload)) {
                replicas.remove(replica);
            }
        }
    }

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
        if (config.isReplica()) {
            sb.append("master_host:").append(config.getReplicaOfHost()).append("\r\n");
            sb.append("master_port:").append(config.getReplicaOfPort()).append("\r\n");
            sb.append("replica_read_only:").append(config.isReplicaReadOnly() ? 1 : 0).append("\r\n");
            sb.append("master_replid:").append(trackedMasterReplId).append("\r\n");
            sb.append("slave_repl_offset:").append(replicaProcessedOffset.get()).append("\r\n");
        } else {
            long mOffset = masterOffset.get();
            sb.append("connected_slaves:").append(replicas.size()).append("\r\n");
            sb.append("master_replid:").append(replicationId).append("\r\n");
            sb.append("master_repl_offset:").append(mOffset).append("\r\n");
            synchronized (backlogLock) {
                sb.append("repl_backlog_size:").append(backlogCapacity).append("\r\n");
                sb.append("repl_backlog_first_byte_offset:").append(backlogStartOffset).append("\r\n");
                sb.append("repl_backlog_histlen:").append(backlogLength).append("\r\n");
            }
            int idx = 0;
            long now = System.currentTimeMillis();
            for (ReplicaConnection r : replicas) {
                long rOffset = r.ackOffset.get();
                long lagSec = Math.max(0L, (now - r.lastAckMillis.get()) / 1000L);
                sb.append("slave").append(idx++).append(":")
                        .append("addr=").append(r.session.getRemoteAddress())
                        .append(",state=online")
                        .append(",offset=").append(rOffset)
                        .append(",byte_lag=").append(Math.max(0L, mOffset - rOffset))
                        .append(",lag=").append(lagSec)
                        .append("\r\n");
            }
        }
        return sb.toString();
    }

    private void appendToBacklog(byte[] bytes) {
        if (bytes.length >= backlogCapacity) {
            int start = bytes.length - backlogCapacity;
            System.arraycopy(bytes, start, backlog, 0, backlogCapacity);
            backlogStartOffset = masterOffset.get() + start;
            backlogWritePos = 0;
            backlogLength = backlogCapacity;
            return;
        }
        int firstChunk = Math.min(bytes.length, backlogCapacity - backlogWritePos);
        System.arraycopy(bytes, 0, backlog, backlogWritePos, firstChunk);
        if (firstChunk < bytes.length) {
            System.arraycopy(bytes, firstChunk, backlog, 0, bytes.length - firstChunk);
        }
        backlogWritePos = (backlogWritePos + bytes.length) % backlogCapacity;
        int newLen = backlogLength + bytes.length;
        if (newLen > backlogCapacity) {
            int overflow = newLen - backlogCapacity;
            backlogStartOffset += overflow;
            backlogLength = backlogCapacity;
        } else {
            backlogLength = newLen;
        }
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
        private final AtomicLong ackOffset;
        private final AtomicLong lastAckMillis;

        private ReplicaConnection(ClientSession session, long initialOffset) {
            this.session = session;
            this.ackOffset = new AtomicLong(initialOffset);
            this.lastAckMillis = new AtomicLong(System.currentTimeMillis());
        }
    }
}
