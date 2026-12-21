package com.adarsh.redis.observability;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Real-time server telemetry counters and slowlog ring buffer.
 */
public class ServerMetrics {

    private final long startedAtMillis = System.currentTimeMillis();
    private final AtomicLong totalConnectionsReceived = new AtomicLong();
    private final AtomicInteger connectedClients = new AtomicInteger();
    private final AtomicLong rejectedConnections = new AtomicLong();
    private final AtomicLong totalCommandsProcessed = new AtomicLong();
    private final AtomicLong keyspaceHits = new AtomicLong();
    private final AtomicLong keyspaceMisses = new AtomicLong();
    private final AtomicLong expiredKeys = new AtomicLong();
    private final AtomicLong evictedKeys = new AtomicLong();
    private final AtomicLong authFailures = new AtomicLong();
    private final AtomicLong protocolErrors = new AtomicLong();
    private final ConcurrentHashMap<String, AtomicLong> commandCounts = new ConcurrentHashMap<>();

    private final AtomicLong slowLogNextId = new AtomicLong(0);
    private final Deque<SlowLogEntry> slowLog = new ArrayDeque<>();
    private final Object slowLogLock = new Object();

    public long getStartedAtMillis() { return startedAtMillis; }
    public long getUptimeSeconds() { return Math.max(0, (System.currentTimeMillis() - startedAtMillis) / 1000L); }

    public void onClientConnected() {
        totalConnectionsReceived.incrementAndGet();
        connectedClients.incrementAndGet();
    }

    public void onClientDisconnected() {
        connectedClients.decrementAndGet();
    }

    public void onConnectionRejected() {
        rejectedConnections.incrementAndGet();
    }

    public void onCommandExecuted(String commandName, long durationMicros, String summary, long slowThresholdMicros, int maxSlowLogLen) {
        totalCommandsProcessed.incrementAndGet();
        commandCounts.computeIfAbsent(commandName, k -> new AtomicLong()).incrementAndGet();
        if (slowThresholdMicros >= 0 && durationMicros >= slowThresholdMicros && maxSlowLogLen > 0) {
            synchronized (slowLogLock) {
                long id = slowLogNextId.getAndIncrement();
                slowLog.addFirst(new SlowLogEntry(id, System.currentTimeMillis() / 1000L, durationMicros, summary));
                while (slowLog.size() > maxSlowLogLen) {
                    slowLog.removeLast();
                }
            }
        }
    }

    public void onKeyHit() { keyspaceHits.incrementAndGet(); }
    public void onKeyMiss() { keyspaceMisses.incrementAndGet(); }
    public void onKeysExpired(long count) { if (count > 0) expiredKeys.addAndGet(count); }
    public void onKeyEvicted() { evictedKeys.incrementAndGet(); }
    public void onAuthFailure() { authFailures.incrementAndGet(); }
    public void onProtocolError() { protocolErrors.incrementAndGet(); }

    public long getTotalConnectionsReceived() { return totalConnectionsReceived.get(); }
    public int getConnectedClients() { return connectedClients.get(); }
    public long getRejectedConnections() { return rejectedConnections.get(); }
    public long getTotalCommandsProcessed() { return totalCommandsProcessed.get(); }
    public long getKeyspaceHits() { return keyspaceHits.get(); }
    public long getKeyspaceMisses() { return keyspaceMisses.get(); }
    public long getExpiredKeys() { return expiredKeys.get(); }
    public long getEvictedKeys() { return evictedKeys.get(); }
    public long getAuthFailures() { return authFailures.get(); }
    public long getProtocolErrors() { return protocolErrors.get(); }

    public Map<String, Long> getCommandCountsSnapshot() {
        Map<String, Long> snap = new ConcurrentHashMap<>();
        commandCounts.forEach((k, v) -> snap.put(k, v.get()));
        return snap;
    }

    public List<SlowLogEntry> getSlowLogEntries(int count) {
        synchronized (slowLogLock) {
            List<SlowLogEntry> out = new ArrayList<>();
            int i = 0;
            for (SlowLogEntry entry : slowLog) {
                if (i++ >= count) break;
                out.add(entry);
            }
            return out;
        }
    }

    public int getSlowLogLength() {
        synchronized (slowLogLock) {
            return slowLog.size();
        }
    }

    public void resetSlowLog() {
        synchronized (slowLogLock) {
            slowLog.clear();
        }
    }

    public record SlowLogEntry(long id, long timestampEpochSec, long durationMicros, String command) {
    }
}
