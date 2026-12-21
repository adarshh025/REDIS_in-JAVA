package com.adarsh.redis.server;

import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespValue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Per-client connection state: transaction queue, WATCHed keys for optimistic locking,
 * Pub/Sub subscriptions, and thread-safe socket writes.
 */
public class ClientSession {

    private final Socket socket;
    private final OutputStream out;
    private final Object writeLock = new Object();

    private boolean inTransaction = false;
    private final List<List<String>> transactionQueue = new ArrayList<>();
    private final Map<String, Long> watchedKeyVersions = new HashMap<>();
    private final Set<String> subscriptions = new HashSet<>();
    private boolean replicaConnection = false;

    public ClientSession(Socket socket, OutputStream out) {
        this.socket = socket;
        this.out = out;
    }

    public boolean sendAsync(RespValue value) {
        return sendRaw(RespSerializer.serialize(value));
    }

    public boolean sendRaw(byte[] bytes) {
        synchronized (writeLock) {
            try {
                out.write(bytes);
                out.flush();
                return true;
            } catch (IOException e) {
                return false;
            }
        }
    }

    public void closeQuietly() {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    // ---- Transaction & Optimistic Locking ----

    public boolean isInTransaction() {
        return inTransaction;
    }

    public void beginTransaction() {
        this.inTransaction = true;
        this.transactionQueue.clear();
    }

    public void queueCommand(List<String> args) {
        transactionQueue.add(List.copyOf(args));
    }

    public List<List<String>> drainTransactionQueue() {
        List<List<String>> copy = new ArrayList<>(transactionQueue);
        transactionQueue.clear();
        inTransaction = false;
        return copy;
    }

    public void discardTransaction() {
        transactionQueue.clear();
        inTransaction = false;
        watchedKeyVersions.clear();
    }

    public void watchKey(String key, long version) {
        watchedKeyVersions.putIfAbsent(key, version);
    }

    public Map<String, Long> getWatchedKeyVersions() {
        return Map.copyOf(watchedKeyVersions);
    }

    public void clearWatchedKeys() {
        watchedKeyVersions.clear();
    }

    // ---- Pub/Sub ----

    public void addSubscription(String channel) {
        subscriptions.add(channel);
    }

    public void removeSubscription(String channel) {
        subscriptions.remove(channel);
    }

    public Set<String> getSubscriptions() {
        return subscriptions;
    }

    public int getSubscriptionCount() {
        return subscriptions.size();
    }

    public boolean isInPubSubMode() {
        return !subscriptions.isEmpty();
    }

    // ---- Replication ----

    public boolean isReplicaConnection() {
        return replicaConnection;
    }

    public void markAsReplicaConnection() {
        this.replicaConnection = true;
    }
}
