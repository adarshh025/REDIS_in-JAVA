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
 * Per-client connection state: identity, auth/ACL user, transaction queue,
 * WATCHed keys, Pub/Sub subscriptions, and synchronized socket writes.
 */
public class ClientSession {

    private final long id;
    private final Socket socket;
    private final OutputStream out;
    private final String remoteAddress;
    private final long connectedAtMillis;
    private final Object writeLock = new Object();

    private volatile String name = "";
    private volatile String username = "default";
    private volatile boolean authenticated = true;
    private volatile String lastCommand = "";
    private volatile long lastInteractionMillis;

    private boolean inTransaction = false;
    private final List<List<String>> transactionQueue = new ArrayList<>();
    private final Map<String, Long> watchedKeyVersions = new HashMap<>();
    private final Set<String> subscriptions = new HashSet<>();
    private volatile boolean replicaConnection = false;
    private volatile boolean closing = false;

    public ClientSession(Socket socket, OutputStream out) {
        this(0L, socket, out, true);
    }

    public ClientSession(long id, Socket socket, OutputStream out, boolean authenticated) {
        this.id = id;
        this.socket = socket;
        this.out = out;
        this.remoteAddress = socket != null && socket.getRemoteSocketAddress() != null
                ? socket.getRemoteSocketAddress().toString().replace("/", "")
                : "unknown";
        this.connectedAtMillis = System.currentTimeMillis();
        this.lastInteractionMillis = this.connectedAtMillis;
        this.authenticated = authenticated;
    }

    public long getId() { return id; }
    public String getRemoteAddress() { return remoteAddress; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name == null ? "" : name; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public boolean isAuthenticated() { return authenticated; }
    public void setAuthenticated(boolean authenticated) { this.authenticated = authenticated; }
    public String getLastCommand() { return lastCommand; }

    public void recordCommand(String cmd) {
        this.lastCommand = cmd;
        this.lastInteractionMillis = System.currentTimeMillis();
    }

    public String formatInfoLine() {
        long now = System.currentTimeMillis();
        long ageSec = (now - connectedAtMillis) / 1000L;
        long idleSec = (now - lastInteractionMillis) / 1000L;
        String flags = replicaConnection ? "S" : (isInPubSubMode() ? "P" : "N");
        return "id=" + id
                + " addr=" + remoteAddress
                + " name=" + name
                + " age=" + ageSec
                + " idle=" + idleSec
                + " flags=" + flags
                + " user=" + username
                + " cmd=" + lastCommand;
    }

    public boolean sendAsync(RespValue value) {
        return sendRaw(RespSerializer.serialize(value));
    }

    public boolean sendRaw(byte[] bytes) {
        if (closing) return false;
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
        closing = true;
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    // Transaction & optimistic locking
    public boolean isInTransaction() { return inTransaction; }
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

    // Pub/Sub
    public void addSubscription(String channel) { subscriptions.add(channel); }
    public void removeSubscription(String channel) { subscriptions.remove(channel); }
    public Set<String> getSubscriptions() { return subscriptions; }
    public int getSubscriptionCount() { return subscriptions.size(); }
    public boolean isInPubSubMode() { return !subscriptions.isEmpty(); }

    // Replication
    public boolean isReplicaConnection() { return replicaConnection; }
    public void markAsReplicaConnection() { this.replicaConnection = true; }
}
