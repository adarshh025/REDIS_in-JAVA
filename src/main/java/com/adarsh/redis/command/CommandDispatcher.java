package com.adarsh.redis.command;

import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.server.ClientSession;
import com.adarsh.redis.storage.InMemoryStore;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Dispatches Redis commands across storage, transactions (with optimistic locking),
 * Pub/Sub, lists, and replication subsystems.
 */
public class CommandDispatcher {

    private static final Set<String> WRITE_COMMANDS = Set.of(
            "SET", "DEL", "INCR", "LPUSH", "RPUSH", "LPOP", "RPOP", "EXPIRE", "PEXPIRE"
    );

    private static final Set<String> PUBSUB_ALLOWED_COMMANDS = Set.of(
            "SUBSCRIBE", "UNSUBSCRIBE", "PING", "QUIT"
    );

    private final InMemoryStore store;
    private final PubSubBroker pubSubBroker;
    private final ReplicationManager replicationManager;

    public CommandDispatcher(InMemoryStore store, PubSubBroker pubSubBroker, ReplicationManager replicationManager) {
        this.store = store;
        this.pubSubBroker = pubSubBroker;
        this.replicationManager = replicationManager;
    }

    /**
     * Handles a command received from a regular client connection.
     * Writes the response directly via {@code session} when needed (e.g. SUBSCRIBE, PSYNC).
     */
    public void handleCommand(ClientSession session, List<String> args) {
        if (args.isEmpty()) {
            return;
        }
        String cmd = args.get(0).toUpperCase(Locale.ROOT);

        // Pub/Sub mode restricts allowed commands
        if (session.isInPubSubMode() && !PUBSUB_ALLOWED_COMMANDS.contains(cmd)) {
            session.sendAsync(RespValue.error(
                    "ERR Can't execute '" + cmd.toLowerCase(Locale.ROOT) + "' in subscribed mode"));
            return;
        }

        // Transaction lifecycle commands
        switch (cmd) {
            case "MULTI" -> {
                if (session.isInTransaction()) {
                    session.sendAsync(RespValue.error("ERR MULTI calls can not be nested"));
                } else {
                    session.beginTransaction();
                    session.sendAsync(RespValue.OK);
                }
                return;
            }
            case "DISCARD" -> {
                if (!session.isInTransaction()) {
                    session.sendAsync(RespValue.error("ERR DISCARD without MULTI"));
                } else {
                    session.discardTransaction();
                    session.sendAsync(RespValue.OK);
                }
                return;
            }
            case "EXEC" -> {
                executeTransaction(session);
                return;
            }
            case "WATCH" -> {
                if (session.isInTransaction()) {
                    session.sendAsync(RespValue.error("ERR WATCH inside MULTI is not allowed"));
                    return;
                }
                for (int i = 1; i < args.size(); i++) {
                    String key = args.get(i);
                    session.watchKey(key, store.getVersion(key));
                }
                session.sendAsync(RespValue.OK);
                return;
            }
            case "UNWATCH" -> {
                session.clearWatchedKeys();
                session.sendAsync(RespValue.OK);
                return;
            }
            default -> {
                // Fall through
            }
        }

        // Queue commands while inside MULTI
        if (session.isInTransaction()) {
            session.queueCommand(args);
            session.sendAsync(RespValue.QUEUED);
            return;
        }

        // Pub/Sub commands write one frame per channel directly
        if ("SUBSCRIBE".equals(cmd)) {
            handleSubscribe(session, args);
            return;
        }
        if ("UNSUBSCRIBE".equals(cmd)) {
            handleUnsubscribe(session, args);
            return;
        }

        // Replication handshake commands
        if ("PSYNC".equals(cmd)) {
            handlePsync(session);
            return;
        }
        if ("REPLCONF".equals(cmd)) {
            RespValue response = handleReplConf(session, args);
            if (response != null) {
                session.sendAsync(response);
            }
            return;
        }

        RespValue response = executeSingleCommand(session, args, true);
        if (response != null) {
            session.sendAsync(response);
        }
    }

    /**
     * Executes a command propagated from the master to a replica (no client response sent).
     */
    public void executeReplicatedCommand(List<String> args) {
        if (args.isEmpty()) {
            return;
        }
        executeSingleCommand(null, args, false);
    }

    private void executeTransaction(ClientSession session) {
        if (!session.isInTransaction()) {
            session.sendAsync(RespValue.error("ERR EXEC without MULTI"));
            return;
        }

        Map<String, Long> watched = session.getWatchedKeyVersions();
        List<List<String>> queued = session.drainTransactionQueue();
        session.clearWatchedKeys();

        // Optimistic locking check: abort transaction if any watched key changed
        for (Map.Entry<String, Long> entry : watched.entrySet()) {
            if (store.getVersion(entry.getKey()) != entry.getValue()) {
                session.sendAsync(RespValue.NULL_ARRAY);
                return;
            }
        }

        List<RespValue> results = new ArrayList<>(queued.size());
        for (List<String> cmdArgs : queued) {
            RespValue result = executeSingleCommand(session, cmdArgs, true);
            results.add(result == null ? RespValue.NULL_BULK : result);
        }
        session.sendAsync(RespValue.array(results));
    }

    private RespValue executeSingleCommand(ClientSession session, List<String> args, boolean propagate) {
        String cmd = args.get(0).toUpperCase(Locale.ROOT);
        try {
            RespValue response = switch (cmd) {
                case "PING" -> handlePing(session, args);
                case "ECHO" -> handleEcho(args);
                case "SET" -> handleSet(args);
                case "GET" -> handleGet(args);
                case "INCR" -> handleIncr(args);
                case "DEL" -> handleDel(args);
                case "EXISTS" -> handleExists(args);
                case "TYPE" -> handleType(args);
                case "KEYS" -> handleKeys(args);
                case "PTTL" -> handlePttl(args);
                case "EXPIRE" -> handleExpire(args, 1000L);
                case "PEXPIRE" -> handleExpire(args, 1L);
                case "LPUSH" -> handleLPush(args);
                case "RPUSH" -> handleRPush(args);
                case "LPOP" -> handleLPop(args);
                case "RPOP" -> handleRPop(args);
                case "LLEN" -> handleLLen(args);
                case "LRANGE" -> handleLRange(args);
                case "BLPOP" -> handleBLPop(args);
                case "PUBLISH" -> handlePublish(args);
                case "INFO" -> handleInfo();
                case "WAIT" -> handleWait(args);
                case "COMMAND" -> RespValue.EMPTY_ARRAY;
                default -> RespValue.error("ERR unknown command '" + cmd.toLowerCase(Locale.ROOT) + "'");
            };

            if (propagate && WRITE_COMMANDS.contains(cmd) && response.getType() != com.adarsh.redis.protocol.RespType.ERROR) {
                replicationManager.propagateWrite(args);
            }
            return response;
        } catch (InMemoryStore.WrongTypeException e) {
            return RespValue.error(e.getMessage());
        } catch (NumberFormatException e) {
            return RespValue.error("ERR value is not an integer or out of range");
        } catch (IllegalArgumentException e) {
            return RespValue.error(e.getMessage());
        } catch (Exception e) {
            return RespValue.error("ERR " + e.getMessage());
        }
    }

    private RespValue handlePing(ClientSession session, List<String> args) {
        if (session != null && session.isInPubSubMode()) {
            String message = args.size() >= 2 ? args.get(1) : "";
            return RespValue.array(RespValue.bulkString("pong"), RespValue.bulkString(message));
        }
        return args.size() >= 2 ? RespValue.bulkString(args.get(1)) : RespValue.PONG;
    }

    private RespValue handleEcho(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("echo");
        }
        return RespValue.bulkString(args.get(1));
    }

    private RespValue handleSet(List<String> args) {
        if (args.size() < 3) {
            return wrongArity("set");
        }
        String key = args.get(1);
        String value = args.get(2);
        long ttlMillis = -1L;

        for (int i = 3; i < args.size(); i++) {
            String option = args.get(i).toUpperCase(Locale.ROOT);
            if ("PX".equals(option)) {
                if (i + 1 >= args.size()) {
                    return RespValue.error("ERR syntax error");
                }
                ttlMillis = Long.parseLong(args.get(++i));
            } else if ("EX".equals(option)) {
                if (i + 1 >= args.size()) {
                    return RespValue.error("ERR syntax error");
                }
                ttlMillis = Long.parseLong(args.get(++i)) * 1000L;
            } else {
                return RespValue.error("ERR syntax error");
            }
        }
        store.set(key, value, ttlMillis);
        return RespValue.OK;
    }

    private RespValue handleGet(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("get");
        }
        return RespValue.bulkString(store.get(args.get(1)));
    }

    private RespValue handleIncr(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("incr");
        }
        return RespValue.integer(store.incr(args.get(1)));
    }

    private RespValue handleDel(List<String> args) {
        if (args.size() < 2) {
            return wrongArity("del");
        }
        return RespValue.integer(store.delete(args.subList(1, args.size())));
    }

    private RespValue handleExists(List<String> args) {
        if (args.size() < 2) {
            return wrongArity("exists");
        }
        return RespValue.integer(store.exists(args.subList(1, args.size())));
    }

    private RespValue handleType(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("type");
        }
        return RespValue.simpleString(store.type(args.get(1)));
    }

    private RespValue handleKeys(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("keys");
        }
        List<RespValue> keys = store.keys(args.get(1)).stream()
                .map(RespValue::bulkString)
                .toList();
        return RespValue.array(keys);
    }

    private RespValue handlePttl(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("pttl");
        }
        return RespValue.integer(store.pttl(args.get(1)));
    }

    private RespValue handleExpire(List<String> args, long multiplier) {
        if (args.size() != 3) {
            return wrongArity(args.get(0).toLowerCase(Locale.ROOT));
        }
        long ttl = Long.parseLong(args.get(2)) * multiplier;
        return RespValue.integer(store.expire(args.get(1), ttl) ? 1 : 0);
    }

    private RespValue handleLPush(List<String> args) {
        if (args.size() < 3) {
            return wrongArity("lpush");
        }
        return RespValue.integer(store.lpush(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleRPush(List<String> args) {
        if (args.size() < 3) {
            return wrongArity("rpush");
        }
        return RespValue.integer(store.rpush(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleLPop(List<String> args) {
        if (args.size() < 2 || args.size() > 3) {
            return wrongArity("lpop");
        }
        boolean withCount = args.size() == 3;
        int count = withCount ? Integer.parseInt(args.get(2)) : 1;
        List<String> popped = store.lpop(args.get(1), count);
        if (popped == null || popped.isEmpty()) {
            return RespValue.NULL_BULK;
        }
        if (!withCount) {
            return RespValue.bulkString(popped.get(0));
        }
        return RespValue.array(popped.stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleRPop(List<String> args) {
        if (args.size() < 2 || args.size() > 3) {
            return wrongArity("rpop");
        }
        boolean withCount = args.size() == 3;
        int count = withCount ? Integer.parseInt(args.get(2)) : 1;
        List<String> popped = store.rpop(args.get(1), count);
        if (popped == null || popped.isEmpty()) {
            return RespValue.NULL_BULK;
        }
        if (!withCount) {
            return RespValue.bulkString(popped.get(0));
        }
        return RespValue.array(popped.stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleLLen(List<String> args) {
        if (args.size() != 2) {
            return wrongArity("llen");
        }
        return RespValue.integer(store.llen(args.get(1)));
    }

    private RespValue handleLRange(List<String> args) {
        if (args.size() != 4) {
            return wrongArity("lrange");
        }
        int start = Integer.parseInt(args.get(2));
        int stop = Integer.parseInt(args.get(3));
        List<RespValue> values = store.lrange(args.get(1), start, stop).stream()
                .map(RespValue::bulkString)
                .toList();
        return RespValue.array(values);
    }

    private RespValue handleBLPop(List<String> args) throws InterruptedException {
        if (args.size() != 3) {
            return wrongArity("blpop");
        }
        double timeout = Double.parseDouble(args.get(2));
        InMemoryStore.ListPopResult result = store.blpop(args.get(1), timeout);
        if (result == null) {
            return RespValue.NULL_ARRAY;
        }
        return RespValue.array(RespValue.bulkString(result.key()), RespValue.bulkString(result.value()));
    }

    private void handleSubscribe(ClientSession session, List<String> args) {
        if (args.size() < 2) {
            session.sendAsync(wrongArity("subscribe"));
            return;
        }
        for (int i = 1; i < args.size(); i++) {
            String channel = args.get(i);
            int count = pubSubBroker.subscribe(session, channel);
            session.sendAsync(RespValue.array(
                    RespValue.bulkString("subscribe"),
                    RespValue.bulkString(channel),
                    RespValue.integer(count)
            ));
        }
    }

    private void handleUnsubscribe(ClientSession session, List<String> args) {
        List<String> targets = args.size() >= 2
                ? args.subList(1, args.size())
                : List.copyOf(session.getSubscriptions());
        if (targets.isEmpty()) {
            session.sendAsync(RespValue.array(
                    RespValue.bulkString("unsubscribe"),
                    RespValue.NULL_BULK,
                    RespValue.integer(0)
            ));
            return;
        }
        for (String channel : targets) {
            int count = pubSubBroker.unsubscribe(session, channel);
            session.sendAsync(RespValue.array(
                    RespValue.bulkString("unsubscribe"),
                    RespValue.bulkString(channel),
                    RespValue.integer(count)
            ));
        }
    }

    private RespValue handlePublish(List<String> args) {
        if (args.size() != 3) {
            return wrongArity("publish");
        }
        return RespValue.integer(pubSubBroker.publish(args.get(1), args.get(2)));
    }

    private RespValue handleInfo() {
        return RespValue.bulkString(replicationManager.buildInfoReplicationSection());
    }

    private RespValue handleWait(List<String> args) {
        if (args.size() != 3) {
            return wrongArity("wait");
        }
        int numReplicas = Integer.parseInt(args.get(1));
        long timeoutMillis = Long.parseLong(args.get(2));
        return RespValue.integer(replicationManager.waitForAcks(numReplicas, timeoutMillis));
    }

    private RespValue handleReplConf(ClientSession session, List<String> args) {
        if (args.size() >= 3 && "ACK".equalsIgnoreCase(args.get(1))) {
            try {
                long offset = Long.parseLong(args.get(2));
                replicationManager.recordReplicaAck(session, offset);
            } catch (NumberFormatException ignored) {
            }
            // No response expected for REPLCONF ACK
            return null;
        }
        return RespValue.OK;
    }

    private void handlePsync(ClientSession session) {
        String header = "FULLRESYNC " + replicationManager.getReplicationId()
                + " " + replicationManager.getMasterOffset();
        session.sendAsync(RespValue.simpleString(header));
        session.sendRaw(RespSerializer.serializeRdbPayload(replicationManager.getEmptyRdbBytes()));
        session.markAsReplicaConnection();
        replicationManager.registerReplica(session);
    }

    private static RespValue wrongArity(String cmd) {
        return RespValue.error("ERR wrong number of arguments for '" + cmd + "' command");
    }
}
