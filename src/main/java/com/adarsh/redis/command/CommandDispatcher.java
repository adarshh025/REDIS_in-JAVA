package com.adarsh.redis.command;

import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.AofEngine;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.protocol.RespSerializer;
import com.adarsh.redis.protocol.RespType;
import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.server.ClientRegistry;
import com.adarsh.redis.server.ClientSession;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.storage.SortedSet;
import com.adarsh.redis.storage.StoredEntry;
import com.adarsh.redis.util.RedisException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Central command router enforcing authentication/ACL, Pub/Sub restrictions,
 * replica read-only mode, single-writer ordering for transactions/AOF/replication,
 * and execution telemetry / slowlog recording.
 */
public class CommandDispatcher {

    private static final Set<String> PUBSUB_ALLOWED_COMMANDS = Set.of(
            "SUBSCRIBE", "UNSUBSCRIBE", "PING", "QUIT"
    );

    private static final Set<String> NO_AUTH_COMMANDS = Set.of("AUTH", "QUIT");

    private final InMemoryStore store;
    private final PubSubBroker pubSubBroker;
    private final ReplicationManager replicationManager;
    private final ServerConfig config;
    private final ServerMetrics metrics;
    private final ClientRegistry clientRegistry;
    private final AclManager aclManager;
    private final AofEngine aofEngine;
    private final SnapshotEngine snapshotEngine;

    /**
     * Backward-compatible constructor.
     */
    public CommandDispatcher(InMemoryStore store, PubSubBroker pubSubBroker, ReplicationManager replicationManager) {
        this(store, pubSubBroker, replicationManager,
                new ServerConfig(6379, null, -1),
                new ServerMetrics(),
                new ClientRegistry(),
                new AclManager(null),
                new AofEngine(new ServerConfig(6379, null, -1)),
                new SnapshotEngine());
    }

    public CommandDispatcher(
            InMemoryStore store,
            PubSubBroker pubSubBroker,
            ReplicationManager replicationManager,
            ServerConfig config,
            ServerMetrics metrics,
            ClientRegistry clientRegistry,
            AclManager aclManager,
            AofEngine aofEngine,
            SnapshotEngine snapshotEngine
    ) {
        this.store = store;
        this.pubSubBroker = pubSubBroker;
        this.replicationManager = replicationManager;
        this.config = config;
        this.metrics = metrics;
        this.clientRegistry = clientRegistry;
        this.aclManager = aclManager;
        this.aofEngine = aofEngine;
        this.snapshotEngine = snapshotEngine;
    }

    public void handleCommand(ClientSession session, List<String> args) {
        if (args.isEmpty()) return;
        String cmd = args.get(0).toUpperCase(Locale.ROOT);
        long startNanos = System.nanoTime();
        session.recordCommand(cmd.toLowerCase(Locale.ROOT));

        try {
            // Authentication enforcement
            if (!session.isAuthenticated() && !NO_AUTH_COMMANDS.contains(cmd)) {
                session.sendAsync(RespValue.error("NOAUTH Authentication required."));
                return;
            }

            // ACL authorization check
            CommandMetadata.Meta meta = CommandMetadata.get(cmd);
            if (meta != null && session.isAuthenticated() && !"AUTH".equals(cmd) && !"QUIT".equals(cmd)) {
                if (!aclManager.isCommandAllowed(session.getUsername(), cmd, meta.categories())) {
                    session.sendAsync(RespValue.error(
                            "NOPERM this user has no permissions to run the '" + cmd.toLowerCase(Locale.ROOT) + "' command"));
                    return;
                }
            }

            // Pub/Sub mode restrictions
            if (session.isInPubSubMode() && !PUBSUB_ALLOWED_COMMANDS.contains(cmd)) {
                session.sendAsync(RespValue.error(
                        "ERR Can't execute '" + cmd.toLowerCase(Locale.ROOT) + "' in subscribed mode"));
                return;
            }

            // Read-only replica enforcement
            if (meta != null && meta.write() && replicationManager.isReadOnlyReplica() && !session.isInTransaction()) {
                session.sendAsync(RespValue.error(new RedisException.ReadOnlyReplicaException().getMessage()));
                return;
            }

            // Transaction lifecycle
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
                default -> {}
            }

            // Queue commands inside MULTI
            if (session.isInTransaction()) {
                if (meta == null) {
                    session.sendAsync(RespValue.error("ERR unknown command '" + cmd.toLowerCase(Locale.ROOT) + "'"));
                    return;
                }
                if ("SUBSCRIBE".equals(cmd) || "UNSUBSCRIBE".equals(cmd)) {
                    session.sendAsync(RespValue.error("ERR " + cmd + " inside MULTI is not allowed"));
                    return;
                }
                session.queueCommand(args);
                session.sendAsync(RespValue.QUEUED);
                return;
            }

            // Blocking pops MUST NOT hold store.getMutationLock() while waiting!
            if ("BLPOP".equals(cmd) || "BRPOP".equals(cmd)) {
                boolean fromLeft = "BLPOP".equals(cmd);
                RespValue popResp = handleBlockingPopUnlocked(args, fromLeft);
                session.sendAsync(popResp);
                return;
            }

            // Direct multi-frame responses
            if ("SUBSCRIBE".equals(cmd)) {
                handleSubscribe(session, args);
                return;
            }
            if ("UNSUBSCRIBE".equals(cmd)) {
                handleUnsubscribe(session, args);
                return;
            }
            if ("PSYNC".equals(cmd)) {
                handlePsync(session, args);
                return;
            }
            if ("REPLCONF".equals(cmd)) {
                RespValue resp = handleReplConf(session, args);
                if (resp != null) session.sendAsync(resp);
                return;
            }

            RespValue response;
            if (meta != null && meta.write()) {
                // Single-writer lock guarantees strict order across memory, AOF, and replication
                synchronized (store.getMutationLock()) {
                    if (aofEngine.isEnabled() && aofEngine.isWriteDisabled()) {
                        response = RespValue.error("MISCONF AOF writes are disabled due to prior persistence error: "
                                + aofEngine.getLastError());
                    } else {
                        boolean needFullRollback = aofEngine.isEnabled()
                                && ("FLUSHDB".equals(cmd)
                                || (config.getMaxMemoryBytes() > 0 && config.getEvictionPolicy() != com.adarsh.redis.config.EvictionPolicy.NOEVICTION));
                        Map<String, InMemoryStore.KeySnapshot> preAll = needFullRollback ? store.captureAllKeys() : null;
                        Map<String, InMemoryStore.KeySnapshot> preKeys = (aofEngine.isEnabled() && !needFullRollback)
                                ? capturePreImages(args) : null;

                        ExecOutcome outcome = executeSingleCommandInternal(session, args);
                        response = outcome.response();
                        if (outcome.canonicalWrite() != null && response.getType() != RespType.ERROR) {
                            if (aofEngine.isEnabled()) {
                                try {
                                    aofEngine.append(outcome.canonicalWrite());
                                } catch (AofEngine.AofPersistenceException e) {
                                    if (preAll != null) store.restoreAllKeys(preAll);
                                    else if (preKeys != null) store.restoreKeys(preKeys);
                                    session.sendAsync(RespValue.error(e.getMessage()));
                                    return;
                                }
                            }
                            replicationManager.propagateWrite(outcome.canonicalWrite());
                        }
                    }
                }
            } else {
                response = executeSingleCommandInternal(session, args).response();
            }
            if (response != null) {
                session.sendAsync(response);
            }
        } finally {
            long durationMicros = (System.nanoTime() - startNanos) / 1000L;
            String summary = formatSlowLogSummary(cmd, args);
            metrics.onCommandExecuted(cmd, durationMicros, summary,
                    config.getSlowLogSlowerThanMicros(), config.getSlowLogMaxLen());
        }
    }

    private static String formatSlowLogSummary(String cmd, List<String> args) {
        if ("AUTH".equals(cmd)) {
            return "AUTH <redacted>";
        }
        int limit = Math.min(args.size(), 6);
        List<String> sanitized = new ArrayList<>(limit);
        for (int i = 0; i < limit; i++) {
            String tok = args.get(i);
            if ("ACL".equals(cmd) && tok.startsWith(">")) {
                sanitized.add("><redacted>");
            } else {
                sanitized.add(tok);
            }
        }
        String joined = String.join(" ", sanitized);
        return args.size() > limit ? joined + " ..." : joined;
    }

    private RespValue handleBlockingPopUnlocked(List<String> args, boolean fromLeft) {
        if (args.size() != 3) {
            return wrongArity(fromLeft ? "blpop" : "brpop");
        }
        if (aofEngine.isEnabled() && aofEngine.isWriteDisabled()) {
            return RespValue.error("MISCONF AOF writes are disabled due to prior persistence error: "
                    + aofEngine.getLastError());
        }
        try {
            double timeout = Double.parseDouble(args.get(2));
            InMemoryStore.ListPopResult result = fromLeft
                    ? store.blpop(args.get(1), timeout)
                    : store.brpop(args.get(1), timeout);
            if (result == null) {
                return RespValue.NULL_ARRAY;
            }
            // Persist & replicate the exact deterministic pop
            List<String> detCmd = List.of(fromLeft ? "LPOP" : "RPOP", result.key());
            synchronized (store.getMutationLock()) {
                if (aofEngine.isEnabled()) {
                    try {
                        aofEngine.append(detCmd);
                    } catch (AofEngine.AofPersistenceException e) {
                        // Re-insert popped item at original end so memory stays consistent with AOF
                        if (fromLeft) store.lpush(result.key(), List.of(result.value()));
                        else store.rpush(result.key(), List.of(result.value()));
                        return RespValue.error(e.getMessage());
                    }
                }
                replicationManager.propagateWrite(detCmd);
            }
            return RespValue.array(RespValue.bulkString(result.key()), RespValue.bulkString(result.value()));
        } catch (RedisException e) {
            return RespValue.error(e.getMessage());
        } catch (NumberFormatException e) {
            return RespValue.error("ERR value is not a valid float");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return RespValue.NULL_ARRAY;
        }
    }

    public void executeReplicatedCommand(List<String> args) {
        if (args.isEmpty()) return;
        synchronized (store.getMutationLock()) {
            executeSingleCommandInternal(null, args);
        }
    }

    private void executeTransaction(ClientSession session) {
        if (!session.isInTransaction()) {
            session.sendAsync(RespValue.error("ERR EXEC without MULTI"));
            return;
        }
        Map<String, Long> watched = session.getWatchedKeyVersions();
        List<List<String>> queued = session.drainTransactionQueue();
        session.clearWatchedKeys();

        synchronized (store.getMutationLock()) {
            for (Map.Entry<String, Long> entry : watched.entrySet()) {
                if (store.getVersion(entry.getKey()) != entry.getValue()) {
                    session.sendAsync(RespValue.NULL_ARRAY);
                    return;
                }
            }
            boolean hasWrites = queued.stream().anyMatch(q -> {
                CommandMetadata.Meta m = CommandMetadata.get(q.get(0).toUpperCase(Locale.ROOT));
                return m != null && m.write();
            });
            if (hasWrites && aofEngine.isEnabled() && aofEngine.isWriteDisabled()) {
                session.sendAsync(RespValue.error(
                        "MISCONF AOF writes are disabled due to prior persistence error: " + aofEngine.getLastError()));
                return;
            }

            boolean needFullRollback = hasWrites && aofEngine.isEnabled()
                    && (queued.stream().anyMatch(q -> "FLUSHDB".equalsIgnoreCase(q.get(0)))
                    || (config.getMaxMemoryBytes() > 0 && config.getEvictionPolicy() != com.adarsh.redis.config.EvictionPolicy.NOEVICTION));
            Map<String, InMemoryStore.KeySnapshot> preAll = needFullRollback ? store.captureAllKeys() : null;
            Map<String, InMemoryStore.KeySnapshot> preKeys = (hasWrites && aofEngine.isEnabled() && !needFullRollback)
                    ? capturePreImagesForBatch(queued) : null;

            List<RespValue> results = new ArrayList<>(queued.size());
            List<List<String>> canonicalWrites = new ArrayList<>();
            for (List<String> cmdArgs : queued) {
                String cmdName = cmdArgs.get(0).toUpperCase(Locale.ROOT);
                CommandMetadata.Meta meta = CommandMetadata.get(cmdName);
                boolean isWrite = meta != null && meta.write();
                if (isWrite && replicationManager.isReadOnlyReplica()) {
                    results.add(RespValue.error(new RedisException.ReadOnlyReplicaException().getMessage()));
                    continue;
                }
                ExecOutcome outcome = executeSingleCommandInternal(session, cmdArgs);
                results.add(outcome.response() == null ? RespValue.NULL_BULK : outcome.response());
                if (isWrite && outcome.canonicalWrite() != null && outcome.response().getType() != RespType.ERROR) {
                    canonicalWrites.add(outcome.canonicalWrite());
                }
            }

            if (!canonicalWrites.isEmpty()) {
                if (aofEngine.isEnabled()) {
                    try {
                        aofEngine.appendBatch(canonicalWrites);
                    } catch (AofEngine.AofPersistenceException e) {
                        if (preAll != null) store.restoreAllKeys(preAll);
                        else if (preKeys != null) store.restoreKeys(preKeys);
                        session.sendAsync(RespValue.error(e.getMessage()));
                        return;
                    }
                }
                for (List<String> cw : canonicalWrites) {
                    replicationManager.propagateWrite(cw);
                }
            }
            session.sendAsync(RespValue.array(results));
        }
    }

    private Map<String, InMemoryStore.KeySnapshot> capturePreImages(List<String> args) {
        Map<String, InMemoryStore.KeySnapshot> map = new LinkedHashMap<>();
        capturePreImagesInto(args, map);
        return map;
    }

    private Map<String, InMemoryStore.KeySnapshot> capturePreImagesForBatch(List<List<String>> batch) {
        Map<String, InMemoryStore.KeySnapshot> map = new LinkedHashMap<>();
        for (List<String> args : batch) {
            capturePreImagesInto(args, map);
        }
        return map;
    }

    private void capturePreImagesInto(List<String> args, Map<String, InMemoryStore.KeySnapshot> map) {
        if (args.size() < 2) return;
        String cmd = args.get(0).toUpperCase(Locale.ROOT);
        CommandMetadata.Meta meta = CommandMetadata.get(cmd);
        if (meta == null || !meta.write()) return;
        switch (cmd) {
            case "MSET" -> {
                for (int i = 1; i < args.size(); i += 2) {
                    map.computeIfAbsent(args.get(i), store::captureKey);
                }
            }
            case "DEL" -> {
                for (int i = 1; i < args.size(); i++) {
                    map.computeIfAbsent(args.get(i), store::captureKey);
                }
            }
            case "RENAME", "RENAMENX" -> {
                map.computeIfAbsent(args.get(1), store::captureKey);
                if (args.size() >= 3) map.computeIfAbsent(args.get(2), store::captureKey);
            }
            default -> map.computeIfAbsent(args.get(1), store::captureKey);
        }
    }

    private record ExecOutcome(RespValue response, List<String> canonicalWrite) {}

    private ExecOutcome executeSingleCommandInternal(ClientSession session, List<String> args) {
        String cmd = args.get(0).toUpperCase(Locale.ROOT);
        try {
            @SuppressWarnings("unchecked")
            List<String>[] canonicalHolder = new List[]{null};
            RespValue response = switch (cmd) {
                // Connection / Auth
                case "PING" -> handlePing(session, args);
                case "ECHO" -> handleEcho(args);
                case "AUTH" -> handleAuth(session, args);
                case "QUIT" -> RespValue.OK;
                case "COMMAND" -> handleCommandInfo(args);
                case "CLIENT" -> handleClient(session, args);

                // Strings
                case "SET" -> handleSet(args, canonicalHolder);
                case "SETNX" -> handleSetNx(args);
                case "GET" -> handleGet(args);
                case "MGET" -> handleMGet(args);
                case "MSET" -> handleMSet(args);
                case "GETSET" -> handleGetSet(args);
                case "GETDEL" -> handleGetDel(args);
                case "GETEX" -> handleGetEx(args, canonicalHolder);
                case "APPEND" -> handleAppend(args);
                case "STRLEN" -> handleStrLen(args);
                case "GETRANGE" -> handleGetRange(args);
                case "SETRANGE" -> handleSetRange(args);
                case "INCR" -> handleIncr(args);
                case "INCRBY" -> handleIncrBy(args);
                case "INCRBYFLOAT" -> handleIncrByFloat(args);
                case "DECR" -> handleDecr(args);
                case "DECRBY" -> handleDecrBy(args);

                // Keys & Expiry
                case "DEL" -> handleDel(args);
                case "EXISTS" -> handleExists(args);
                case "TYPE" -> handleType(args);
                case "KEYS" -> handleKeys(args);
                case "SCAN" -> handleScan(args);
                case "DBSIZE" -> RespValue.integer(store.dbSize());
                case "RANDOMKEY" -> RespValue.bulkString(store.randomKey());
                case "RENAME" -> handleRename(args);
                case "RENAMENX" -> handleRenameNx(args);
                case "FLUSHDB" -> { store.flushDb(); yield RespValue.OK; }
                case "TTL" -> handleTtl(args);
                case "PTTL" -> handlePttl(args);
                case "EXPIRE" -> handleExpire(args, 1000L, canonicalHolder);
                case "PEXPIRE" -> handleExpire(args, 1L, canonicalHolder);
                case "EXPIREAT" -> handleExpireAt(args, 1000L, canonicalHolder);
                case "PEXPIREAT" -> handleExpireAt(args, 1L, canonicalHolder);
                case "EXPIRETIME" -> handleExpireTime(args, false);
                case "PEXPIRETIME" -> handleExpireTime(args, true);
                case "PERSIST" -> handlePersist(args, canonicalHolder);

                // Lists
                case "LPUSH" -> handleLPush(args);
                case "RPUSH" -> handleRPush(args);
                case "LPOP" -> handleLPop(args);
                case "RPOP" -> handleRPop(args);
                case "LLEN" -> handleLLen(args);
                case "LRANGE" -> handleLRange(args);
                case "LINDEX" -> handleLIndex(args);
                case "LSET" -> handleLSet(args);
                case "LREM" -> handleLRem(args);
                case "LTRIM" -> handleLTrim(args);
                case "BLPOP" -> handleBlockingPop(args, true);
                case "BRPOP" -> handleBlockingPop(args, false);

                // Hashes
                case "HSET", "HMSET" -> handleHSet(args, cmd);
                case "HGET" -> handleHGet(args);
                case "HMGET" -> handleHMGet(args);
                case "HGETALL" -> handleHGetAll(args);
                case "HDEL" -> handleHDel(args);
                case "HEXISTS" -> handleHExists(args);
                case "HLEN" -> handleHLen(args);
                case "HKEYS" -> handleHKeys(args);
                case "HVALS" -> handleHVals(args);
                case "HINCRBY" -> handleHIncrBy(args);
                case "HINCRBYFLOAT" -> handleHIncrByFloat(args);

                // Sets
                case "SADD" -> handleSAdd(args);
                case "SREM" -> handleSRem(args);
                case "SMEMBERS" -> handleSMembers(args);
                case "SISMEMBER" -> handleSIsMember(args);
                case "SCARD" -> handleSCard(args);
                case "SINTER" -> handleSInter(args);
                case "SUNION" -> handleSUnion(args);
                case "SDIFF" -> handleSDiff(args);
                case "SPOP" -> handleSPop(args);
                case "SRANDMEMBER" -> handleSRandMember(args);

                // Sorted Sets
                case "ZADD" -> handleZAdd(args);
                case "ZREM" -> handleZRem(args);
                case "ZSCORE" -> handleZScore(args);
                case "ZRANK" -> handleZRank(args, false);
                case "ZREVRANK" -> handleZRank(args, true);
                case "ZRANGE" -> handleZRange(args);
                case "ZCARD" -> handleZCard(args);
                case "ZCOUNT" -> handleZCount(args);
                case "ZRANGEBYSCORE" -> handleZRangeByScore(args);
                case "ZINCRBY" -> handleZIncrBy(args);
                case "ZPOPMIN" -> handleZPop(args, true);
                case "ZPOPMAX" -> handleZPop(args, false);

                // Pub/Sub
                case "PUBLISH" -> handlePublish(args);

                // Persistence / Memory / Server / Security
                case "SAVE" -> handleSave();
                case "BGSAVE" -> handleBgSave();
                case "BGREWRITEAOF" -> handleBgRewriteAof();
                case "LASTSAVE" -> RespValue.integer(snapshotEngine.getLastSaveEpochSeconds());
                case "MEMORY" -> handleMemory(args);
                case "INFO" -> handleInfo(args);
                case "WAIT" -> handleWait(args);
                case "CONFIG" -> handleConfig(args);
                case "SLOWLOG" -> handleSlowLog(args);
                case "ACL" -> handleAcl(session, args);

                default -> RespValue.error("ERR unknown command '" + cmd.toLowerCase(Locale.ROOT) + "'");
            };

            List<String> canonical = null;
            CommandMetadata.Meta meta = CommandMetadata.get(cmd);
            if (meta != null && meta.write() && response.getType() != RespType.ERROR) {
                if (canonicalHolder[0] != null) {
                    canonical = canonicalHolder[0];
                } else if (shouldPersistDefault(cmd, response)) {
                    canonical = args;
                }
            }
            return new ExecOutcome(response, canonical);
        } catch (RedisException e) {
            return new ExecOutcome(RespValue.error(e.getMessage()), null);
        } catch (NumberFormatException e) {
            return new ExecOutcome(RespValue.error("ERR value is not an integer or out of range"), null);
        } catch (IllegalArgumentException e) {
            String msg = e.getMessage();
            return new ExecOutcome(RespValue.error(msg != null && msg.startsWith("ERR ") ? msg : "ERR " + msg), null);
        } catch (Exception e) {
            return new ExecOutcome(RespValue.error("ERR " + e.getMessage()), null);
        }
    }

    private static boolean shouldPersistDefault(String cmd, RespValue response) {
        if ("SET".equals(cmd) || "EXPIRE".equals(cmd) || "PEXPIRE".equals(cmd)
                || "EXPIREAT".equals(cmd) || "PEXPIREAT".equals(cmd)
                || "GETEX".equals(cmd) || "PERSIST".equals(cmd)) {
            return false; // handled strictly via canonicalHolder
        }
        if ("RENAMENX".equals(cmd) || "SETNX".equals(cmd) || "DEL".equals(cmd)
                || "HDEL".equals(cmd) || "SREM".equals(cmd) || "ZREM".equals(cmd) || "LREM".equals(cmd)) {
            return response.getType() == RespType.INTEGER && response.asInteger() > 0;
        }
        return !response.isNull();
    }

    // ==================== Connection / Auth ====================

    private RespValue handlePing(ClientSession session, List<String> args) {
        if (session != null && session.isInPubSubMode()) {
            String message = args.size() >= 2 ? args.get(1) : "";
            return RespValue.array(RespValue.bulkString("pong"), RespValue.bulkString(message));
        }
        return args.size() >= 2 ? RespValue.bulkString(args.get(1)) : RespValue.PONG;
    }

    private RespValue handleEcho(List<String> args) {
        if (args.size() != 2) return wrongArity("echo");
        return RespValue.bulkString(args.get(1));
    }

    private RespValue handleAuth(ClientSession session, List<String> args) {
        if (args.size() != 2 && args.size() != 3) return wrongArity("auth");
        String user = args.size() == 3 ? args.get(1) : "default";
        String pass = args.size() == 3 ? args.get(2) : args.get(1);
        if (aclManager.authenticate(user, pass, session.getRemoteAddress())) {
            session.setUsername(user);
            session.setAuthenticated(true);
            return RespValue.OK;
        }
        metrics.onAuthFailure();
        return RespValue.error("WRONGPASS invalid username-password pair or user is disabled.");
    }

    private RespValue handleCommandInfo(List<String> args) {
        if (args.size() >= 2 && "COUNT".equalsIgnoreCase(args.get(1))) {
            return RespValue.integer(CommandMetadata.all().size());
        }
        return RespValue.EMPTY_ARRAY;
    }

    private RespValue handleClient(ClientSession session, List<String> args) {
        if (args.size() < 2) return wrongArity("client");
        String sub = args.get(1).toUpperCase(Locale.ROOT);
        return switch (sub) {
            case "LIST" -> RespValue.bulkString(clientRegistry.formatClientList());
            case "INFO" -> RespValue.bulkString(session.formatInfoLine() + "\n");
            case "ID" -> RespValue.integer(session.getId());
            case "GETNAME" -> RespValue.bulkString(session.getName().isEmpty() ? null : session.getName());
            case "SETNAME" -> {
                if (args.size() != 3) yield wrongArity("client setname");
                session.setName(args.get(2));
                yield RespValue.OK;
            }
            default -> RespValue.error("ERR unknown subcommand '" + sub.toLowerCase(Locale.ROOT) + "'");
        };
    }

    // ==================== Strings ====================

    private RespValue handleSet(List<String> args, List<String>[] canonicalHolder) {
        if (args.size() < 3) return wrongArity("set");
        String key = args.get(1);
        String value = args.get(2);
        long expiresAt = StoredEntry.NO_EXPIRY;
        boolean keepTtl = false, nx = false, xx = false, getOld = false;
        long now = store.currentTimeMillis();

        for (int i = 3; i < args.size(); i++) {
            String opt = args.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "PX" -> {
                    if (i + 1 >= args.size()) return RespValue.error("ERR syntax error");
                    long ttl = Long.parseLong(args.get(++i));
                    if (ttl <= 0) return RespValue.error("ERR invalid expire time in 'set' command");
                    try {
                        expiresAt = Math.addExact(now, ttl);
                    } catch (ArithmeticException e) {
                        return RespValue.error("ERR invalid expire time in 'set' command");
                    }
                }
                case "EX" -> {
                    if (i + 1 >= args.size()) return RespValue.error("ERR syntax error");
                    long ttl = Long.parseLong(args.get(++i));
                    if (ttl <= 0) return RespValue.error("ERR invalid expire time in 'set' command");
                    try {
                        expiresAt = Math.addExact(now, Math.multiplyExact(ttl, 1000L));
                    } catch (ArithmeticException e) {
                        return RespValue.error("ERR invalid expire time in 'set' command");
                    }
                }
                case "PXAT" -> {
                    if (i + 1 >= args.size()) return RespValue.error("ERR syntax error");
                    expiresAt = Long.parseLong(args.get(++i));
                }
                case "EXAT" -> {
                    if (i + 1 >= args.size()) return RespValue.error("ERR syntax error");
                    try {
                        expiresAt = Math.multiplyExact(Long.parseLong(args.get(++i)), 1000L);
                    } catch (ArithmeticException e) {
                        return RespValue.error("ERR invalid expire time in 'set' command");
                    }
                }
                case "KEEPTTL" -> keepTtl = true;
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "GET" -> getOld = true;
                default -> { return RespValue.error("ERR syntax error"); }
            }
        }
        if (nx && xx) return RespValue.error("ERR syntax error");
        InMemoryStore.SetResult res = store.setWithOptions(key, value, expiresAt, keepTtl, nx, xx, getOld);
        if (res.applied()) {
            // Persist absolute PXAT timestamp (never relative EX/PX) so offline time elapses correctly
            if (res.finalExpiresAtMillis() == StoredEntry.NO_EXPIRY) {
                canonicalHolder[0] = List.of("SET", key, value);
            } else {
                canonicalHolder[0] = List.of("SET", key, value, "PXAT", Long.toString(res.finalExpiresAtMillis()));
            }
        }
        if (getOld) return RespValue.bulkString(res.oldValue());
        return res.applied() ? RespValue.OK : RespValue.NULL_BULK;
    }

    private RespValue handleSetNx(List<String> args) {
        if (args.size() != 3) return wrongArity("setnx");
        var res = store.setWithOptions(args.get(1), args.get(2), StoredEntry.NO_EXPIRY, false, true, false, false);
        return RespValue.integer(res.applied() ? 1 : 0);
    }

    private RespValue handleGet(List<String> args) {
        if (args.size() != 2) return wrongArity("get");
        return RespValue.bulkString(store.get(args.get(1)));
    }

    private RespValue handleMGet(List<String> args) {
        if (args.size() < 2) return wrongArity("mget");
        return RespValue.array(store.mget(args.subList(1, args.size())).stream()
                .map(RespValue::bulkString).toList());
    }

    private RespValue handleMSet(List<String> args) {
        if (args.size() < 3 || args.size() % 2 == 0) return wrongArity("mset");
        store.mset(args.subList(1, args.size()));
        return RespValue.OK;
    }

    private RespValue handleGetSet(List<String> args) {
        if (args.size() != 3) return wrongArity("getset");
        var res = store.setWithOptions(args.get(1), args.get(2), StoredEntry.NO_EXPIRY, false, false, false, true);
        return RespValue.bulkString(res.oldValue());
    }

    private RespValue handleGetDel(List<String> args) {
        if (args.size() != 2) return wrongArity("getdel");
        return RespValue.bulkString(store.getDel(args.get(1)));
    }

    private RespValue handleGetEx(List<String> args, List<String>[] canonicalHolder) {
        if (args.size() < 2) return wrongArity("getex");
        String key = args.get(1);
        boolean update = false;
        boolean persist = false;
        long exp = StoredEntry.NO_EXPIRY;
        long now = store.currentTimeMillis();
        if (args.size() > 2) {
            String opt = args.get(2).toUpperCase(Locale.ROOT);
            update = true;
            try {
                switch (opt) {
                    case "PERSIST" -> { persist = true; exp = StoredEntry.NO_EXPIRY; }
                    case "EX" -> {
                        if (args.size() != 4) return RespValue.error("ERR syntax error");
                        long ttl = Long.parseLong(args.get(3));
                        exp = ttl <= 0 ? now : Math.addExact(now, Math.multiplyExact(ttl, 1000L));
                    }
                    case "PX" -> {
                        if (args.size() != 4) return RespValue.error("ERR syntax error");
                        long ttl = Long.parseLong(args.get(3));
                        exp = ttl <= 0 ? now : Math.addExact(now, ttl);
                    }
                    case "EXAT" -> {
                        if (args.size() != 4) return RespValue.error("ERR syntax error");
                        exp = Math.multiplyExact(Long.parseLong(args.get(3)), 1000L);
                    }
                    case "PXAT" -> {
                        if (args.size() != 4) return RespValue.error("ERR syntax error");
                        exp = Long.parseLong(args.get(3));
                    }
                    default -> { return RespValue.error("ERR syntax error"); }
                }
            } catch (ArithmeticException e) {
                return RespValue.error("ERR invalid expire time in 'getex' command");
            }
        }
        String val = store.getEx(key, update, exp);
        if (val != null && update) {
            if (persist) canonicalHolder[0] = List.of("PERSIST", key);
            else if (exp <= now) canonicalHolder[0] = List.of("DEL", key);
            else canonicalHolder[0] = List.of("PEXPIREAT", key, Long.toString(exp));
        }
        return RespValue.bulkString(val);
    }

    private RespValue handleAppend(List<String> args) {
        if (args.size() != 3) return wrongArity("append");
        return RespValue.integer(store.append(args.get(1), args.get(2)));
    }

    private RespValue handleStrLen(List<String> args) {
        if (args.size() != 2) return wrongArity("strlen");
        return RespValue.integer(store.strlen(args.get(1)));
    }

    private RespValue handleGetRange(List<String> args) {
        if (args.size() != 4) return wrongArity("getrange");
        return RespValue.bulkString(store.getRange(args.get(1),
                Integer.parseInt(args.get(2)), Integer.parseInt(args.get(3))));
    }

    private RespValue handleSetRange(List<String> args) {
        if (args.size() != 4) return wrongArity("setrange");
        return RespValue.integer(store.setRange(args.get(1), Integer.parseInt(args.get(2)), args.get(3)));
    }

    private RespValue handleIncr(List<String> args) {
        if (args.size() != 2) return wrongArity("incr");
        return RespValue.integer(store.incr(args.get(1)));
    }

    private RespValue handleIncrBy(List<String> args) {
        if (args.size() != 3) return wrongArity("incrby");
        return RespValue.integer(store.incrBy(args.get(1), Long.parseLong(args.get(2))));
    }

    private RespValue handleIncrByFloat(List<String> args) {
        if (args.size() != 3) return wrongArity("incrbyfloat");
        double val = store.incrByFloat(args.get(1), Double.parseDouble(args.get(2)));
        return RespValue.bulkString(InMemoryStore.formatDouble(val));
    }

    private RespValue handleDecr(List<String> args) {
        if (args.size() != 2) return wrongArity("decr");
        return RespValue.integer(store.incrBy(args.get(1), -1L));
    }

    private RespValue handleDecrBy(List<String> args) {
        if (args.size() != 3) return wrongArity("decrby");
        return RespValue.integer(store.incrBy(args.get(1), -Long.parseLong(args.get(2))));
    }

    // ==================== Keys & Expiration ====================

    private RespValue handleDel(List<String> args) {
        if (args.size() < 2) return wrongArity("del");
        return RespValue.integer(store.delete(args.subList(1, args.size())));
    }

    private RespValue handleExists(List<String> args) {
        if (args.size() < 2) return wrongArity("exists");
        return RespValue.integer(store.exists(args.subList(1, args.size())));
    }

    private RespValue handleType(List<String> args) {
        if (args.size() != 2) return wrongArity("type");
        return RespValue.simpleString(store.type(args.get(1)));
    }

    private RespValue handleKeys(List<String> args) {
        if (args.size() != 2) return wrongArity("keys");
        return RespValue.array(store.keys(args.get(1)).stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleScan(List<String> args) {
        if (args.size() < 2) return wrongArity("scan");
        int cursor = Integer.parseInt(args.get(1));
        String pattern = "*";
        int count = 10;
        for (int i = 2; i < args.size(); i++) {
            String opt = args.get(i).toUpperCase(Locale.ROOT);
            if ("MATCH".equals(opt) && i + 1 < args.size()) {
                pattern = args.get(++i);
            } else if ("COUNT".equals(opt) && i + 1 < args.size()) {
                count = Integer.parseInt(args.get(++i));
            } else {
                return RespValue.error("ERR syntax error");
            }
        }
        InMemoryStore.ScanResult res = store.scan(cursor, pattern, count);
        return RespValue.array(
                RespValue.bulkString(Integer.toString(res.nextCursor())),
                RespValue.array(res.keys().stream().map(RespValue::bulkString).toList())
        );
    }

    private RespValue handleRename(List<String> args) {
        if (args.size() != 3) return wrongArity("rename");
        store.rename(args.get(1), args.get(2));
        return RespValue.OK;
    }

    private RespValue handleRenameNx(List<String> args) {
        if (args.size() != 3) return wrongArity("renamenx");
        return RespValue.integer(store.renameNx(args.get(1), args.get(2)) ? 1 : 0);
    }

    private RespValue handleTtl(List<String> args) {
        if (args.size() != 2) return wrongArity("ttl");
        return RespValue.integer(store.ttl(args.get(1)));
    }

    private RespValue handlePttl(List<String> args) {
        if (args.size() != 2) return wrongArity("pttl");
        return RespValue.integer(store.pttl(args.get(1)));
    }

    private RespValue handleExpire(List<String> args, long multiplier, List<String>[] canonicalHolder) {
        if (args.size() != 3) return wrongArity(args.get(0).toLowerCase(Locale.ROOT));
        long now = store.currentTimeMillis();
        long raw = Long.parseLong(args.get(2));
        long absExpiry;
        try {
            if (raw <= 0) {
                absExpiry = now;
            } else {
                long ttlMillis = Math.multiplyExact(raw, multiplier);
                absExpiry = Math.addExact(now, ttlMillis);
            }
        } catch (ArithmeticException e) {
            return RespValue.error("ERR invalid expire time in '" + args.get(0).toLowerCase(Locale.ROOT) + "' command");
        }
        boolean updated = store.expireAt(args.get(1), absExpiry);
        if (updated) {
            canonicalHolder[0] = absExpiry <= now
                    ? List.of("DEL", args.get(1))
                    : List.of("PEXPIREAT", args.get(1), Long.toString(absExpiry));
        }
        return RespValue.integer(updated ? 1 : 0);
    }

    private RespValue handleExpireAt(List<String> args, long multiplier, List<String>[] canonicalHolder) {
        if (args.size() != 3) return wrongArity(args.get(0).toLowerCase(Locale.ROOT));
        long now = store.currentTimeMillis();
        long absExpiry;
        try {
            absExpiry = Math.multiplyExact(Long.parseLong(args.get(2)), multiplier);
        } catch (ArithmeticException e) {
            return RespValue.error("ERR invalid expire time in '" + args.get(0).toLowerCase(Locale.ROOT) + "' command");
        }
        boolean updated = store.expireAt(args.get(1), absExpiry);
        if (updated) {
            canonicalHolder[0] = absExpiry <= now
                    ? List.of("DEL", args.get(1))
                    : List.of("PEXPIREAT", args.get(1), Long.toString(absExpiry));
        }
        return RespValue.integer(updated ? 1 : 0);
    }

    private RespValue handleExpireTime(List<String> args, boolean millis) {
        if (args.size() != 2) return wrongArity(args.get(0).toLowerCase(Locale.ROOT));
        return RespValue.integer(millis ? store.pexpireTime(args.get(1)) : store.expireTime(args.get(1)));
    }

    private RespValue handlePersist(List<String> args, List<String>[] canonicalHolder) {
        if (args.size() != 2) return wrongArity("persist");
        boolean updated = store.persist(args.get(1));
        if (updated) {
            canonicalHolder[0] = List.of("PERSIST", args.get(1));
        }
        return RespValue.integer(updated ? 1 : 0);
    }

    // ==================== Lists ====================

    private RespValue handleLPush(List<String> args) {
        if (args.size() < 3) return wrongArity("lpush");
        return RespValue.integer(store.lpush(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleRPush(List<String> args) {
        if (args.size() < 3) return wrongArity("rpush");
        return RespValue.integer(store.rpush(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleLPop(List<String> args) {
        if (args.size() < 2 || args.size() > 3) return wrongArity("lpop");
        boolean withCount = args.size() == 3;
        List<String> popped = store.lpop(args.get(1), withCount ? Integer.parseInt(args.get(2)) : 1);
        if (popped == null || popped.isEmpty()) return RespValue.NULL_BULK;
        return withCount ? RespValue.array(popped.stream().map(RespValue::bulkString).toList())
                : RespValue.bulkString(popped.get(0));
    }

    private RespValue handleRPop(List<String> args) {
        if (args.size() < 2 || args.size() > 3) return wrongArity("rpop");
        boolean withCount = args.size() == 3;
        List<String> popped = store.rpop(args.get(1), withCount ? Integer.parseInt(args.get(2)) : 1);
        if (popped == null || popped.isEmpty()) return RespValue.NULL_BULK;
        return withCount ? RespValue.array(popped.stream().map(RespValue::bulkString).toList())
                : RespValue.bulkString(popped.get(0));
    }

    private RespValue handleLLen(List<String> args) {
        if (args.size() != 2) return wrongArity("llen");
        return RespValue.integer(store.llen(args.get(1)));
    }

    private RespValue handleLRange(List<String> args) {
        if (args.size() != 4) return wrongArity("lrange");
        return RespValue.array(store.lrange(args.get(1),
                Integer.parseInt(args.get(2)), Integer.parseInt(args.get(3))).stream()
                .map(RespValue::bulkString).toList());
    }

    private RespValue handleLIndex(List<String> args) {
        if (args.size() != 3) return wrongArity("lindex");
        return RespValue.bulkString(store.lindex(args.get(1), Integer.parseInt(args.get(2))));
    }

    private RespValue handleLSet(List<String> args) {
        if (args.size() != 4) return wrongArity("lset");
        store.lset(args.get(1), Integer.parseInt(args.get(2)), args.get(3));
        return RespValue.OK;
    }

    private RespValue handleLRem(List<String> args) {
        if (args.size() != 4) return wrongArity("lrem");
        return RespValue.integer(store.lrem(args.get(1), Integer.parseInt(args.get(2)), args.get(3)));
    }

    private RespValue handleLTrim(List<String> args) {
        if (args.size() != 4) return wrongArity("ltrim");
        store.ltrim(args.get(1), Integer.parseInt(args.get(2)), Integer.parseInt(args.get(3)));
        return RespValue.OK;
    }

    private RespValue handleBlockingPop(List<String> args, boolean fromLeft) throws InterruptedException {
        if (args.size() != 3) return wrongArity(fromLeft ? "blpop" : "brpop");
        double timeout = Double.parseDouble(args.get(2));
        InMemoryStore.ListPopResult result = fromLeft
                ? store.blpop(args.get(1), timeout)
                : store.brpop(args.get(1), timeout);
        if (result == null) return RespValue.NULL_ARRAY;
        return RespValue.array(RespValue.bulkString(result.key()), RespValue.bulkString(result.value()));
    }

    // ==================== Hashes ====================

    private RespValue handleHSet(List<String> args, String cmd) {
        if (args.size() < 4 || args.size() % 2 != 0) return wrongArity(cmd.toLowerCase(Locale.ROOT));
        Map<String, String> fv = new LinkedHashMap<>();
        for (int i = 2; i < args.size(); i += 2) {
            fv.put(args.get(i), args.get(i + 1));
        }
        int added = store.hset(args.get(1), fv);
        return "HMSET".equals(cmd) ? RespValue.OK : RespValue.integer(added);
    }

    private RespValue handleHGet(List<String> args) {
        if (args.size() != 3) return wrongArity("hget");
        return RespValue.bulkString(store.hget(args.get(1), args.get(2)));
    }

    private RespValue handleHMGet(List<String> args) {
        if (args.size() < 3) return wrongArity("hmget");
        return RespValue.array(store.hmget(args.get(1), args.subList(2, args.size())).stream()
                .map(RespValue::bulkString).toList());
    }

    private RespValue handleHGetAll(List<String> args) {
        if (args.size() != 2) return wrongArity("hgetall");
        return RespValue.array(store.hgetAll(args.get(1)).stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleHDel(List<String> args) {
        if (args.size() < 3) return wrongArity("hdel");
        return RespValue.integer(store.hdel(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleHExists(List<String> args) {
        if (args.size() != 3) return wrongArity("hexists");
        return RespValue.integer(store.hexists(args.get(1), args.get(2)) ? 1 : 0);
    }

    private RespValue handleHLen(List<String> args) {
        if (args.size() != 2) return wrongArity("hlen");
        return RespValue.integer(store.hlen(args.get(1)));
    }

    private RespValue handleHKeys(List<String> args) {
        if (args.size() != 2) return wrongArity("hkeys");
        return RespValue.array(store.hkeys(args.get(1)).stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleHVals(List<String> args) {
        if (args.size() != 2) return wrongArity("hvals");
        return RespValue.array(store.hvals(args.get(1)).stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleHIncrBy(List<String> args) {
        if (args.size() != 4) return wrongArity("hincrby");
        return RespValue.integer(store.hincrBy(args.get(1), args.get(2), Long.parseLong(args.get(3))));
    }

    private RespValue handleHIncrByFloat(List<String> args) {
        if (args.size() != 4) return wrongArity("hincrbyfloat");
        double val = store.hincrByFloat(args.get(1), args.get(2), Double.parseDouble(args.get(3)));
        return RespValue.bulkString(InMemoryStore.formatDouble(val));
    }

    // ==================== Sets ====================

    private RespValue handleSAdd(List<String> args) {
        if (args.size() < 3) return wrongArity("sadd");
        return RespValue.integer(store.sadd(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleSRem(List<String> args) {
        if (args.size() < 3) return wrongArity("srem");
        return RespValue.integer(store.srem(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleSMembers(List<String> args) {
        if (args.size() != 2) return wrongArity("smembers");
        return RespValue.array(store.smembers(args.get(1)).stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleSIsMember(List<String> args) {
        if (args.size() != 3) return wrongArity("sismember");
        return RespValue.integer(store.sismember(args.get(1), args.get(2)) ? 1 : 0);
    }

    private RespValue handleSCard(List<String> args) {
        if (args.size() != 2) return wrongArity("scard");
        return RespValue.integer(store.scard(args.get(1)));
    }

    private RespValue handleSInter(List<String> args) {
        if (args.size() < 2) return wrongArity("sinter");
        return RespValue.array(store.sinter(args.subList(1, args.size())).stream()
                .map(RespValue::bulkString).toList());
    }

    private RespValue handleSUnion(List<String> args) {
        if (args.size() < 2) return wrongArity("sunion");
        return RespValue.array(store.sunion(args.subList(1, args.size())).stream()
                .map(RespValue::bulkString).toList());
    }

    private RespValue handleSDiff(List<String> args) {
        if (args.size() < 2) return wrongArity("sdiff");
        return RespValue.array(store.sdiff(args.subList(1, args.size())).stream()
                .map(RespValue::bulkString).toList());
    }

    private RespValue handleSPop(List<String> args) {
        if (args.size() < 2 || args.size() > 3) return wrongArity("spop");
        boolean withCount = args.size() == 3;
        List<String> popped = store.spop(args.get(1), withCount ? Integer.parseInt(args.get(2)) : 1);
        if (!withCount) return popped.isEmpty() ? RespValue.NULL_BULK : RespValue.bulkString(popped.get(0));
        return RespValue.array(popped.stream().map(RespValue::bulkString).toList());
    }

    private RespValue handleSRandMember(List<String> args) {
        if (args.size() < 2 || args.size() > 3) return wrongArity("srandmember");
        boolean withCount = args.size() == 3;
        List<String> picked = store.srandMember(args.get(1), withCount ? Integer.parseInt(args.get(2)) : 1);
        if (!withCount) return picked.isEmpty() ? RespValue.NULL_BULK : RespValue.bulkString(picked.get(0));
        return RespValue.array(picked.stream().map(RespValue::bulkString).toList());
    }

    // ==================== Sorted Sets ====================

    private RespValue handleZAdd(List<String> args) {
        if (args.size() < 4 || args.size() % 2 != 0) return wrongArity("zadd");
        List<SortedSet.Entry> entries = new ArrayList<>();
        for (int i = 2; i < args.size(); i += 2) {
            entries.add(new SortedSet.Entry(args.get(i + 1), Double.parseDouble(args.get(i))));
        }
        return RespValue.integer(store.zadd(args.get(1), entries));
    }

    private RespValue handleZRem(List<String> args) {
        if (args.size() < 3) return wrongArity("zrem");
        return RespValue.integer(store.zrem(args.get(1), args.subList(2, args.size())));
    }

    private RespValue handleZScore(List<String> args) {
        if (args.size() != 3) return wrongArity("zscore");
        Double s = store.zscore(args.get(1), args.get(2));
        return s == null ? RespValue.NULL_BULK : RespValue.bulkString(InMemoryStore.formatDouble(s));
    }

    private RespValue handleZRank(List<String> args, boolean rev) {
        if (args.size() != 3) return wrongArity(rev ? "zrevrank" : "zrank");
        Integer r = rev ? store.zrevRank(args.get(1), args.get(2)) : store.zrank(args.get(1), args.get(2));
        return r == null ? RespValue.NULL_BULK : RespValue.integer(r);
    }

    private RespValue handleZRange(List<String> args) {
        if (args.size() < 4) return wrongArity("zrange");
        int start = Integer.parseInt(args.get(2));
        int stop = Integer.parseInt(args.get(3));
        boolean withScores = args.size() >= 5 && "WITHSCORES".equalsIgnoreCase(args.get(4));
        return formatZEntries(store.zrange(args.get(1), start, stop), withScores);
    }

    private RespValue handleZCard(List<String> args) {
        if (args.size() != 2) return wrongArity("zcard");
        return RespValue.integer(store.zcard(args.get(1)));
    }

    private RespValue handleZCount(List<String> args) {
        if (args.size() != 4) return wrongArity("zcount");
        ScoreBound min = parseScoreBound(args.get(2));
        ScoreBound max = parseScoreBound(args.get(3));
        return RespValue.integer(store.zcount(args.get(1), min.val, min.inclusive, max.val, max.inclusive));
    }

    private RespValue handleZRangeByScore(List<String> args) {
        if (args.size() < 4) return wrongArity("zrangebyscore");
        ScoreBound min = parseScoreBound(args.get(2));
        ScoreBound max = parseScoreBound(args.get(3));
        boolean withScores = args.size() >= 5 && "WITHSCORES".equalsIgnoreCase(args.get(4));
        return formatZEntries(store.zrangeByScore(args.get(1), min.val, min.inclusive, max.val, max.inclusive), withScores);
    }

    private RespValue handleZIncrBy(List<String> args) {
        if (args.size() != 4) return wrongArity("zincrby");
        double val = store.zincrBy(args.get(1), Double.parseDouble(args.get(2)), args.get(3));
        return RespValue.bulkString(InMemoryStore.formatDouble(val));
    }

    private RespValue handleZPop(List<String> args, boolean min) {
        if (args.size() < 2 || args.size() > 3) return wrongArity(min ? "zpopmin" : "zpopmax");
        int count = args.size() == 3 ? Integer.parseInt(args.get(2)) : 1;
        List<SortedSet.Entry> popped = min ? store.zpopMin(args.get(1), count) : store.zpopMax(args.get(1), count);
        return formatZEntries(popped, true);
    }

    private static RespValue formatZEntries(List<SortedSet.Entry> entries, boolean withScores) {
        List<RespValue> out = new ArrayList<>(withScores ? entries.size() * 2 : entries.size());
        for (SortedSet.Entry e : entries) {
            out.add(RespValue.bulkString(e.member()));
            if (withScores) {
                out.add(RespValue.bulkString(InMemoryStore.formatDouble(e.score())));
            }
        }
        return RespValue.array(out);
    }

    private static ScoreBound parseScoreBound(String raw) {
        boolean inclusive = true;
        String s = raw.trim();
        if (s.startsWith("(")) {
            inclusive = false;
            s = s.substring(1);
        }
        if ("-inf".equalsIgnoreCase(s)) return new ScoreBound(Double.NEGATIVE_INFINITY, inclusive);
        if ("+inf".equalsIgnoreCase(s) || "inf".equalsIgnoreCase(s)) return new ScoreBound(Double.POSITIVE_INFINITY, inclusive);
        return new ScoreBound(Double.parseDouble(s), inclusive);
    }

    private record ScoreBound(double val, boolean inclusive) {}

    // ==================== Pub/Sub ====================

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
        if (args.size() != 3) return wrongArity("publish");
        return RespValue.integer(pubSubBroker.publish(args.get(1), args.get(2)));
    }

    // ==================== Persistence / Memory / Monitoring / ACL ====================

    private RespValue handleSave() throws IOException {
        snapshotEngine.saveToFile(store, config.getSnapshotPath());
        return RespValue.OK;
    }

    private RespValue handleBgSave() {
        if (snapshotEngine.saveInBackground(store, config.getSnapshotPath())) {
            return RespValue.simpleString("Background saving started");
        }
        return RespValue.error("ERR Background save already in progress");
    }

    private RespValue handleBgRewriteAof() {
        if (!aofEngine.isEnabled()) {
            return RespValue.error("ERR AOF persistence is not enabled");
        }
        if (aofEngine.rewriteInBackground(store)) {
            return RespValue.simpleString("Background append only file rewriting started");
        }
        return RespValue.error("ERR Background append only file rewriting already in progress");
    }

    private RespValue handleMemory(List<String> args) {
        if (args.size() < 2) return wrongArity("memory");
        String sub = args.get(1).toUpperCase(Locale.ROOT);
        return switch (sub) {
            case "USAGE" -> {
                if (args.size() < 3) yield wrongArity("memory usage");
                Long bytes = store.memoryUsage(args.get(2));
                yield bytes == null ? RespValue.NULL_BULK : RespValue.integer(bytes);
            }
            case "STATS" -> {
                Runtime rt = Runtime.getRuntime();
                long jvmUsed = rt.totalMemory() - rt.freeMemory();
                yield RespValue.array(
                        RespValue.bulkString("logical.used.bytes"), RespValue.integer(store.getUsedMemoryBytes()),
                        RespValue.bulkString("logical.peak.bytes"), RespValue.integer(store.getPeakMemoryBytes()),
                        RespValue.bulkString("maxmemory.bytes"), RespValue.integer(config.getMaxMemoryBytes()),
                        RespValue.bulkString("keys.count"), RespValue.integer(store.dbSize()),
                        RespValue.bulkString("jvm.heap.used.bytes"), RespValue.integer(jvmUsed),
                        RespValue.bulkString("jvm.heap.total.bytes"), RespValue.integer(rt.totalMemory()),
                        RespValue.bulkString("jvm.heap.max.bytes"), RespValue.integer(rt.maxMemory())
                );
            }
            default -> RespValue.error("ERR unknown MEMORY subcommand '" + sub.toLowerCase(Locale.ROOT) + "'");
        };
    }

    private RespValue handleInfo(List<String> args) {
        String section = args.size() >= 2 ? args.get(1).toLowerCase(Locale.ROOT) : "default";
        StringBuilder sb = new StringBuilder();
        if ("default".equals(section) || "all".equals(section) || "server".equals(section)) {
            sb.append("# Server\r\n");
            sb.append("redis_version:7.0.0-java-compat\r\n");
            sb.append("engine:redis-in-java\r\n");
            sb.append("java_version:").append(System.getProperty("java.version")).append("\r\n");
            sb.append("tcp_port:").append(config.getPort()).append("\r\n");
            sb.append("uptime_in_seconds:").append(metrics.getUptimeSeconds()).append("\r\n");
        }
        if ("default".equals(section) || "all".equals(section) || "clients".equals(section)) {
            sb.append("# Clients\r\n");
            sb.append("connected_clients:").append(metrics.getConnectedClients()).append("\r\n");
            sb.append("maxclients:").append(config.getMaxClients()).append("\r\n");
        }
        if ("default".equals(section) || "all".equals(section) || "memory".equals(section)) {
            Runtime rt = Runtime.getRuntime();
            sb.append("# Memory\r\n");
            sb.append("used_memory:").append(store.getUsedMemoryBytes()).append("\r\n");
            sb.append("used_memory_peak:").append(store.getPeakMemoryBytes()).append("\r\n");
            sb.append("maxmemory:").append(config.getMaxMemoryBytes()).append("\r\n");
            sb.append("maxmemory_policy:").append(config.getEvictionPolicy().getRedisName()).append("\r\n");
            sb.append("jvm_heap_used:").append(rt.totalMemory() - rt.freeMemory()).append("\r\n");
            sb.append("jvm_heap_max:").append(rt.maxMemory()).append("\r\n");
        }
        if ("default".equals(section) || "all".equals(section) || "persistence".equals(section)) {
            sb.append("# Persistence\r\n");
            sb.append("rdb_bgsave_in_progress:").append(snapshotEngine.isBgSaveInProgress() ? 1 : 0).append("\r\n");
            sb.append("rdb_last_save_time:").append(snapshotEngine.getLastSaveEpochSeconds()).append("\r\n");
            sb.append("rdb_last_bgsave_status:").append(snapshotEngine.getLastSaveStatus()).append("\r\n");
            sb.append("aof_enabled:").append(aofEngine.isEnabled() ? 1 : 0).append("\r\n");
            sb.append("aof_rewrite_in_progress:").append(aofEngine.isRewriteInProgress() ? 1 : 0).append("\r\n");
            sb.append("aof_current_size:").append(aofEngine.getCurrentSizeBytes()).append("\r\n");
            sb.append("aof_last_write_status:").append(aofEngine.getLastWriteStatus()).append("\r\n");
            sb.append("aof_last_bgrewrite_status:").append(aofEngine.getLastRewriteStatus()).append("\r\n");
            sb.append("aof_write_disabled:").append(aofEngine.isWriteDisabled() ? 1 : 0).append("\r\n");
            if (!aofEngine.getLastError().isEmpty()) {
                sb.append("aof_last_error:").append(aofEngine.getLastError()).append("\r\n");
            }
        }
        if ("default".equals(section) || "all".equals(section) || "stats".equals(section)) {
            sb.append("# Stats\r\n");
            sb.append("total_connections_received:").append(metrics.getTotalConnectionsReceived()).append("\r\n");
            sb.append("rejected_connections:").append(metrics.getRejectedConnections()).append("\r\n");
            sb.append("total_commands_processed:").append(metrics.getTotalCommandsProcessed()).append("\r\n");
            sb.append("keyspace_hits:").append(metrics.getKeyspaceHits()).append("\r\n");
            sb.append("keyspace_misses:").append(metrics.getKeyspaceMisses()).append("\r\n");
            sb.append("expired_keys:").append(metrics.getExpiredKeys()).append("\r\n");
            sb.append("evicted_keys:").append(metrics.getEvictedKeys()).append("\r\n");
            sb.append("auth_failures:").append(metrics.getAuthFailures()).append("\r\n");
        }
        if ("default".equals(section) || "all".equals(section) || "replication".equals(section)) {
            sb.append(replicationManager.buildInfoReplicationSection());
        }
        if ("default".equals(section) || "all".equals(section) || "keyspace".equals(section)) {
            int keys = store.dbSize();
            sb.append("# Keyspace\r\n");
            if (keys > 0) {
                sb.append("db0:keys=").append(keys)
                        .append(",expires=").append(store.countVolatileKeys()).append("\r\n");
            }
        }
        return RespValue.bulkString(sb.toString());
    }

    private RespValue handleConfig(List<String> args) {
        if (args.size() < 2) return wrongArity("config");
        String sub = args.get(1).toUpperCase(Locale.ROOT);
        if ("GET".equals(sub)) {
            if (args.size() != 3) return wrongArity("config get");
            Map<String, String> map = config.getConfigMap(args.get(2));
            List<RespValue> out = new ArrayList<>(map.size() * 2);
            map.forEach((k, v) -> {
                out.add(RespValue.bulkString(k));
                out.add(RespValue.bulkString(v));
            });
            return RespValue.array(out);
        }
        if ("SET".equals(sub)) {
            if (args.size() != 4) return wrongArity("config set");
            config.setRuntimeConfig(args.get(2), args.get(3));
            return RespValue.OK;
        }
        return RespValue.error("ERR unknown CONFIG subcommand '" + sub.toLowerCase(Locale.ROOT) + "'");
    }

    private RespValue handleSlowLog(List<String> args) {
        if (args.size() < 2) return wrongArity("slowlog");
        String sub = args.get(1).toUpperCase(Locale.ROOT);
        return switch (sub) {
            case "GET" -> {
                int count = args.size() >= 3 ? Integer.parseInt(args.get(2)) : 10;
                List<RespValue> out = new ArrayList<>();
                for (ServerMetrics.SlowLogEntry e : metrics.getSlowLogEntries(count)) {
                    out.add(RespValue.array(
                            RespValue.integer(e.id()),
                            RespValue.integer(e.timestampEpochSec()),
                            RespValue.integer(e.durationMicros()),
                            RespValue.bulkString(e.command())
                    ));
                }
                yield RespValue.array(out);
            }
            case "LEN" -> RespValue.integer(metrics.getSlowLogLength());
            case "RESET" -> { metrics.resetSlowLog(); yield RespValue.OK; }
            default -> RespValue.error("ERR unknown SLOWLOG subcommand");
        };
    }

    private RespValue handleAcl(ClientSession session, List<String> args) {
        if (args.size() < 2) return wrongArity("acl");
        String sub = args.get(1).toUpperCase(Locale.ROOT);
        return switch (sub) {
            case "WHOAMI" -> RespValue.bulkString(session.getUsername());
            case "LIST" -> RespValue.array(aclManager.listUsers().stream().map(RespValue::bulkString).toList());
            case "CAT" -> RespValue.array(aclManager.listCategories().stream().map(RespValue::bulkString).toList());
            case "SETUSER" -> {
                if (args.size() < 3) yield wrongArity("acl setuser");
                aclManager.setUser(args.get(2), args.subList(3, args.size()));
                yield RespValue.OK;
            }
            case "DELUSER" -> {
                if (args.size() < 3) yield wrongArity("acl deluser");
                yield RespValue.integer(aclManager.deleteUsers(args.subList(2, args.size())));
            }
            default -> RespValue.error("ERR unknown ACL subcommand '" + sub.toLowerCase(Locale.ROOT) + "'");
        };
    }

    private RespValue handleWait(List<String> args) {
        if (args.size() != 3) return wrongArity("wait");
        return RespValue.integer(replicationManager.waitForAcks(
                Integer.parseInt(args.get(1)), Long.parseLong(args.get(2))));
    }

    private RespValue handleReplConf(ClientSession session, List<String> args) {
        if (args.size() >= 3 && "ACK".equalsIgnoreCase(args.get(1))) {
            try {
                replicationManager.recordReplicaAck(session, Long.parseLong(args.get(2)));
            } catch (NumberFormatException ignored) {
            }
            return null;
        }
        return RespValue.OK;
    }

    private void handlePsync(ClientSession session, List<String> args) {
        String reqReplId = args.size() >= 2 ? args.get(1) : "?";
        long reqOffset = -1L;
        if (args.size() >= 3) {
            try {
                reqOffset = Long.parseLong(args.get(2));
            } catch (NumberFormatException ignored) {
            }
        }

        // Try partial resynchronization first when replica supplies matching replid + in-range offset
        byte[] missed = replicationManager.tryGetPartialResyncBytes(reqReplId, reqOffset);
        if (missed != null) {
            session.sendAsync(RespValue.simpleString("CONTINUE " + replicationManager.getReplicationId()));
            if (missed.length > 0) {
                session.sendRaw(missed);
            }
            session.markAsReplicaConnection();
            replicationManager.registerReplica(session, reqOffset);
            return;
        }

        // Full resynchronization with REAL snapshot of current store state
        byte[] snapshotBytes;
        long baseOffset;
        synchronized (store.getMutationLock()) {
            try {
                snapshotBytes = replicationManager.buildFullSyncSnapshot(store);
            } catch (IOException e) {
                session.sendAsync(RespValue.error("ERR failed to build snapshot for full resync: " + e.getMessage()));
                return;
            }
            baseOffset = replicationManager.getMasterOffset();
            session.sendAsync(RespValue.simpleString(
                    "FULLRESYNC " + replicationManager.getReplicationId() + " " + baseOffset));
            session.sendRaw(RespSerializer.serializeRdbPayload(snapshotBytes));
            session.markAsReplicaConnection();
            replicationManager.registerReplica(session, baseOffset);
        }
    }

    private static RespValue wrongArity(String cmd) {
        return RespValue.error("ERR wrong number of arguments for '" + cmd + "' command");
    }
}
