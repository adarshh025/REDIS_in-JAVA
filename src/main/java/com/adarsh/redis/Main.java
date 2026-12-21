package com.adarsh.redis;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.persistence.AofEngine;
import com.adarsh.redis.persistence.RecoveryManager;
import com.adarsh.redis.persistence.SnapshotEngine;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.security.AclManager;
import com.adarsh.redis.server.ClientRegistry;
import com.adarsh.redis.server.RedisServer;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.util.ServerLogger;

/**
 * Server entrypoint wiring all engine subsystems via constructor dependency injection.
 */
public class Main {

    private static final ServerLogger LOG = new ServerLogger("bootstrap");

    public static void main(String[] args) {
        ServerConfig config = ServerConfig.fromArgs(args);
        ServerLogger.setMinLevel(config.getLogLevel());

        ServerMetrics metrics = new ServerMetrics();
        ClientRegistry clientRegistry = new ClientRegistry();
        AclManager aclManager = new AclManager(config.getRequirePass());
        InMemoryStore store = new InMemoryStore(true, config, metrics);
        PubSubBroker pubSubBroker = new PubSubBroker();
        SnapshotEngine snapshotEngine = new SnapshotEngine();
        AofEngine aofEngine = new AofEngine(config);
        ReplicationManager replicationManager = new ReplicationManager(config, snapshotEngine);
        CommandDispatcher dispatcher = new CommandDispatcher(
                store, pubSubBroker, replicationManager,
                config, metrics, clientRegistry, aclManager, aofEngine, snapshotEngine);
        RedisServer server = new RedisServer(
                config, store, pubSubBroker, replicationManager, dispatcher,
                metrics, clientRegistry, aclManager, snapshotEngine);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Graceful shutdown initiated");
            server.close();
            aofEngine.close();
        }, "redis-shutdown"));

        try {
            if (!config.isReplica()) {
                RecoveryManager recovery = new RecoveryManager(config, snapshotEngine, aofEngine);
                recovery.recover(store, dispatcher::executeReplicatedCommand);
            }
            aofEngine.open();
            server.start();
        } catch (Exception e) {
            LOG.error("Redis server stopped with fatal error", e);
            aofEngine.close();
            server.close();
            System.exit(1);
        }
    }
}
