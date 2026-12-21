package com.adarsh.redis;

import com.adarsh.redis.command.CommandDispatcher;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.pubsub.PubSubBroker;
import com.adarsh.redis.replication.ReplicationManager;
import com.adarsh.redis.server.RedisServer;
import com.adarsh.redis.storage.InMemoryStore;

/**
 * Entry point for the Redis-in-Java server.
 *
 * <p>Author: Adarsh Aher (https://github.com/adarshh025)
 */
public class Main {

    public static void main(String[] args) {
        ServerConfig config = ServerConfig.fromArgs(args);

        InMemoryStore store = new InMemoryStore();
        PubSubBroker pubSubBroker = new PubSubBroker();
        ReplicationManager replicationManager = new ReplicationManager(config);
        CommandDispatcher dispatcher = new CommandDispatcher(store, pubSubBroker, replicationManager);
        RedisServer server = new RedisServer(config, store, pubSubBroker, replicationManager, dispatcher);

        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "redis-shutdown"));

        try {
            server.start();
        } catch (Exception e) {
            System.err.println("Redis server stopped with error: " + e.getMessage());
            System.exit(1);
        }
    }
}
