package com.adarsh.redis.persistence;

import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.storage.InMemoryStore;
import com.adarsh.redis.util.ServerLogger;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.function.Consumer;

/**
 * Coordinates startup recovery from snapshot and AOF persistence files.
 */
public class RecoveryManager {

    private static final ServerLogger LOG = new ServerLogger("recovery");

    private final ServerConfig config;
    private final SnapshotEngine snapshotEngine;
    private final AofEngine aofEngine;

    public RecoveryManager(ServerConfig config, SnapshotEngine snapshotEngine, AofEngine aofEngine) {
        this.config = config;
        this.snapshotEngine = snapshotEngine;
        this.aofEngine = aofEngine;
    }

    public RecoveryReport recover(InMemoryStore store, Consumer<List<String>> replayExecutor) throws IOException {
        int snapshotKeys = 0;
        long aofCommands = 0;
        boolean aofTruncated = false;

        if (config.isSnapshotEnabled() && Files.exists(config.getSnapshotPath())) {
            snapshotKeys = snapshotEngine.loadFromFile(store, config.getSnapshotPath());
        }

        if (config.isAofEnabled() && Files.exists(config.getAofPath())) {
            store.setReplayMode(true);
            try {
                AofEngine.ReplayStats stats = aofEngine.replay(config.getAofPath(), replayExecutor);
                aofCommands = stats.commandsReplayed();
                aofTruncated = stats.hadTruncatedTail();
            } finally {
                store.setReplayMode(false);
                store.evictExpiredKeys();
            }
        }

        if (snapshotKeys > 0 || aofCommands > 0) {
            LOG.info("Recovery finished: snapshotKeys=" + snapshotKeys
                    + " aofCommands=" + aofCommands + " aofTruncated=" + aofTruncated);
        }
        return new RecoveryReport(snapshotKeys, aofCommands, aofTruncated);
    }

    public record RecoveryReport(int snapshotKeysLoaded, long aofCommandsReplayed, boolean aofHadTruncatedTail) {
    }
}
