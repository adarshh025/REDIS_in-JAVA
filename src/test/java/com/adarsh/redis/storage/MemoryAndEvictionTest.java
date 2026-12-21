package com.adarsh.redis.storage;

import com.adarsh.redis.config.EvictionPolicy;
import com.adarsh.redis.config.ServerConfig;
import com.adarsh.redis.observability.ServerMetrics;
import com.adarsh.redis.util.RedisException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MemoryAndEvictionTest {

    @Test
    void noEvictionThrowsOomWhenMaxMemoryExceeded() {
        ServerConfig cfg = ServerConfig.builder()
                .maxMemoryBytes(200)
                .evictionPolicy(EvictionPolicy.NOEVICTION)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, cfg, new ServerMetrics())) {
            store.set("k1", "a".repeat(60));
            assertThrows(RedisException.OutOfMemoryException.class,
                    () -> store.set("k2", "b".repeat(120)));
        }
    }

    @Test
    void allkeysLruEvictsLeastRecentlyUsedKey() throws InterruptedException {
        ServerMetrics metrics = new ServerMetrics();
        ServerConfig cfg = ServerConfig.builder()
                .maxMemoryBytes(260)
                .evictionPolicy(EvictionPolicy.ALLKEYS_LRU)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, cfg, metrics)) {
            store.set("k1", "1111111111");
            Thread.sleep(5);
            store.set("k2", "2222222222");
            Thread.sleep(5);
            // Touch k1 so k2 becomes least recently used
            assertEquals("1111111111", store.get("k1"));
            Thread.sleep(5);
            store.set("k3", "3333333333");

            assertTrue(metrics.getEvictedKeys() >= 1);
            assertNotNull(store.get("k1"));
            assertNotNull(store.get("k3"));
        }
    }

    @Test
    void allkeysLfuEvictsLeastFrequentlyUsedKey() {
        ServerMetrics metrics = new ServerMetrics();
        ServerConfig cfg = ServerConfig.builder()
                .maxMemoryBytes(260)
                .evictionPolicy(EvictionPolicy.ALLKEYS_LFU)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, cfg, metrics)) {
            store.set("hot", "xxxxxxxxxx");
            for (int i = 0; i < 10; i++) store.get("hot");
            store.set("cold", "yyyyyyyyyy");
            store.set("newkey", "zzzzzzzzzz");

            assertTrue(metrics.getEvictedKeys() >= 1);
            assertNotNull(store.get("hot"));
        }
    }

    @Test
    void volatileTtlEvictsKeyWithShortestExpiry() {
        ServerMetrics metrics = new ServerMetrics();
        ServerConfig cfg = ServerConfig.builder()
                .maxMemoryBytes(430)
                .evictionPolicy(EvictionPolicy.VOLATILE_TTL)
                .build();
        try (InMemoryStore store = new InMemoryStore(false, cfg, metrics)) {
            store.set("permanent", "p".repeat(10));
            store.set("soon", "s".repeat(10), 2_000);
            store.set("later", "l".repeat(10), 60_000);
            store.set("trigger", "t".repeat(40), 60_000);

            assertNull(store.get("soon"));
            assertNotNull(store.get("permanent"));
            assertNotNull(store.get("later"));
        }
    }
}
