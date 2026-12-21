package com.adarsh.redis.storage;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryStoreTest {

    @Test
    void setGetAndExpiration() throws InterruptedException {
        try (InMemoryStore store = new InMemoryStore(false)) {
            store.set("greeting", "hello");
            assertEquals("hello", store.get("greeting"));
            assertEquals("string", store.type("greeting"));

            store.set("temp", "value", 80);
            assertEquals("value", store.get("temp"));
            Thread.sleep(120);
            assertNull(store.get("temp"));
            assertEquals("none", store.type("temp"));
        }
    }

    @Test
    void incrAndVersionTracking() {
        try (InMemoryStore store = new InMemoryStore(false)) {
            long v0 = store.getVersion("counter");
            assertEquals(1L, store.incr("counter"));
            assertEquals(2L, store.incr("counter"));
            assertTrue(store.getVersion("counter") > v0);

            store.set("text", "abc");
            assertThrows(IllegalArgumentException.class, () -> store.incr("text"));
        }
    }

    @Test
    void listOperationsAndBlockingPop() throws Exception {
        try (InMemoryStore store = new InMemoryStore(false)) {
            assertEquals(2, store.rpush("items", List.of("a", "b")));
            assertEquals(3, store.lpush("items", List.of("start")));
            assertEquals(List.of("start", "a", "b"), store.lrange("items", 0, -1));
            assertEquals(3, store.llen("items"));
            assertEquals(List.of("start"), store.lpop("items", 1));
            assertEquals(List.of("b"), store.rpop("items", 1));
            assertEquals(List.of("a"), store.lrange("items", 0, -1));

            // BLPOP on an empty key unblocks when another thread pushes
            CompletableFuture<InMemoryStore.ListPopResult> waiter = CompletableFuture.supplyAsync(() -> {
                try {
                    return store.blpop("jobs", 2.0);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            });
            Thread.sleep(60);
            store.rpush("jobs", List.of("task-1"));
            InMemoryStore.ListPopResult res = waiter.get(2, TimeUnit.SECONDS);
            assertNotNull(res);
            assertEquals("jobs", res.key());
            assertEquals("task-1", res.value());
        }
    }
}
