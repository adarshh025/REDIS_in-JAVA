package com.adarsh.redis.storage;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class DataStructuresTest {

    @Test
    void extendedStringOperationsAndSetOptions() {
        try (InMemoryStore store = new InMemoryStore(false)) {
            assertTrue(store.setWithOptions("k", "v1", StoredEntry.NO_EXPIRY, false, true, false, false).applied());
            assertFalse(store.setWithOptions("k", "v2", StoredEntry.NO_EXPIRY, false, true, false, false).applied());
            assertEquals("v1", store.get("k"));

            var old = store.setWithOptions("k", "v2", StoredEntry.NO_EXPIRY, false, false, true, true);
            assertTrue(old.applied());
            assertEquals("v1", old.oldValue());

            assertEquals(5, store.append("k", "xyz"));
            assertEquals("v2xyz", store.get("k"));
            assertEquals(5, store.strlen("k"));
            assertEquals("2xy", store.getRange("k", 1, 3));
            assertEquals(5, store.setRange("k", 2, "AB"));
            assertEquals("v2ABz", store.get("k"));

            store.mset(List.of("n1", "10", "n2", "2.5"));
            assertEquals(List.of("10", "2.5"), store.mget(List.of("n1", "n2")));
            assertEquals(15L, store.incrBy("n1", 5));
            assertEquals(12L, store.incrBy("n1", -3));
            assertEquals(4.0, store.incrByFloat("n2", 1.5), 1e-9);
            assertEquals("12", store.getDel("n1"));
            assertNull(store.get("n1"));
        }
    }

    @Test
    void keyManagementAndExpirationCommands() throws InterruptedException {
        try (InMemoryStore store = new InMemoryStore(false)) {
            store.set("a", "1", 5000);
            store.set("b", "2");
            assertEquals(2, store.dbSize());
            assertTrue(store.ttl("a") > 0 && store.ttl("a") <= 5);
            assertEquals(-1, store.ttl("b"));
            assertEquals(-2, store.ttl("missing"));
            assertTrue(store.persist("a"));
            assertEquals(-1, store.pttl("a"));

            store.rename("a", "a_renamed");
            assertNull(store.get("a"));
            assertEquals("1", store.get("a_renamed"));
            assertFalse(store.renameNx("a_renamed", "b"));
            assertTrue(store.renameNx("a_renamed", "c"));

            var scan1 = store.scan(0, "*", 1);
            assertEquals(1, scan1.keys().size());
            assertNotEquals(0, scan1.nextCursor());
            var scan2 = store.scan(scan1.nextCursor(), "*", 10);
            assertEquals(0, scan2.nextCursor());

            assertNotNull(store.randomKey());
            store.flushDb();
            assertEquals(0, store.dbSize());
        }
    }

    @Test
    void extendedListOperationsAndBrpop() throws Exception {
        try (InMemoryStore store = new InMemoryStore(false)) {
            store.rpush("l", List.of("a", "b", "a", "c", "a"));
            assertEquals("b", store.lindex("l", 1));
            assertEquals("a", store.lindex("l", -1));
            store.lset("l", 1, "B");
            assertEquals("B", store.lindex("l", 1));
            assertEquals(2, store.lrem("l", 2, "a"));
            assertEquals(List.of("B", "c", "a"), store.lrange("l", 0, -1));
            store.ltrim("l", 0, 1);
            assertEquals(List.of("B", "c"), store.lrange("l", 0, -1));

            store.rpush("br", List.of("first", "last"));
            var popped = store.brpop("br", 1.0);
            assertNotNull(popped);
            assertEquals("last", popped.value());
        }
    }

    @Test
    void hashOperations() {
        try (InMemoryStore store = new InMemoryStore(false)) {
            assertEquals(2, store.hset("u:1", Map.of("name", "Adarsh", "score", "10")));
            assertEquals(0, store.hset("u:1", Map.of("name", "Adarsh Aher")));
            assertEquals("Adarsh Aher", store.hget("u:1", "name"));
            assertEquals(List.of("Adarsh Aher", "10"), store.hmget("u:1", List.of("name", "score")));
            assertTrue(store.hexists("u:1", "score"));
            assertEquals(2, store.hlen("u:1"));
            assertEquals(15L, store.hincrBy("u:1", "score", 5));
            assertEquals(15.5, store.hincrByFloat("u:1", "score", 0.5), 1e-9);
            assertEquals(1, store.hdel("u:1", List.of("score")));
            assertEquals(List.of("name"), store.hkeys("u:1"));
            assertEquals(List.of("Adarsh Aher"), store.hvals("u:1"));
            assertEquals(List.of("name", "Adarsh Aher"), store.hgetAll("u:1"));
        }
    }

    @Test
    void setOperations() {
        try (InMemoryStore store = new InMemoryStore(false)) {
            assertEquals(3, store.sadd("s1", List.of("a", "b", "c")));
            assertEquals(0, store.sadd("s1", List.of("a")));
            store.sadd("s2", List.of("b", "c", "d"));

            assertTrue(store.sismember("s1", "a"));
            assertEquals(3, store.scard("s1"));
            assertEquals(Set.of("b", "c"), store.sinter(List.of("s1", "s2")));
            assertEquals(Set.of("a", "b", "c", "d"), store.sunion(List.of("s1", "s2")));
            assertEquals(Set.of("a"), store.sdiff(List.of("s1", "s2")));
            assertEquals(1, store.srem("s1", List.of("a")));
            assertEquals(2, store.srandMember("s1", 5).size());
            assertEquals(1, store.spop("s1", 1).size());
            assertEquals(1, store.scard("s1"));
        }
    }

    @Test
    void sortedSetSkipListOperations() {
        try (InMemoryStore store = new InMemoryStore(false)) {
            assertEquals(3, store.zadd("lb", List.of(
                    new SortedSet.Entry("bob", 20.0),
                    new SortedSet.Entry("alice", 30.0),
                    new SortedSet.Entry("carol", 20.0)
            )));
            // Tie on score sorts lexicographically: bob < carol < alice
            assertEquals(List.of("bob", "carol", "alice"),
                    store.zrange("lb", 0, -1).stream().map(SortedSet.Entry::member).toList());
            assertEquals(0, store.zrank("lb", "bob"));
            assertEquals(2, store.zrevRank("lb", "bob"));
            assertEquals(30.0, store.zscore("lb", "alice"));
            assertEquals(2, store.zcount("lb", 20.0, true, 25.0, true));
            assertEquals(2, store.zrangeByScore("lb", 20.0, true, 30.0, false).size());

            assertEquals(45.0, store.zincrBy("lb", 25.0, "bob"));
            assertEquals("bob", store.zpopMax("lb", 1).get(0).member());
            assertEquals("carol", store.zpopMin("lb", 1).get(0).member());
            assertEquals(1, store.zcard("lb"));
        }
    }
}
