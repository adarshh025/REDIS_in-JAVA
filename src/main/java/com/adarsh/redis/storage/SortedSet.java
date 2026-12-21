package com.adarsh.redis.storage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Redis-style Sorted Set backed by a HashMap (O(1) score lookup) and a Skip List
 * (O(log n) insert, delete, rank, range, and score-range queries).
 *
 * <p>Ordering: ascending by score, then lexicographically by member name.
 * Not internally synchronized; caller (InMemoryStore) coordinates locking.
 */
public final class SortedSet {

    private static final int MAX_LEVEL = 32;
    private static final double P = 0.25;

    private final Map<String, Double> scores = new HashMap<>();
    private final Node head = new Node(null, Double.NEGATIVE_INFINITY, MAX_LEVEL);
    private final Random random = new Random();
    private int level = 1;

    public int size() {
        return scores.size();
    }

    public boolean isEmpty() {
        return scores.isEmpty();
    }

    public Double score(String member) {
        return scores.get(member);
    }

    /**
     * Inserts or updates a member. Returns {@code true} if newly added, {@code false} if updated.
     */
    public boolean add(String member, double score) {
        if (Double.isNaN(score)) {
            throw new IllegalArgumentException("ERR resulting score is not a number (NaN)");
        }
        if (score == 0.0) {
            score = 0.0; // normalize -0.0 to +0.0
        }
        Double existing = scores.get(member);
        if (existing != null) {
            if (Double.compare(existing, score) == 0) {
                return false;
            }
            deleteNode(member, existing);
            insertNode(member, score);
            scores.put(member, score);
            return false;
        }
        insertNode(member, score);
        scores.put(member, score);
        return true;
    }

    public boolean remove(String member) {
        Double existing = scores.remove(member);
        if (existing == null) {
            return false;
        }
        deleteNode(member, existing);
        return true;
    }

    public double incrementBy(String member, double delta) {
        Double cur = scores.get(member);
        double next = (cur == null ? 0.0 : cur) + delta;
        if (Double.isNaN(next)) {
            throw new IllegalArgumentException("ERR resulting score is not a number (NaN)");
        }
        add(member, next);
        return next;
    }

    public Integer rank(String member) {
        Double targetScore = scores.get(member);
        if (targetScore == null) {
            return null;
        }
        long rank = 0;
        Node cur = head;
        for (int i = level - 1; i >= 0; i--) {
            while (cur.forward[i] != null && compare(cur.forward[i], targetScore, member) < 0) {
                rank += cur.span[i];
                cur = cur.forward[i];
            }
        }
        cur = cur.forward[0];
        if (cur != null && member.equals(cur.member)) {
            return (int) rank;
        }
        return null;
    }

    public Integer revRank(String member) {
        Integer r = rank(member);
        return r == null ? null : (scores.size() - 1 - r);
    }

    public List<Entry> range(int start, int stop) {
        int n = scores.size();
        if (n == 0) return List.of();
        int from = start < 0 ? n + start : start;
        int to = stop < 0 ? n + stop : stop;
        from = Math.max(0, from);
        to = Math.min(n - 1, to);
        if (from > to || from >= n) return List.of();

        Node node = nodeAtRank(from);
        List<Entry> result = new ArrayList<>(to - from + 1);
        for (int i = from; i <= to && node != null; i++) {
            result.add(new Entry(node.member, node.score));
            node = node.forward[0];
        }
        return result;
    }

    public List<Entry> rangeByScore(double min, boolean minInclusive, double max, boolean maxInclusive) {
        List<Entry> result = new ArrayList<>();
        Node cur = head;
        for (int i = level - 1; i >= 0; i--) {
            while (cur.forward[i] != null && (
                    cur.forward[i].score < min || (!minInclusive && cur.forward[i].score == min))) {
                cur = cur.forward[i];
            }
        }
        cur = cur.forward[0];
        while (cur != null) {
            if (cur.score > max || (!maxInclusive && cur.score == max)) {
                break;
            }
            result.add(new Entry(cur.member, cur.score));
            cur = cur.forward[0];
        }
        return result;
    }

    public int count(double min, boolean minInclusive, double max, boolean maxInclusive) {
        return rangeByScore(min, minInclusive, max, maxInclusive).size();
    }

    public List<Entry> popMin(int count) {
        List<Entry> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Node first = head.forward[0];
            if (first == null) break;
            out.add(new Entry(first.member, first.score));
            scores.remove(first.member);
            deleteNode(first.member, first.score);
        }
        return out;
    }

    public List<Entry> popMax(int count) {
        List<Entry> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int n = scores.size();
            if (n == 0) break;
            Node last = nodeAtRank(n - 1);
            if (last == null) break;
            out.add(new Entry(last.member, last.score));
            scores.remove(last.member);
            deleteNode(last.member, last.score);
        }
        return out;
    }

    public List<Entry> allEntries() {
        List<Entry> out = new ArrayList<>(scores.size());
        Node cur = head.forward[0];
        while (cur != null) {
            out.add(new Entry(cur.member, cur.score));
            cur = cur.forward[0];
        }
        return out;
    }

    private Node nodeAtRank(int rank) {
        long traversed = -1;
        Node cur = head;
        for (int i = level - 1; i >= 0; i--) {
            while (cur.forward[i] != null && traversed + cur.span[i] <= rank) {
                traversed += cur.span[i];
                cur = cur.forward[i];
            }
            if (traversed == rank) {
                return cur;
            }
        }
        return cur == head ? null : cur;
    }

    private void insertNode(String member, double score) {
        Node[] update = new Node[MAX_LEVEL];
        long[] rank = new long[MAX_LEVEL];
        Node cur = head;

        for (int i = level - 1; i >= 0; i--) {
            rank[i] = (i == level - 1) ? 0 : rank[i + 1];
            while (cur.forward[i] != null && compare(cur.forward[i], score, member) < 0) {
                rank[i] += cur.span[i];
                cur = cur.forward[i];
            }
            update[i] = cur;
        }

        int lvl = randomLevel();
        if (lvl > level) {
            for (int i = level; i < lvl; i++) {
                rank[i] = 0;
                update[i] = head;
                update[i].span[i] = scores.size();
            }
            level = lvl;
        }

        Node node = new Node(member, score, lvl);
        for (int i = 0; i < lvl; i++) {
            node.forward[i] = update[i].forward[i];
            update[i].forward[i] = node;
            node.span[i] = update[i].span[i] - (rank[0] - rank[i]);
            update[i].span[i] = (rank[0] - rank[i]) + 1;
        }
        for (int i = lvl; i < level; i++) {
            update[i].span[i]++;
        }
    }

    private void deleteNode(String member, double score) {
        Node[] update = new Node[MAX_LEVEL];
        Node cur = head;
        for (int i = level - 1; i >= 0; i--) {
            while (cur.forward[i] != null && compare(cur.forward[i], score, member) < 0) {
                cur = cur.forward[i];
            }
            update[i] = cur;
        }
        Node target = cur.forward[0];
        if (target != null && member.equals(target.member) && Double.compare(target.score, score) == 0) {
            for (int i = 0; i < level; i++) {
                if (update[i].forward[i] == target) {
                    update[i].span[i] += target.span[i] - 1;
                    update[i].forward[i] = target.forward[i];
                } else {
                    update[i].span[i]--;
                }
            }
            while (level > 1 && head.forward[level - 1] == null) {
                level--;
            }
        }
    }

    private int randomLevel() {
        int lvl = 1;
        while (lvl < MAX_LEVEL && random.nextDouble() < P) {
            lvl++;
        }
        return lvl;
    }

    private static int compare(Node node, double score, String member) {
        int c = Double.compare(node.score, score);
        return c != 0 ? c : node.member.compareTo(member);
    }

    public record Entry(String member, double score) {
    }

    private static final class Node {
        final String member;
        final double score;
        final Node[] forward;
        final long[] span;

        Node(String member, double score, int levels) {
            this.member = member;
            this.score = score;
            this.forward = new Node[levels];
            this.span = new long[levels];
        }
    }
}
