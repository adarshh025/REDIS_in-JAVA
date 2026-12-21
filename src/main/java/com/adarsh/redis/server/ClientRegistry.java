package com.adarsh.redis.server;

import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks active client connections for CLIENT LIST / CLIENT INFO and graceful shutdown.
 */
public class ClientRegistry {

    private final AtomicLong nextId = new AtomicLong(1);
    private final ConcurrentHashMap<Long, ClientSession> clients = new ConcurrentHashMap<>();

    public long assignId() {
        return nextId.getAndIncrement();
    }

    public void register(ClientSession session) {
        clients.put(session.getId(), session);
    }

    public void unregister(ClientSession session) {
        clients.remove(session.getId());
    }

    public int count() {
        return clients.size();
    }

    public Collection<ClientSession> all() {
        return clients.values();
    }

    public String formatClientList() {
        StringBuilder sb = new StringBuilder();
        List<ClientSession> sorted = clients.values().stream()
                .sorted(Comparator.comparingLong(ClientSession::getId))
                .toList();
        for (ClientSession c : sorted) {
            sb.append(c.formatInfoLine()).append("\n");
        }
        return sb.toString();
    }

    public void closeAll() {
        for (ClientSession c : clients.values()) {
            c.closeQuietly();
        }
        clients.clear();
    }
}
