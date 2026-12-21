package com.adarsh.redis.pubsub;

import com.adarsh.redis.protocol.RespValue;
import com.adarsh.redis.server.ClientSession;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory Pub/Sub broker mapping channels to subscribed client sessions.
 */
public class PubSubBroker {

    private final ConcurrentHashMap<String, Set<ClientSession>> channels = new ConcurrentHashMap<>();

    public int subscribe(ClientSession session, String channel) {
        channels.computeIfAbsent(channel, k -> ConcurrentHashMap.newKeySet()).add(session);
        session.addSubscription(channel);
        return session.getSubscriptionCount();
    }

    public int unsubscribe(ClientSession session, String channel) {
        Set<ClientSession> subscribers = channels.get(channel);
        if (subscribers != null) {
            subscribers.remove(session);
            if (subscribers.isEmpty()) {
                channels.remove(channel, subscribers);
            }
        }
        session.removeSubscription(channel);
        return session.getSubscriptionCount();
    }

    public void removeClient(ClientSession session) {
        for (String channel : Set.copyOf(session.getSubscriptions())) {
            unsubscribe(session, channel);
        }
    }

    public int publish(String channel, String message) {
        Set<ClientSession> subscribers = channels.get(channel);
        if (subscribers == null || subscribers.isEmpty()) {
            return 0;
        }
        RespValue payload = RespValue.array(
                RespValue.bulkString("message"),
                RespValue.bulkString(channel),
                RespValue.bulkString(message)
        );
        int delivered = 0;
        for (ClientSession subscriber : subscribers) {
            if (subscriber.sendAsync(payload)) {
                delivered++;
            }
        }
        return delivered;
    }
}
