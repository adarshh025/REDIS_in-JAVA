package com.adarsh.redis.security;

import com.adarsh.redis.util.ServerLogger;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manages authentication (AUTH), role-based ACL users/permissions, salted SHA-256 password hashing,
 * simple per-source auth rate limiting, and audit logging.
 */
public class AclManager {

    private static final ServerLogger LOG = new ServerLogger("acl");
    private static final int MAX_FAILED_ATTEMPTS_PER_WINDOW = 10;
    private static final long RATE_LIMIT_WINDOW_MS = 60_000L;

    public static final Set<String> ALL_CATEGORIES = Set.of(
            "read", "write", "admin", "pubsub", "transaction", "connection", "replication", "scripting"
    );

    private final ConcurrentHashMap<String, AclUser> users = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RateLimitBucket> failureBuckets = new ConcurrentHashMap<>();
    private final boolean authRequiredForDefault;

    public AclManager(String requirePass) {
        if (requirePass != null && !requirePass.isEmpty()) {
            users.put("default", AclUser.create("default", true, requirePass, ALL_CATEGORIES, Set.of()));
            this.authRequiredForDefault = true;
            LOG.info("Authentication enabled for user 'default' (requirepass configured)");
        } else {
            users.put("default", AclUser.createNoPass("default", true, ALL_CATEGORIES, Set.of()));
            this.authRequiredForDefault = false;
        }
    }

    public boolean isAuthRequiredByDefault() {
        return authRequiredForDefault;
    }

    public boolean authenticate(String username, String password, String remoteAddress) {
        String rateKey = extractIp(remoteAddress);
        if (isRateLimited(rateKey)) {
            LOG.warn("AUTH rate-limited for remote=" + rateKey + " user=" + username);
            return false;
        }
        AclUser user = users.get(username);
        if (user == null || !user.enabled) {
            recordFailure(rateKey, username);
            return false;
        }
        boolean ok = user.verifyPassword(password);
        if (!ok) {
            recordFailure(rateKey, username);
        } else {
            failureBuckets.remove(rateKey);
            LOG.info("AUTH succeeded user=" + username + " remote=" + rateKey);
        }
        return ok;
    }

    private static String extractIp(String remoteAddress) {
        if (remoteAddress == null || remoteAddress.isBlank()) return "unknown";
        String s = remoteAddress.trim();
        if (s.startsWith("[")) {
            int close = s.indexOf(']');
            return close > 1 ? s.substring(1, close) : s;
        }
        int lastColon = s.lastIndexOf(':');
        return lastColon > 0 ? s.substring(0, lastColon) : s;
    }

    public boolean isCommandAllowed(String username, String commandName, Set<String> categories) {
        AclUser user = users.get(username);
        if (user == null || !user.enabled) {
            return false;
        }
        String cmd = commandName.toUpperCase(Locale.ROOT);
        if (user.deniedCommands.contains(cmd)) {
            return false;
        }
        for (String cat : categories) {
            if (user.allowedCategories.contains(cat)) {
                return true;
            }
        }
        return false;
    }

    public boolean isUserNoPass(String username) {
        AclUser user = users.get(username);
        return user != null && user.enabled && user.noPass;
    }

    public void setUser(String username, List<String> rules) {
        AclUser existing = users.get(username);
        boolean enabled = existing != null && existing.enabled;
        boolean noPass = existing != null && existing.noPass;
        String passwordHash = existing != null ? existing.passwordHash : null;
        byte[] salt = existing != null ? existing.salt : null;
        Set<String> categories = existing != null ? new HashSet<>(existing.allowedCategories) : new HashSet<>();
        Set<String> denied = existing != null ? new HashSet<>(existing.deniedCommands) : new HashSet<>();

        for (String rule : rules) {
            if ("on".equalsIgnoreCase(rule)) {
                enabled = true;
            } else if ("off".equalsIgnoreCase(rule)) {
                enabled = false;
            } else if ("nopass".equalsIgnoreCase(rule)) {
                noPass = true;
                passwordHash = null;
                salt = null;
            } else if ("resetpass".equalsIgnoreCase(rule)) {
                noPass = false;
                passwordHash = null;
                salt = null;
            } else if ("allcommands".equalsIgnoreCase(rule) || "+@all".equalsIgnoreCase(rule)) {
                categories.addAll(ALL_CATEGORIES);
                denied.clear();
            } else if ("nocommands".equalsIgnoreCase(rule) || "-@all".equalsIgnoreCase(rule)) {
                categories.clear();
            } else if (rule.startsWith(">")) {
                String pw = rule.substring(1);
                salt = randomSalt();
                passwordHash = hashPassword(pw, salt);
                noPass = false;
            } else if (rule.startsWith("+@")) {
                categories.add(rule.substring(2).toLowerCase(Locale.ROOT));
            } else if (rule.startsWith("-@")) {
                categories.remove(rule.substring(2).toLowerCase(Locale.ROOT));
            } else if (rule.startsWith("-")) {
                denied.add(rule.substring(1).toUpperCase(Locale.ROOT));
            } else if (rule.startsWith("+")) {
                denied.remove(rule.substring(1).toUpperCase(Locale.ROOT));
            } else {
                throw new IllegalArgumentException("ERR Error in ACL SETUSER modifier '" + rule + "'");
            }
        }
        users.put(username, new AclUser(username, enabled, noPass, salt, passwordHash, categories, denied));
        LOG.info("ACL user updated user=" + username + " enabled=" + enabled);
    }

    public int deleteUsers(List<String> usernames) {
        int removed = 0;
        for (String u : usernames) {
            if ("default".equals(u)) {
                throw new IllegalArgumentException("ERR The 'default' user cannot be removed");
            }
            if (users.remove(u) != null) {
                removed++;
            }
        }
        return removed;
    }

    public List<String> listUsers() {
        List<String> out = new ArrayList<>();
        users.values().stream()
                .sorted((a, b) -> a.username.compareTo(b.username))
                .forEach(u -> out.add(u.describe()));
        return out;
    }

    public List<String> listCategories() {
        List<String> cats = new ArrayList<>(ALL_CATEGORIES);
        Collections.sort(cats);
        return cats;
    }

    private boolean isRateLimited(String remote) {
        RateLimitBucket bucket = failureBuckets.get(remote);
        if (bucket == null) return false;
        long now = System.currentTimeMillis();
        if (now - bucket.windowStartMillis > RATE_LIMIT_WINDOW_MS) {
            failureBuckets.remove(remote);
            return false;
        }
        return bucket.failures.get() >= MAX_FAILED_ATTEMPTS_PER_WINDOW;
    }

    private void recordFailure(String remote, String user) {
        long now = System.currentTimeMillis();
        failureBuckets.compute(remote, (k, existing) -> {
            if (existing == null || now - existing.windowStartMillis > RATE_LIMIT_WINDOW_MS) {
                return new RateLimitBucket(now, new AtomicInteger(1));
            }
            existing.failures.incrementAndGet();
            return existing;
        });
        LOG.warn("AUTH failed user=" + user + " remote=" + remote);
    }

    private static byte[] randomSalt() {
        byte[] s = new byte[16];
        new SecureRandom().nextBytes(s);
        return s;
    }

    private static final int PBKDF2_ITERATIONS = 100_000;
    private static final int PBKDF2_KEY_BITS = 256;

    private static String hashPassword(String password, byte[] salt) {
        try {
            PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, PBKDF2_ITERATIONS, PBKDF2_KEY_BITS);
            SecretKeyFactory factory = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
            byte[] digest = factory.generateSecret(spec).getEncoded();
            spec.clearPassword();
            return Base64.getEncoder().encodeToString(digest);
        } catch (NoSuchAlgorithmException | InvalidKeySpecException e) {
            throw new IllegalStateException("PBKDF2WithHmacSHA256 not available", e);
        }
    }

    private record RateLimitBucket(long windowStartMillis, AtomicInteger failures) {
    }

    private static final class AclUser {
        final String username;
        final boolean enabled;
        final boolean noPass;
        final byte[] salt;
        final String passwordHash;
        final Set<String> allowedCategories;
        final Set<String> deniedCommands;

        private AclUser(String username, boolean enabled, boolean noPass, byte[] salt,
                        String passwordHash, Set<String> allowedCategories, Set<String> deniedCommands) {
            this.username = username;
            this.enabled = enabled;
            this.noPass = noPass;
            this.salt = salt;
            this.passwordHash = passwordHash;
            this.allowedCategories = Set.copyOf(allowedCategories);
            this.deniedCommands = Set.copyOf(deniedCommands);
        }

        static AclUser create(String name, boolean enabled, String password, Set<String> cats, Set<String> denied) {
            byte[] salt = randomSalt();
            return new AclUser(name, enabled, false, salt, hashPassword(password, salt), cats, denied);
        }

        static AclUser createNoPass(String name, boolean enabled, Set<String> cats, Set<String> denied) {
            return new AclUser(name, enabled, true, null, null, cats, denied);
        }

        boolean verifyPassword(String candidate) {
            if (noPass) return true;
            if (salt == null || passwordHash == null || candidate == null) return false;
            String candidateHash = hashPassword(candidate, salt);
            return MessageDigest.isEqual(
                    passwordHash.getBytes(StandardCharsets.UTF_8),
                    candidateHash.getBytes(StandardCharsets.UTF_8)
            );
        }

        String describe() {
            StringBuilder sb = new StringBuilder("user ").append(username);
            sb.append(enabled ? " on" : " off");
            sb.append(noPass ? " nopass" : (passwordHash != null ? " #<pbkdf2-sha256>" : ""));
            for (String c : allowedCategories) {
                sb.append(" +@").append(c);
            }
            for (String d : deniedCommands) {
                sb.append(" -").append(d.toLowerCase(Locale.ROOT));
            }
            return sb.toString();
        }
    }
}
