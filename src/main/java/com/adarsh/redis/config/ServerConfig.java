package com.adarsh.redis.config;

import com.adarsh.redis.util.ServerLogger;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * Server configuration supporting defaults, config file (--config), environment variables (REDIS_*),
 * and CLI flags, plus safe runtime updates via CONFIG SET.
 */
public final class ServerConfig {

    private final String bindAddress;
    private final int port;
    private final String replicaOfHost;
    private final int replicaOfPort;
    private final int maxClients;
    private final int workerThreads;
    private final int socketTimeoutMillis;
    private final int maxRequestBytes;
    private final int maxArrayDepth;
    private final String dataDir;
    private final boolean aofEnabled;
    private final String aofFileName;
    private final boolean snapshotEnabled;
    private final String snapshotFileName;
    private final int replicationBacklogBytes;
    private final String requirePass;
    private final int tlsPort;
    private final String tlsKeystorePath;
    private final String tlsKeystorePassword;
    private final ServerLogger.Level logLevel;

    // Runtime-mutable settings (CONFIG SET)
    private volatile long maxMemoryBytes;
    private volatile EvictionPolicy evictionPolicy;
    private volatile AofFsyncPolicy aofFsyncPolicy;
    private volatile boolean replicaReadOnly;
    private volatile long slowLogSlowerThanMicros;
    private volatile int slowLogMaxLen;

    /**
     * Backward-compatible constructor preserving existing callers and tests.
     */
    public ServerConfig(int port, String replicaOfHost, int replicaOfPort) {
        this(builder().port(port).replicaOf(replicaOfHost, replicaOfPort));
    }

    private ServerConfig(Builder b) {
        if (b.port < 0 || b.port > 65535) {
            throw new IllegalArgumentException("Invalid port: " + b.port);
        }
        if (b.maxClients < 1) {
            throw new IllegalArgumentException("maxclients must be >= 1");
        }
        if (b.workerThreads < 2) {
            throw new IllegalArgumentException("workerThreads must be >= 2");
        }
        if (b.maxRequestBytes < 1024) {
            throw new IllegalArgumentException("maxRequestBytes must be >= 1024");
        }
        if (b.maxArrayDepth < 1) {
            throw new IllegalArgumentException("maxArrayDepth must be >= 1");
        }
        if (b.maxMemoryBytes < 0) {
            throw new IllegalArgumentException("maxmemory must be >= 0");
        }
        if (b.tlsPort < -1 || b.tlsPort > 65535) {
            throw new IllegalArgumentException("Invalid tls-port: " + b.tlsPort);
        }
        this.bindAddress = b.bindAddress;
        this.port = b.port;
        this.replicaOfHost = b.replicaOfHost;
        this.replicaOfPort = b.replicaOfPort;
        this.maxClients = b.maxClients;
        this.workerThreads = b.workerThreads;
        this.socketTimeoutMillis = b.socketTimeoutMillis;
        this.maxRequestBytes = b.maxRequestBytes;
        this.maxArrayDepth = b.maxArrayDepth;
        this.dataDir = b.dataDir;
        this.aofEnabled = b.aofEnabled;
        this.aofFileName = b.aofFileName;
        this.snapshotEnabled = b.snapshotEnabled;
        this.snapshotFileName = b.snapshotFileName;
        this.replicationBacklogBytes = b.replicationBacklogBytes;
        this.requirePass = b.requirePass;
        this.tlsPort = b.tlsPort;
        this.tlsKeystorePath = b.tlsKeystorePath;
        this.tlsKeystorePassword = b.tlsKeystorePassword;
        this.logLevel = b.logLevel;

        this.maxMemoryBytes = b.maxMemoryBytes;
        this.evictionPolicy = b.evictionPolicy;
        this.aofFsyncPolicy = b.aofFsyncPolicy;
        this.replicaReadOnly = b.replicaReadOnly;
        this.slowLogSlowerThanMicros = b.slowLogSlowerThanMicros;
        this.slowLogMaxLen = b.slowLogMaxLen;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static ServerConfig fromArgs(String[] args) {
        return fromArgsAndEnv(args, System.getenv());
    }

    public static ServerConfig fromArgsAndEnv(String[] args, Map<String, String> env) {
        Builder b = builder();

        // 1. Check for --config first so CLI flags can override file settings
        String configPath = null;
        for (int i = 0; i < args.length - 1; i++) {
            if ("--config".equals(args[i])) {
                configPath = args[i + 1];
            }
        }
        if (configPath != null) {
            applyConfigFile(b, Path.of(configPath));
        }

        // 2. Environment variables
        applyEnv(b, env);

        // 3. CLI arguments (highest precedence)
        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--config" -> requireArg(args, ++i, flag);
                case "--bind" -> b.bindAddress(requireArg(args, ++i, flag));
                case "--port" -> b.port(Integer.parseInt(requireArg(args, ++i, flag)));
                case "--replicaof" -> {
                    String first = requireArg(args, ++i, flag);
                    if (first.contains(" ")) {
                        String[] parts = first.trim().split("\\s+");
                        if (parts.length != 2) {
                            throw new IllegalArgumentException("Expected '<host> <port>' for --replicaof");
                        }
                        b.replicaOf(parts[0], Integer.parseInt(parts[1]));
                    } else {
                        int p = Integer.parseInt(requireArg(args, ++i, flag));
                        b.replicaOf(first, p);
                    }
                }
                case "--dir" -> b.dataDir(requireArg(args, ++i, flag));
                case "--appendonly" -> b.aofEnabled(parseBool(requireArg(args, ++i, flag)));
                case "--appendfsync" -> b.aofFsyncPolicy(AofFsyncPolicy.fromString(requireArg(args, ++i, flag)));
                case "--snapshot" -> b.snapshotEnabled(parseBool(requireArg(args, ++i, flag)));
                case "--maxmemory" -> b.maxMemoryBytes(parseBytes(requireArg(args, ++i, flag)));
                case "--maxmemory-policy" -> b.evictionPolicy(EvictionPolicy.fromString(requireArg(args, ++i, flag)));
                case "--maxclients" -> b.maxClients(Integer.parseInt(requireArg(args, ++i, flag)));
                case "--requirepass" -> b.requirePass(requireArg(args, ++i, flag));
                case "--replica-read-only" -> b.replicaReadOnly(parseBool(requireArg(args, ++i, flag)));
                case "--tls-port" -> b.tlsPort(Integer.parseInt(requireArg(args, ++i, flag)));
                case "--tls-keystore" -> b.tlsKeystorePath(requireArg(args, ++i, flag));
                case "--tls-keystore-password" -> b.tlsKeystorePassword(requireArg(args, ++i, flag));
                case "--loglevel" -> b.logLevel(ServerLogger.parseLevel(requireArg(args, ++i, flag)));
                default -> throw new IllegalArgumentException("Unknown CLI flag: " + flag);
            }
        }
        return b.build();
    }

    private static void applyConfigFile(Builder b, Path path) {
        if (!Files.exists(path)) {
            throw new IllegalArgumentException("Config file not found: " + path);
        }
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(path)) {
            props.load(in);
        } catch (IOException e) {
            throw new IllegalArgumentException("Failed to read config file: " + path, e);
        }
        props.forEach((k, v) -> applyProperty(b, k.toString().trim().toLowerCase(Locale.ROOT), v.toString().trim()));
    }

    private static void applyEnv(Builder b, Map<String, String> env) {
        if (env == null) return;
        setIfPresent(env, "REDIS_PORT", v -> b.port(Integer.parseInt(v)));
        setIfPresent(env, "REDIS_BIND", b::bindAddress);
        setIfPresent(env, "REDIS_DIR", b::dataDir);
        setIfPresent(env, "REDIS_APPENDONLY", v -> b.aofEnabled(parseBool(v)));
        setIfPresent(env, "REDIS_APPENDFSYNC", v -> b.aofFsyncPolicy(AofFsyncPolicy.fromString(v)));
        setIfPresent(env, "REDIS_MAXMEMORY", v -> b.maxMemoryBytes(parseBytes(v)));
        setIfPresent(env, "REDIS_MAXMEMORY_POLICY", v -> b.evictionPolicy(EvictionPolicy.fromString(v)));
        setIfPresent(env, "REDIS_MAXCLIENTS", v -> b.maxClients(Integer.parseInt(v)));
        setIfPresent(env, "REDIS_REQUIREPASS", b::requirePass);
        setIfPresent(env, "REDIS_LOGLEVEL", v -> b.logLevel(ServerLogger.parseLevel(v)));
    }

    private static void applyProperty(Builder b, String key, String value) {
        switch (key) {
            case "bind" -> b.bindAddress(value);
            case "port" -> b.port(Integer.parseInt(value));
            case "maxclients" -> b.maxClients(Integer.parseInt(value));
            case "dir" -> b.dataDir(value);
            case "appendonly" -> b.aofEnabled(parseBool(value));
            case "appendfilename" -> b.aofFileName(value);
            case "appendfsync" -> b.aofFsyncPolicy(AofFsyncPolicy.fromString(value));
            case "snapshot" -> b.snapshotEnabled(parseBool(value));
            case "dbfilename" -> b.snapshotFileName(value);
            case "maxmemory" -> b.maxMemoryBytes(parseBytes(value));
            case "maxmemory-policy" -> b.evictionPolicy(EvictionPolicy.fromString(value));
            case "requirepass" -> b.requirePass(value);
            case "replica-read-only" -> b.replicaReadOnly(parseBool(value));
            case "slowlog-log-slower-than" -> b.slowLogSlowerThanMicros(Long.parseLong(value));
            case "slowlog-max-len" -> b.slowLogMaxLen(Integer.parseInt(value));
            case "loglevel" -> b.logLevel(ServerLogger.parseLevel(value));
            case "replicaof" -> {
                String[] parts = value.split("\\s+");
                if (parts.length == 2) {
                    b.replicaOf(parts[0], Integer.parseInt(parts[1]));
                }
            }
            default -> {
                // Ignore unrecognized properties in config file
            }
        }
    }

    private static void setIfPresent(Map<String, String> env, String key, java.util.function.Consumer<String> fn) {
        String val = env.get(key);
        if (val != null && !val.isBlank()) {
            fn.accept(val.trim());
        }
    }

    private static String requireArg(String[] args, int idx, String flag) {
        if (idx >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[idx];
    }

    public static boolean parseBool(String value) {
        String v = value.trim().toLowerCase(Locale.ROOT);
        return switch (v) {
            case "yes", "true", "1", "on" -> true;
            case "no", "false", "0", "off" -> false;
            default -> throw new IllegalArgumentException("ERR Invalid boolean value: " + value);
        };
    }

    public static long parseBytes(String raw) {
        String v = raw.trim().toLowerCase(Locale.ROOT);
        if (v.isEmpty() || v.equals("0")) return 0L;
        long mult = 1L;
        if (v.endsWith("gb") || v.endsWith("g")) {
            mult = 1024L * 1024L * 1024L;
            v = v.replaceAll("gb?$", "");
        } else if (v.endsWith("mb") || v.endsWith("m")) {
            mult = 1024L * 1024L;
            v = v.replaceAll("mb?$", "");
        } else if (v.endsWith("kb") || v.endsWith("k")) {
            mult = 1024L;
            v = v.replaceAll("kb?$", "");
        } else if (v.endsWith("b")) {
            v = v.substring(0, v.length() - 1);
        }
        return Long.parseLong(v.trim()) * mult;
    }

    // ---- CONFIG GET / SET ----

    public Map<String, String> getConfigMap(String globPattern) {
        Map<String, String> all = new LinkedHashMap<>();
        all.put("bind", bindAddress);
        all.put("port", Integer.toString(port));
        all.put("maxclients", Integer.toString(maxClients));
        all.put("dir", dataDir);
        all.put("appendonly", aofEnabled ? "yes" : "no");
        all.put("appendfilename", aofFileName);
        all.put("appendfsync", aofFsyncPolicy.getConfigValue());
        all.put("snapshot", snapshotEnabled ? "yes" : "no");
        all.put("dbfilename", snapshotFileName);
        all.put("maxmemory", Long.toString(maxMemoryBytes));
        all.put("maxmemory-policy", evictionPolicy.getRedisName());
        all.put("replica-read-only", replicaReadOnly ? "yes" : "no");
        all.put("slowlog-log-slower-than", Long.toString(slowLogSlowerThanMicros));
        all.put("slowlog-max-len", Integer.toString(slowLogMaxLen));
        all.put("loglevel", logLevel.name().toLowerCase(Locale.ROOT));

        if ("*".equals(globPattern)) {
            return all;
        }
        String regex = "^" + globPattern.replace(".", "\\.").replace("*", ".*").replace("?", ".") + "$";
        Map<String, String> filtered = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : all.entrySet()) {
            if (e.getKey().matches(regex)) {
                filtered.put(e.getKey(), e.getValue());
            }
        }
        return filtered;
    }

    public void setRuntimeConfig(String parameter, String value) {
        switch (parameter.toLowerCase(Locale.ROOT)) {
            case "maxmemory" -> {
                long bytes = parseBytes(value);
                if (bytes < 0) throw new IllegalArgumentException("ERR maxmemory must be >= 0");
                this.maxMemoryBytes = bytes;
            }
            case "maxmemory-policy" -> this.evictionPolicy = EvictionPolicy.fromString(value);
            case "appendfsync" -> this.aofFsyncPolicy = AofFsyncPolicy.fromString(value);
            case "replica-read-only" -> this.replicaReadOnly = parseBool(value);
            case "slowlog-log-slower-than" -> this.slowLogSlowerThanMicros = Long.parseLong(value);
            case "slowlog-max-len" -> {
                int len = Integer.parseInt(value);
                if (len < 0) throw new IllegalArgumentException("ERR slowlog-max-len must be >= 0");
                this.slowLogMaxLen = len;
            }
            case "loglevel" -> ServerLogger.setMinLevel(ServerLogger.parseLevel(value));
            default -> throw new IllegalArgumentException("ERR Unsupported CONFIG parameter: " + parameter);
        }
    }

    // ---- Getters ----

    public String getBindAddress() { return bindAddress; }
    public int getPort() { return port; }
    public boolean isReplica() { return replicaOfHost != null && replicaOfPort > 0; }
    public String getReplicaOfHost() { return replicaOfHost; }
    public int getReplicaOfPort() { return replicaOfPort; }
    public int getMaxClients() { return maxClients; }
    public int getWorkerThreads() { return workerThreads; }
    public int getSocketTimeoutMillis() { return socketTimeoutMillis; }
    public int getMaxRequestBytes() { return maxRequestBytes; }
    public int getMaxArrayDepth() { return maxArrayDepth; }
    public String getDataDir() { return dataDir; }
    public boolean isAofEnabled() { return aofEnabled; }
    public String getAofFileName() { return aofFileName; }
    public Path getAofPath() { return Path.of(dataDir, aofFileName); }
    public boolean isSnapshotEnabled() { return snapshotEnabled; }
    public String getSnapshotFileName() { return snapshotFileName; }
    public Path getSnapshotPath() { return Path.of(dataDir, snapshotFileName); }
    public int getReplicationBacklogBytes() { return replicationBacklogBytes; }
    public String getRequirePass() { return requirePass; }
    public boolean isTlsEnabled() { return tlsPort >= 0 && tlsKeystorePath != null && !tlsKeystorePath.isBlank(); }
    public int getTlsPort() { return tlsPort; }
    public String getTlsKeystorePath() { return tlsKeystorePath; }
    public String getTlsKeystorePassword() { return tlsKeystorePassword; }
    public ServerLogger.Level getLogLevel() { return logLevel; }

    public long getMaxMemoryBytes() { return maxMemoryBytes; }
    public EvictionPolicy getEvictionPolicy() { return evictionPolicy; }
    public AofFsyncPolicy getAofFsyncPolicy() { return aofFsyncPolicy; }
    public boolean isReplicaReadOnly() { return replicaReadOnly; }
    public long getSlowLogSlowerThanMicros() { return slowLogSlowerThanMicros; }
    public int getSlowLogMaxLen() { return slowLogMaxLen; }

    public static final class Builder {
        private String bindAddress = "0.0.0.0";
        private int port = 6379;
        private String replicaOfHost = null;
        private int replicaOfPort = -1;
        private int maxClients = 1000;
        private int workerThreads = 64;
        private int socketTimeoutMillis = 0; // 0 = disabled for long-lived idle/pubsub clients
        private int maxRequestBytes = 16 * 1024 * 1024; // 16 MB
        private int maxArrayDepth = 16;
        private String dataDir = ".";
        private boolean aofEnabled = false;
        private String aofFileName = "appendonly.aof";
        private boolean snapshotEnabled = false;
        private String snapshotFileName = "dump.rdbj";
        private int replicationBacklogBytes = 1024 * 1024; // 1 MB
        private String requirePass = null;
        private int tlsPort = -1;
        private String tlsKeystorePath = null;
        private String tlsKeystorePassword = "";
        private ServerLogger.Level logLevel = ServerLogger.Level.INFO;
        private long maxMemoryBytes = 0L; // 0 = unlimited
        private EvictionPolicy evictionPolicy = EvictionPolicy.NOEVICTION;
        private AofFsyncPolicy aofFsyncPolicy = AofFsyncPolicy.EVERYSEC;
        private boolean replicaReadOnly = true;
        private long slowLogSlowerThanMicros = 10_000L; // 10ms
        private int slowLogMaxLen = 128;

        public Builder bindAddress(String v) { this.bindAddress = v; return this; }
        public Builder port(int v) { this.port = v; return this; }
        public Builder replicaOf(String host, int port) { this.replicaOfHost = host; this.replicaOfPort = port; return this; }
        public Builder maxClients(int v) { this.maxClients = v; return this; }
        public Builder workerThreads(int v) { this.workerThreads = v; return this; }
        public Builder socketTimeoutMillis(int v) { this.socketTimeoutMillis = v; return this; }
        public Builder maxRequestBytes(int v) { this.maxRequestBytes = v; return this; }
        public Builder maxArrayDepth(int v) { this.maxArrayDepth = v; return this; }
        public Builder dataDir(String v) { this.dataDir = v; return this; }
        public Builder aofEnabled(boolean v) { this.aofEnabled = v; return this; }
        public Builder aofFileName(String v) { this.aofFileName = v; return this; }
        public Builder snapshotEnabled(boolean v) { this.snapshotEnabled = v; return this; }
        public Builder snapshotFileName(String v) { this.snapshotFileName = v; return this; }
        public Builder replicationBacklogBytes(int v) { this.replicationBacklogBytes = v; return this; }
        public Builder requirePass(String v) { this.requirePass = v; return this; }
        public Builder tlsPort(int v) { this.tlsPort = v; return this; }
        public Builder tlsKeystorePath(String v) { this.tlsKeystorePath = v; return this; }
        public Builder tlsKeystorePassword(String v) { this.tlsKeystorePassword = v; return this; }
        public Builder logLevel(ServerLogger.Level v) { this.logLevel = v; return this; }
        public Builder maxMemoryBytes(long v) { this.maxMemoryBytes = v; return this; }
        public Builder evictionPolicy(EvictionPolicy v) { this.evictionPolicy = v; return this; }
        public Builder aofFsyncPolicy(AofFsyncPolicy v) { this.aofFsyncPolicy = v; return this; }
        public Builder replicaReadOnly(boolean v) { this.replicaReadOnly = v; return this; }
        public Builder slowLogSlowerThanMicros(long v) { this.slowLogSlowerThanMicros = v; return this; }
        public Builder slowLogMaxLen(int v) { this.slowLogMaxLen = v; return this; }

        public ServerConfig build() { return new ServerConfig(this); }
    }
}
