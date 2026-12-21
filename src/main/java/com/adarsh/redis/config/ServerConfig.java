package com.adarsh.redis.config;

/**
 * Immutable server configuration parsed from command-line arguments.
 */
public final class ServerConfig {

    private final int port;
    private final String replicaOfHost;
    private final int replicaOfPort;

    public ServerConfig(int port, String replicaOfHost, int replicaOfPort) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Invalid port: " + port);
        }
        this.port = port;
        this.replicaOfHost = replicaOfHost;
        this.replicaOfPort = replicaOfPort;
    }

    public static ServerConfig fromArgs(String[] args) {
        int port = 6379;
        String replicaHost = null;
        int replicaPort = -1;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> {
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("Missing value for --port");
                    }
                    port = Integer.parseInt(args[++i]);
                }
                case "--replicaof" -> {
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("Missing value for --replicaof");
                    }
                    String first = args[++i];
                    if (first.contains(" ")) {
                        String[] parts = first.trim().split("\\s+");
                        if (parts.length != 2) {
                            throw new IllegalArgumentException("Expected '<host> <port>' for --replicaof");
                        }
                        replicaHost = parts[0];
                        replicaPort = Integer.parseInt(parts[1]);
                    } else {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("Missing port for --replicaof");
                        }
                        replicaHost = first;
                        replicaPort = Integer.parseInt(args[++i]);
                    }
                }
                default -> {
                    // Ignore unknown flags gracefully
                }
            }
        }
        return new ServerConfig(port, replicaHost, replicaPort);
    }

    public int getPort() {
        return port;
    }

    public boolean isReplica() {
        return replicaOfHost != null && replicaOfPort > 0;
    }

    public String getReplicaOfHost() {
        return replicaOfHost;
    }

    public int getReplicaOfPort() {
        return replicaOfPort;
    }
}
