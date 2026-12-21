package com.adarsh.redis.config;

import java.util.Locale;

/**
 * Append-only file fsync durability policy.
 */
public enum AofFsyncPolicy {
    ALWAYS("always"),
    EVERYSEC("everysec"),
    NO("no");

    private final String configValue;

    AofFsyncPolicy(String configValue) {
        this.configValue = configValue;
    }

    public String getConfigValue() {
        return configValue;
    }

    public static AofFsyncPolicy fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("appendfsync cannot be null");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (AofFsyncPolicy policy : values()) {
            if (policy.configValue.equals(normalized)) {
                return policy;
            }
        }
        throw new IllegalArgumentException("ERR Unsupported appendfsync value: " + value);
    }
}
