package com.adarsh.redis.util;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/**
 * Lightweight structured logger with configurable level filtering and zero dependencies.
 */
public final class ServerLogger {

    public enum Level {
        DEBUG(0), INFO(1), WARN(2), ERROR(3);
        final int rank;
        Level(int rank) { this.rank = rank; }
    }

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
            .withZone(ZoneOffset.UTC);

    private static volatile Level minLevel = Level.INFO;

    private final String component;

    public ServerLogger(String component) {
        this.component = component;
    }

    public static void setMinLevel(Level level) {
        if (level != null) {
            minLevel = level;
        }
    }

    public static Level parseLevel(String raw) {
        return Level.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    }

    public void debug(String msg) { log(Level.DEBUG, msg, null); }
    public void info(String msg)  { log(Level.INFO, msg, null); }
    public void warn(String msg)  { log(Level.WARN, msg, null); }
    public void error(String msg) { log(Level.ERROR, msg, null); }
    public void error(String msg, Throwable t) { log(Level.ERROR, msg, t); }

    private void log(Level level, String msg, Throwable t) {
        if (level.rank < minLevel.rank) {
            return;
        }
        String line = "[" + TS.format(Instant.now()) + "] [" + level + "] [" + component + "] " + msg;
        if (level.rank >= Level.WARN.rank) {
            System.err.println(line);
            if (t != null) {
                System.err.println("  cause=" + t.getClass().getSimpleName() + ": " + t.getMessage());
            }
        } else {
            System.out.println(line);
        }
    }
}
