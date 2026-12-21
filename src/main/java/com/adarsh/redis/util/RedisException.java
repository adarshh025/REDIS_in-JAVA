package com.adarsh.redis.util;

/**
 * Base exception hierarchy mapping directly to Redis wire-protocol error prefixes.
 */
public class RedisException extends RuntimeException {

    public RedisException(String message) {
        super(message);
    }

    public RedisException(String message, Throwable cause) {
        super(message, cause);
    }

    public static class WrongTypeException extends RedisException {
        public WrongTypeException() {
            super("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
    }

    public static class SyntaxException extends RedisException {
        public SyntaxException(String message) {
            super(message.startsWith("ERR ") ? message : "ERR " + message);
        }

        public SyntaxException() {
            super("ERR syntax error");
        }
    }

    public static class OutOfMemoryException extends RedisException {
        public OutOfMemoryException() {
            super("OOM command not allowed when used memory > 'maxmemory'.");
        }
    }

    public static class AuthException extends RedisException {
        public AuthException(String message) {
            super(message);
        }
    }

    public static class ReadOnlyReplicaException extends RedisException {
        public ReadOnlyReplicaException() {
            super("READONLY You can't write against a read only replica.");
        }
    }
}
