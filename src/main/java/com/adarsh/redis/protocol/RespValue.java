package com.adarsh.redis.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Immutable representation of a RESP2 protocol value.
 */
public final class RespValue {

    public static final RespValue OK = simpleString("OK");
    public static final RespValue PONG = simpleString("PONG");
    public static final RespValue QUEUED = simpleString("QUEUED");
    public static final RespValue NULL_BULK = new RespValue(RespType.NULL_BULK_STRING, null, 0, null);
    public static final RespValue NULL_ARRAY = new RespValue(RespType.NULL_ARRAY, null, 0, null);
    public static final RespValue EMPTY_ARRAY = array(Collections.emptyList());

    private final RespType type;
    private final byte[] bytes;
    private final long integer;
    private final List<RespValue> elements;

    private RespValue(RespType type, byte[] bytes, long integer, List<RespValue> elements) {
        this.type = type;
        this.bytes = bytes;
        this.integer = integer;
        this.elements = elements;
    }

    public static RespValue simpleString(String value) {
        return new RespValue(RespType.SIMPLE_STRING, value.getBytes(StandardCharsets.UTF_8), 0, null);
    }

    public static RespValue error(String message) {
        return new RespValue(RespType.ERROR, message.getBytes(StandardCharsets.UTF_8), 0, null);
    }

    public static RespValue integer(long value) {
        return new RespValue(RespType.INTEGER, null, value, null);
    }

    public static RespValue bulkString(String value) {
        if (value == null) {
            return NULL_BULK;
        }
        return new RespValue(RespType.BULK_STRING, value.getBytes(StandardCharsets.UTF_8), 0, null);
    }

    public static RespValue bulkBytes(byte[] value) {
        if (value == null) {
            return NULL_BULK;
        }
        return new RespValue(RespType.BULK_STRING, value, 0, null);
    }

    public static RespValue array(List<RespValue> elements) {
        if (elements == null) {
            return NULL_ARRAY;
        }
        return new RespValue(RespType.ARRAY, null, 0, List.copyOf(elements));
    }

    public static RespValue array(RespValue... elements) {
        return array(Arrays.asList(elements));
    }

    public RespType getType() {
        return type;
    }

    public String asString() {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    public byte[] asBytes() {
        return bytes;
    }

    public long asInteger() {
        return integer;
    }

    public List<RespValue> asArray() {
        return elements;
    }

    public boolean isNull() {
        return type == RespType.NULL_BULK_STRING || type == RespType.NULL_ARRAY;
    }

    @Override
    public String toString() {
        return switch (type) {
            case SIMPLE_STRING -> "+" + asString();
            case ERROR -> "-" + asString();
            case INTEGER -> ":" + integer;
            case BULK_STRING -> "$" + (bytes == null ? -1 : bytes.length) + ":" + asString();
            case ARRAY -> elements.toString();
            case NULL_BULK_STRING -> "$-1";
            case NULL_ARRAY -> "*-1";
        };
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof RespValue that)) return false;
        return integer == that.integer
                && type == that.type
                && Arrays.equals(bytes, that.bytes)
                && Objects.equals(elements, that.elements);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(type, integer, elements);
        result = 31 * result + Arrays.hashCode(bytes);
        return result;
    }
}
