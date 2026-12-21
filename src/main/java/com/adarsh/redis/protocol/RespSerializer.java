package com.adarsh.redis.protocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Serializes {@link RespValue} objects and command arrays into RESP2 wire format.
 */
public final class RespSerializer {

    private static final byte[] CRLF = "\r\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] NULL_BULK = "$-1\r\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] NULL_ARRAY = "*-1\r\n".getBytes(StandardCharsets.UTF_8);

    private RespSerializer() {
    }

    public static byte[] serialize(RespValue value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            write(out, value);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to serialize RESP value", e);
        }
        return out.toByteArray();
    }

    public static byte[] serializeCommand(List<String> args) {
        List<RespValue> elements = args.stream().map(RespValue::bulkString).toList();
        return serialize(RespValue.array(elements));
    }

    public static byte[] serializeCommand(String... args) {
        return serializeCommand(List.of(args));
    }

    public static byte[] serializeRdbPayload(byte[] rdbBytes) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            out.write('$');
            out.write(Integer.toString(rdbBytes.length).getBytes(StandardCharsets.UTF_8));
            out.write(CRLF);
            out.write(rdbBytes);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to serialize RDB payload", e);
        }
        return out.toByteArray();
    }

    private static void write(ByteArrayOutputStream out, RespValue value) throws IOException {
        switch (value.getType()) {
            case SIMPLE_STRING -> {
                out.write('+');
                out.write(value.asBytes());
                out.write(CRLF);
            }
            case ERROR -> {
                out.write('-');
                out.write(value.asBytes());
                out.write(CRLF);
            }
            case INTEGER -> {
                out.write(':');
                out.write(Long.toString(value.asInteger()).getBytes(StandardCharsets.UTF_8));
                out.write(CRLF);
            }
            case BULK_STRING -> {
                byte[] bytes = value.asBytes();
                out.write('$');
                out.write(Integer.toString(bytes.length).getBytes(StandardCharsets.UTF_8));
                out.write(CRLF);
                out.write(bytes);
                out.write(CRLF);
            }
            case NULL_BULK_STRING -> out.write(NULL_BULK);
            case NULL_ARRAY -> out.write(NULL_ARRAY);
            case ARRAY -> {
                List<RespValue> elements = value.asArray();
                out.write('*');
                out.write(Integer.toString(elements.size()).getBytes(StandardCharsets.UTF_8));
                out.write(CRLF);
                for (RespValue element : elements) {
                    write(out, element);
                }
            }
        }
    }
}
