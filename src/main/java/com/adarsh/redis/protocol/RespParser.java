package com.adarsh.redis.protocol;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Streaming RESP2 parser with exact byte counting for replication offset tracking.
 */
public class RespParser {

    private final InputStream in;
    private long bytesRead;

    public RespParser(InputStream in) {
        this.in = in;
        this.bytesRead = 0;
    }

    public long getBytesRead() {
        return bytesRead;
    }

    public void resetBytesRead() {
        this.bytesRead = 0;
    }

    /**
     * Reads the next RESP2 value, or returns {@code null} on clean EOF.
     */
    public RespValue readValue() throws IOException {
        int prefix = readByteOrEof();
        if (prefix == -1) {
            return null;
        }
        return switch (prefix) {
            case '+' -> RespValue.simpleString(readLine());
            case '-' -> RespValue.error(readLine());
            case ':' -> RespValue.integer(Long.parseLong(readLine()));
            case '$' -> readBulkString();
            case '*' -> readArray();
            default -> throw new IOException("Unsupported RESP prefix byte: " + (char) prefix);
        };
    }

    /**
     * Reads a bulk-encoded raw payload without a trailing CRLF (used for RDB full resync).
     */
    public byte[] readRdbPayload() throws IOException {
        int prefix = readByteOrEof();
        if (prefix != '$') {
            throw new IOException("Expected '$' for RDB payload, got: " + (char) prefix);
        }
        int length = Integer.parseInt(readLine());
        if (length < 0) {
            throw new IOException("Invalid RDB payload length: " + length);
        }
        return readExactBytes(length);
    }

    /**
     * Reads a RESP2 command (either an array of bulk strings or an inline command).
     * Returns {@code null} on clean EOF.
     */
    public ParsedCommand readCommand() throws IOException {
        long startOffset = bytesRead;
        int prefix = readByteOrEof();
        if (prefix == -1) {
            return null;
        }
        List<String> args;
        if (prefix == '*') {
            RespValue array = readArray();
            if (array.isNull() || array.asArray().isEmpty()) {
                return new ParsedCommand(List.of(), (int) (bytesRead - startOffset));
            }
            args = new ArrayList<>(array.asArray().size());
            for (RespValue elem : array.asArray()) {
                args.add(elem.asString());
            }
        } else {
            // Inline command support (useful for telnet / nc debugging)
            String rest = readLine();
            String fullLine = ((char) prefix) + rest;
            String trimmed = fullLine.trim();
            if (trimmed.isEmpty()) {
                return new ParsedCommand(List.of(), (int) (bytesRead - startOffset));
            }
            args = List.of(trimmed.split("\\s+"));
        }
        return new ParsedCommand(args, (int) (bytesRead - startOffset));
    }

    private RespValue readBulkString() throws IOException {
        int length = Integer.parseInt(readLine());
        if (length == -1) {
            return RespValue.NULL_BULK;
        }
        if (length < -1) {
            throw new IOException("Invalid bulk string length: " + length);
        }
        byte[] data = readExactBytes(length);
        expectCrlf();
        return RespValue.bulkBytes(data);
    }

    private RespValue readArray() throws IOException {
        int count = Integer.parseInt(readLine());
        if (count == -1) {
            return RespValue.NULL_ARRAY;
        }
        if (count < -1) {
            throw new IOException("Invalid array length: " + count);
        }
        List<RespValue> elements = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            RespValue item = readValue();
            if (item == null) {
                throw new EOFException("Unexpected EOF while reading RESP array element " + i);
            }
            elements.add(item);
        }
        return RespValue.array(elements);
    }

    private int readByteOrEof() throws IOException {
        int b = in.read();
        if (b != -1) {
            bytesRead++;
        }
        return b;
    }

    private int readRequiredByte() throws IOException {
        int b = readByteOrEof();
        if (b == -1) {
            throw new EOFException("Unexpected EOF");
        }
        return b;
    }

    private byte[] readExactBytes(int length) throws IOException {
        byte[] buffer = new byte[length];
        int offset = 0;
        while (offset < length) {
            int read = in.read(buffer, offset, length - offset);
            if (read == -1) {
                throw new EOFException("Unexpected EOF while reading " + length + " bytes");
            }
            offset += read;
            bytesRead += read;
        }
        return buffer;
    }

    private String readLine() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        while (true) {
            int b = readRequiredByte();
            if (b == '\r') {
                int next = readRequiredByte();
                if (next != '\n') {
                    throw new IOException("Expected '\\n' after '\\r' in RESP line");
                }
                return out.toString(StandardCharsets.UTF_8);
            }
            out.write(b);
        }
    }

    private void expectCrlf() throws IOException {
        int r = readRequiredByte();
        int n = readRequiredByte();
        if (r != '\r' || n != '\n') {
            throw new IOException("Expected CRLF terminator after bulk string");
        }
    }

    public record ParsedCommand(List<String> args, int byteLength) {
        public boolean isEmpty() {
            return args.isEmpty();
        }
    }
}
