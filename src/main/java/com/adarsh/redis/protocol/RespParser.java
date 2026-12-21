package com.adarsh.redis.protocol;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Streaming RESP2 parser with exact byte counting and resource limits
 * (max line length, max bulk size, max array length, max nesting depth).
 */
public class RespParser {

    public static final int DEFAULT_MAX_LINE_BYTES = 64 * 1024;
    public static final int DEFAULT_MAX_BULK_BYTES = 16 * 1024 * 1024;
    public static final int DEFAULT_MAX_ARRAY_ELEMENTS = 1_000_000;
    public static final int DEFAULT_MAX_DEPTH = 16;

    private final InputStream in;
    private final int maxLineBytes;
    private final int maxBulkBytes;
    private final int maxArrayElements;
    private final int maxDepth;
    private long bytesRead;

    public RespParser(InputStream in) {
        this(in, DEFAULT_MAX_BULK_BYTES, DEFAULT_MAX_DEPTH);
    }

    public RespParser(InputStream in, int maxBulkBytes, int maxDepth) {
        this.in = in;
        this.maxLineBytes = DEFAULT_MAX_LINE_BYTES;
        this.maxBulkBytes = maxBulkBytes;
        this.maxArrayElements = DEFAULT_MAX_ARRAY_ELEMENTS;
        this.maxDepth = maxDepth;
        this.bytesRead = 0;
    }

    public long getBytesRead() {
        return bytesRead;
    }

    public void resetBytesRead() {
        this.bytesRead = 0;
    }

    /**
     * Reads the next RESP2 value, or returns null on clean EOF.
     */
    public RespValue readValue() throws IOException {
        return readValue(0);
    }

    private RespValue readValue(int depth) throws IOException {
        if (depth > maxDepth) {
            throw new IOException("ERR RESP array nesting depth exceeded limit (" + maxDepth + ")");
        }
        int prefix = readByteOrEof();
        if (prefix == -1) {
            return null;
        }
        return switch (prefix) {
            case '+' -> RespValue.simpleString(readLine());
            case '-' -> RespValue.error(readLine());
            case ':' -> RespValue.integer(parseLongStrict(readLine()));
            case '$' -> readBulkString();
            case '*' -> readArray(depth);
            default -> throw new IOException("Unsupported RESP prefix byte: " + (char) prefix);
        };
    }

    /**
     * Reads a bulk-encoded raw payload without a trailing CRLF (used for snapshot full resync).
     */
    public byte[] readRdbPayload() throws IOException {
        int prefix = readByteOrEof();
        if (prefix != '$') {
            throw new IOException("Expected '$' for snapshot payload, got: " + (char) prefix);
        }
        int length = parseIntStrict(readLine());
        if (length < 0 || length > Math.max(maxBulkBytes, 256 * 1024 * 1024)) {
            throw new IOException("Invalid snapshot payload length: " + length);
        }
        return readExactBytes(length);
    }

    /**
     * Reads a RESP2 command (either an array of bulk strings or an inline command).
     * Returns null on clean EOF.
     */
    public ParsedCommand readCommand() throws IOException {
        long startOffset = bytesRead;
        int prefix = readByteOrEof();
        if (prefix == -1) {
            return null;
        }
        List<String> args;
        if (prefix == '*') {
            RespValue array = readArray(0);
            if (array.isNull() || array.asArray().isEmpty()) {
                return new ParsedCommand(List.of(), (int) (bytesRead - startOffset));
            }
            args = new ArrayList<>(array.asArray().size());
            for (RespValue elem : array.asArray()) {
                if (elem.isNull()) {
                    throw new IOException("ERR Protocol error: null argument in command array");
                }
                args.add(elem.asString());
            }
        } else {
            String rest = readLine();
            String fullLine = ((char) prefix) + rest;
            String trimmed = fullLine.trim();
            if (trimmed.isEmpty()) {
                return new ParsedCommand(List.of(), (int) (bytesRead - startOffset));
            }
            args = splitInlineArgs(trimmed);
        }
        return new ParsedCommand(args, (int) (bytesRead - startOffset));
    }

    private static List<String> splitInlineArgs(String line) throws IOException {
        List<String> result = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inQuotes = false;
        char quoteChar = 0;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == '\\' && i + 1 < line.length()) {
                    cur.append(line.charAt(++i));
                } else if (c == quoteChar) {
                    inQuotes = false;
                } else {
                    cur.append(c);
                }
            } else {
                if (Character.isWhitespace(c)) {
                    if (cur.length() > 0) {
                        result.add(cur.toString());
                        cur.setLength(0);
                    }
                } else if (c == '"' || c == '\'') {
                    inQuotes = true;
                    quoteChar = c;
                } else {
                    cur.append(c);
                }
            }
        }
        if (inQuotes) {
            throw new IOException("ERR Protocol error: unbalanced quotes in inline request");
        }
        if (cur.length() > 0) {
            result.add(cur.toString());
        }
        return result;
    }

    private RespValue readBulkString() throws IOException {
        int length = parseIntStrict(readLine());
        if (length == -1) {
            return RespValue.NULL_BULK;
        }
        if (length < -1 || length > maxBulkBytes) {
            throw new IOException("ERR Protocol error: invalid bulk length " + length);
        }
        byte[] data = readExactBytes(length);
        expectCrlf();
        return RespValue.bulkBytes(data);
    }

    private RespValue readArray(int depth) throws IOException {
        int count = parseIntStrict(readLine());
        if (count == -1) {
            return RespValue.NULL_ARRAY;
        }
        if (count < -1 || count > maxArrayElements) {
            throw new IOException("ERR Protocol error: invalid multibulk length " + count);
        }
        List<RespValue> elements = new ArrayList<>(Math.min(count, 1024));
        for (int i = 0; i < count; i++) {
            RespValue item = readValue(depth + 1);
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
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(128, maxLineBytes));
        while (true) {
            int b = readRequiredByte();
            if (b == '\r') {
                int next = readRequiredByte();
                if (next != '\n') {
                    throw new IOException("Expected '\\n' after '\\r' in RESP line");
                }
                return out.toString(StandardCharsets.UTF_8);
            }
            if (out.size() >= maxLineBytes) {
                throw new IOException("ERR Protocol error: too big inline request");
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

    private static int parseIntStrict(String s) throws IOException {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            throw new IOException("ERR Protocol error: invalid integer '" + s + "'", e);
        }
    }

    private static long parseLongStrict(String s) throws IOException {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new IOException("ERR Protocol error: invalid integer '" + s + "'", e);
        }
    }

    public record ParsedCommand(List<String> args, int byteLength) {
        public boolean isEmpty() {
            return args.isEmpty();
        }
    }
}
