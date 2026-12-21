package com.adarsh.redis.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RespCodecTest {

    @Test
    void roundTripSimpleStringErrorAndInteger() throws IOException {
        assertEquals(RespValue.PONG, parse("+PONG\r\n"));
        assertEquals(RespValue.error("ERR boom"), parse("-ERR boom\r\n"));
        assertEquals(RespValue.integer(42), parse(":42\r\n"));
        assertEquals(RespValue.NULL_BULK, parse("$-1\r\n"));
        assertEquals(RespValue.NULL_ARRAY, parse("*-1\r\n"));
    }

    @Test
    void serializeAndParseCommandArray() throws IOException {
        byte[] wire = RespSerializer.serializeCommand("SET", "name", "Adarsh", "PX", "5000");
        RespParser parser = new RespParser(new ByteArrayInputStream(wire));
        RespParser.ParsedCommand cmd = parser.readCommand();

        assertNotNull(cmd);
        assertEquals(List.of("SET", "name", "Adarsh", "PX", "5000"), cmd.args());
        assertEquals(wire.length, cmd.byteLength());
    }

    @Test
    void parseInlineCommand() throws IOException {
        RespParser parser = new RespParser(
                new ByteArrayInputStream("PING hello\r\n".getBytes(StandardCharsets.UTF_8)));
        RespParser.ParsedCommand cmd = parser.readCommand();
        assertNotNull(cmd);
        assertEquals(List.of("PING", "hello"), cmd.args());
    }

    @Test
    void roundTripRdbBinaryPayload() throws IOException {
        byte[] payload = new byte[]{0x52, 0x45, 0x44, 0x49, 0x53, 0x00, 0x01};
        byte[] wire = RespSerializer.serializeRdbPayload(payload);
        RespParser parser = new RespParser(new ByteArrayInputStream(wire));
        assertArrayEquals(payload, parser.readRdbPayload());
    }

    @Test
    void binarySafeBulkStringWithCrlfAndNulls() throws IOException {
        byte[] binary = new byte[]{0x00, 0x0d, 0x0a, (byte) 0xff, 0x42};
        byte[] wire = RespSerializer.serialize(RespValue.bulkBytes(binary));
        RespParser parser = new RespParser(new ByteArrayInputStream(wire));
        assertArrayEquals(binary, parser.readValue().asBytes());

        byte[] nullWire = RespSerializer.serialize(RespValue.NULL_BULK);
        assertEquals(RespValue.NULL_BULK, new RespParser(new ByteArrayInputStream(nullWire)).readValue());
    }

    @Test
    void parsePipelinedCommandsFromFragmentedStream() throws IOException {
        byte[] cmd1 = RespSerializer.serializeCommand("SET", "a", "1");
        byte[] cmd2 = RespSerializer.serializeCommand("GET", "a");
        byte[] combined = new byte[cmd1.length + cmd2.length];
        System.arraycopy(cmd1, 0, combined, 0, cmd1.length);
        System.arraycopy(cmd2, 0, combined, cmd1.length, cmd2.length);

        // Simulate 1-byte-at-a-time fragmented TCP stream
        java.io.InputStream oneByteStream = new ByteArrayInputStream(combined) {
            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(len, 1));
            }
        };
        RespParser parser = new RespParser(oneByteStream);
        RespParser.ParsedCommand first = parser.readCommand();
        RespParser.ParsedCommand second = parser.readCommand();

        assertNotNull(first);
        assertNotNull(second);
        assertEquals(List.of("SET", "a", "1"), first.args());
        assertEquals(List.of("GET", "a"), second.args());
        assertNull(parser.readCommand());
    }

    private RespValue parse(String raw) throws IOException {
        return new RespParser(new ByteArrayInputStream(raw.getBytes(StandardCharsets.UTF_8))).readValue();
    }
}
