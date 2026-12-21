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

    private RespValue parse(String raw) throws IOException {
        return new RespParser(new ByteArrayInputStream(raw.getBytes(StandardCharsets.UTF_8))).readValue();
    }
}
