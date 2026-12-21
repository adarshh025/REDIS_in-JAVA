package com.adarsh.redis.persistence;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;

/**
 * Storage backend abstraction for the AOF engine, enabling deterministic fault injection in tests.
 */
public interface AofStorage extends Closeable {

    void open(Path path) throws IOException;

    /**
     * Appends {@code bytes} completely. On failure, implementations should attempt to truncate
     * back to the pre-write offset so no partial command remains at the tail.
     */
    void writeFully(byte[] bytes) throws IOException;

    void flush(boolean includeMetadata) throws IOException;

    long size() throws IOException;

    /**
     * Atomically replaces the AOF file with {@code contents} and leaves storage open for appends.
     */
    void replaceAtomically(Path path, byte[] contents) throws IOException;

    boolean isOpen();
}
