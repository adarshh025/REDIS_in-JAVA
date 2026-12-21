package com.adarsh.redis.persistence;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * Default {@link AofStorage} backed by {@link FileChannel} with truncate-on-partial-write recovery
 * and atomic temp-file swap for AOF rewrites.
 */
public class FileChannelAofStorage implements AofStorage {

    private FileChannel channel;

    @Override
    public void open(Path path) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.channel = FileChannel.open(path,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND);
    }

    @Override
    public void writeFully(byte[] bytes) throws IOException {
        if (channel == null || !channel.isOpen()) {
            throw new ClosedChannelException();
        }
        long startPos = channel.size();
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        try {
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
        } catch (IOException e) {
            // Attempt to roll back any partially written bytes so no corrupt tail is left behind
            try {
                channel.truncate(startPos);
                channel.position(startPos);
            } catch (IOException ignored) {
                // Surface original write failure; recovery also detects truncated tails
            }
            throw e;
        }
    }

    @Override
    public void flush(boolean includeMetadata) throws IOException {
        if (channel == null || !channel.isOpen()) {
            throw new ClosedChannelException();
        }
        channel.force(includeMetadata);
    }

    @Override
    public long size() throws IOException {
        if (channel == null || !channel.isOpen()) {
            return 0L;
        }
        return channel.size();
    }

    @Override
    public void replaceAtomically(Path path, byte[] contents) throws IOException {
        Path tmp = path.resolveSibling(path.getFileName() + ".rewrite.tmp");
        Files.write(tmp, contents);
        if (channel != null && channel.isOpen()) {
            channel.close();
        }
        try {
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
        }
        channel = FileChannel.open(path,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND);
        channel.force(true);
    }

    @Override
    public boolean isOpen() {
        return channel != null && channel.isOpen();
    }

    @Override
    public void close() throws IOException {
        if (channel != null) {
            channel.close();
            channel = null;
        }
    }
}
