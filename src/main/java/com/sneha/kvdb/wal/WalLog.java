package com.sneha.kvdb.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

public class WalLog implements AutoCloseable {
    private final Path path;
    private final FileChannel channel;

    public WalLog(Path path) throws IOException {
        this.path = path;
        Files.createDirectories(path.getParent());
        this.channel = FileChannel.open(
            path,
            StandardOpenOption.CREATE,
            StandardOpenOption.READ,
            StandardOpenOption.WRITE
        );
    }

    public synchronized void append(Record record) throws IOException {
        byte[] encoded = RecordCodec.encode(record);
        ByteBuffer buf = ByteBuffer.wrap(encoded);
        channel.position(channel.size());
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
        channel.force(false);
    }

    public synchronized List<Record> recoverAndTruncate() throws IOException {
        List<Record> recovered = new ArrayList<>();
        long offset = 0;
        long size = channel.size();

        while (offset < size) {
            RecordCodec.DecodedRecord decoded = RecordCodec.decodeAt(channel, offset);
            if (decoded == null) {
                channel.truncate(offset);
                break;
            }
            recovered.add(decoded.record());
            offset = decoded.nextOffset();
        }
        return recovered;
    }

    public Path path() {
        return path;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
