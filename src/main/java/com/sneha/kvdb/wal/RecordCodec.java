package com.sneha.kvdb.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

public final class RecordCodec {
    public static final int HEADER_SIZE = 1 + 4 + 4 + 4;

    public record DecodedRecord(Record record, long nextOffset) {}

    private RecordCodec() {}

    public static byte[] encode(Record rec) {
        byte[] keyBytes = rec.key().getBytes(StandardCharsets.UTF_8);
        byte[] valBytes = rec.value() == null ? new byte[0] : rec.value();

        CRC32 crc = new CRC32();
        crc.update(rec.type());
        crc.update(intToBytes(keyBytes.length));
        crc.update(intToBytes(valBytes.length));
        crc.update(keyBytes);
        crc.update(valBytes);

        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + keyBytes.length + valBytes.length);
        buf.put(rec.type());
        buf.putInt(keyBytes.length);
        buf.putInt(valBytes.length);
        buf.putInt((int) crc.getValue());
        buf.put(keyBytes);
        buf.put(valBytes);
        return buf.array();
    }

    public static DecodedRecord decodeAt(FileChannel channel, long offset) throws IOException {
        long fileSize = channel.size();
        if (offset + HEADER_SIZE > fileSize) {
            return null;
        }
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
        channel.position(offset);
        if (readFully(channel, header) < HEADER_SIZE) {
            return null;
        }
        header.flip();

        byte type = header.get();
        int keyLen = header.getInt();
        int valLen = header.getInt();
        int expectedCrc = header.getInt();

        if (keyLen < 0 || valLen < 0 || (type != Record.PUT && type != Record.DEL)) {
            return null;
        }
        long payloadSize = (long) keyLen + valLen;
        if (offset + HEADER_SIZE + payloadSize > fileSize) {
            return null;
        }

        ByteBuffer payload = ByteBuffer.allocate(keyLen + valLen);
        if (readFully(channel, payload) < keyLen + valLen) {
            return null;
        }
        payload.flip();

        byte[] keyBytes = new byte[keyLen];
        byte[] valBytes = new byte[valLen];
        payload.get(keyBytes);
        payload.get(valBytes);

        CRC32 crc = new CRC32();
        crc.update(type);
        crc.update(intToBytes(keyLen));
        crc.update(intToBytes(valLen));
        crc.update(keyBytes);
        crc.update(valBytes);

        if ((int) crc.getValue() != expectedCrc) {
            return null;
        }

        String key = new String(keyBytes, StandardCharsets.UTF_8);
        return new DecodedRecord(new Record(type, key, valBytes), offset + HEADER_SIZE + payloadSize);
    }

    private static int readFully(FileChannel channel, ByteBuffer buf) throws IOException {
        int total = 0;
        while (buf.hasRemaining()) {
            int n = channel.read(buf);
            if (n < 0) break;
            total += n;
        }
        return total;
    }

    private static byte[] intToBytes(int v) {
        return new byte[] {
            (byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v
        };
    }
}
