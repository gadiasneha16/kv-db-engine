package com.sneha.kvdb.sstable;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

public final class SSTable {
    public record Entry(String key, String value, long seq, boolean tombstone) {}

    private final Path path;
    private final NavigableMap<String, Entry> index = new TreeMap<>();

    private SSTable(Path path) {
        this.path = path;
    }

    public static SSTable write(Path path, Map<String, Entry> entries) throws IOException {
        Files.createDirectories(path.getParent());
        NavigableMap<String, Entry> sorted = new TreeMap<>(entries);

        try (DataOutputStream out = new DataOutputStream(
                new BufferedOutputStream(Files.newOutputStream(path)))) {
            out.writeInt(0x53535431); // "SST1"
            out.writeInt(sorted.size());
            for (Entry e : sorted.values()) {
                out.writeUTF(e.key());
                out.writeLong(e.seq());
                out.writeBoolean(e.tombstone());
                out.writeUTF(e.value() == null ? "" : e.value());
            }
        }
        return open(path);
    }

    public static SSTable open(Path path) throws IOException {
        SSTable table = new SSTable(path);
        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(Files.newInputStream(path)))) {
            int magic = in.readInt();
            if (magic != 0x53535431) {
                throw new IOException("Invalid SSTable magic in " + path);
            }
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                String key = in.readUTF();
                long seq = in.readLong();
                boolean tombstone = in.readBoolean();
                String value = in.readUTF();
                table.index.put(key, new Entry(key, tombstone ? null : value, seq, tombstone));
            }
        } catch (EOFException e) {
            throw new IOException("Truncated SSTable: " + path, e);
        }
        return table;
    }

    public Entry get(String key) {
        return index.get(key);
    }

    public List<Entry> entries() {
        return new ArrayList<>(index.values());
    }

    public Path path() {
        return path;
    }
}
