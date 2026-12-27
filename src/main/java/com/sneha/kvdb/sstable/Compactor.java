package com.sneha.kvdb.sstable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

public final class Compactor {
    private Compactor() {}

    public static SSTable compact(List<SSTable> tablesNewestFirst, Path outputPath, boolean dropTombstones)
            throws IOException {
        NavigableMap<String, SSTable.Entry> merged = new TreeMap<>();

        for (SSTable table : tablesNewestFirst) {
            for (SSTable.Entry entry : table.entries()) {
                SSTable.Entry existing = merged.get(entry.key());
                if (existing == null || entry.seq() > existing.seq()) {
                    merged.put(entry.key(), entry);
                }
            }
        }

        if (dropTombstones) {
            merged.entrySet().removeIf(e -> e.getValue().tombstone());
        }

        SSTable compacted = SSTable.write(outputPath, merged);
        for (SSTable table : tablesNewestFirst) {
            Files.deleteIfExists(table.path());
        }
        return compacted;
    }
}
