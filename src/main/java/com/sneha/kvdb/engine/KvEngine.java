package com.sneha.kvdb.engine;

import com.sneha.kvdb.memtable.MemTable;
import com.sneha.kvdb.sstable.Compactor;
import com.sneha.kvdb.sstable.SSTable;
import com.sneha.kvdb.wal.Record;
import com.sneha.kvdb.wal.WalLog;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

public final class KvEngine implements AutoCloseable {
    private final Path dataDir;
    private final Path walPath;
    private final int flushThreshold;
    private final AtomicLong seqGen = new AtomicLong(0);
    private final List<SSTable> sstables = new ArrayList<>();

    private WalLog wal;
    private MemTable memTable = new MemTable();
    private int memCount = 0;

    public KvEngine(Path dataDir, int flushThreshold) throws IOException {
        this.dataDir = dataDir;
        this.walPath = dataDir.resolve("wal.log");
        this.flushThreshold = Math.max(1, flushThreshold);
        Files.createDirectories(dataDir);
        loadExistingSSTables();
        recoverFromWal();
    }

    private void loadExistingSSTables() throws IOException {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dataDir, "sst-*.db")) {
            for (Path p : stream) {
                files.add(p);
            }
        }
        files.sort(Comparator.comparing(p -> p.getFileName().toString()));
        for (Path p : files) {
            sstables.add(SSTable.open(p));
        }
    }

    private void recoverFromWal() throws IOException {
        this.wal = new WalLog(walPath);
        List<Record> records = wal.recoverAndTruncate();
        for (Record r : records) {
            long seq = seqGen.incrementAndGet();
            if (r.type() == Record.DEL) {
                memTable.delete(r.key());
            } else {
                byte[] valBytes = r.value() == null ? new byte[0] : r.value();
                memTable.put(r.key(), valBytes);
            }
            memCount++;
            if (memCount >= flushThreshold) {
                flushWithSeq(seq);
            }
        }
    }

    public synchronized void put(String key, String value) throws IOException {
        long seq = seqGen.incrementAndGet();
        byte[] valBytes = value == null ? new byte[0] : value.getBytes(StandardCharsets.UTF_8);
        wal.append(new Record(Record.PUT, key, valBytes));
        memTable.put(key, valBytes);
        memCount++;
        if (memCount >= flushThreshold) {
            flushWithSeq(seq);
        }
    }

    public synchronized void delete(String key) throws IOException {
        long seq = seqGen.incrementAndGet();
        wal.append(new Record(Record.DEL, key, new byte[0]));
        memTable.delete(key);
        memCount++;
        if (memCount >= flushThreshold) {
            flushWithSeq(seq);
        }
    }

    public synchronized Optional<String> get(String key) {
        MemTable.Entry memEntry = memTable.get(key);
        if (memEntry != null) {
            if (memEntry.deleted()) {
                return Optional.empty();
            }
            return Optional.of(new String(memEntry.value(), StandardCharsets.UTF_8));
        }
        for (int i = sstables.size() - 1; i >= 0; i--) {
            SSTable.Entry e = sstables.get(i).get(key);
            if (e != null) {
                return e.tombstone() ? Optional.empty() : Optional.ofNullable(e.value());
            }
        }
        return Optional.empty();
    }

    public synchronized void flush() throws IOException {
        flushWithSeq(seqGen.get());
    }

    private void flushWithSeq(long seq) throws IOException {
        if (memTable.isEmpty()) {
            return;
        }
        NavigableMap<String, SSTable.Entry> snapshot = new TreeMap<>();
        for (Map.Entry<String, MemTable.Entry> e : memTable.snapshot().entrySet()) {
            MemTable.Entry val = e.getValue();
            String strVal = val.deleted() ? null : new String(val.value(), StandardCharsets.UTF_8);
            snapshot.put(e.getKey(), new SSTable.Entry(e.getKey(), strVal, seq, val.deleted()));
        }
        Path sstPath = dataDir.resolve(String.format("sst-%016d-%d.db", System.currentTimeMillis(), seq));
        sstables.add(SSTable.write(sstPath, snapshot));
        memTable.clear();
        memCount = 0;
        wal.close();
        Files.deleteIfExists(walPath);
        wal = new WalLog(walPath);
    }

    public synchronized void compactAll(boolean dropTombstones) throws IOException {
        flush();
        if (sstables.size() < 2) {
            return;
        }
        List<SSTable> newestFirst = new ArrayList<>();
        for (int i = sstables.size() - 1; i >= 0; i--) {
            newestFirst.add(sstables.get(i));
        }
        Path outPath = dataDir.resolve(String.format("sst-%016d-compacted.db", System.currentTimeMillis()));
        SSTable merged = Compactor.compact(newestFirst, outPath, dropTombstones);
        sstables.clear();
        sstables.add(merged);
    }

    @Override
    public synchronized void close() throws IOException {
        if (wal != null) {
            wal.close();
        }
    }
}
