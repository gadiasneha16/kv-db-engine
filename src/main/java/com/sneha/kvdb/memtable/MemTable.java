package com.sneha.kvdb.memtable;

import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

public class MemTable {
    public record Entry(byte[] value, boolean deleted) {}

    private final ConcurrentSkipListMap<String, Entry> map = new ConcurrentSkipListMap<>();
    private final AtomicLong approxBytes = new AtomicLong(0);

    public void put(String key, byte[] value) {
        map.put(key, new Entry(value, false));
        approxBytes.addAndGet(key.length() + (value == null ? 0 : value.length) + 16L);
    }

    public void delete(String key) {
        map.put(key, new Entry(new byte[0], true));
        approxBytes.addAndGet(key.length() + 16L);
    }

    public Entry get(String key) {
        return map.get(key);
    }

    public NavigableMap<String, Entry> subMap(String start, String end) {
        return map.subMap(start, true, end, true);
    }

    public Map<String, Entry> snapshot() {
        return map;
    }

    public long approxBytes() {
        return approxBytes.get();
    }

    public boolean isEmpty() {
        return map.isEmpty();
    }

    public void clear() {
        map.clear();
        approxBytes.set(0);
    }
}
