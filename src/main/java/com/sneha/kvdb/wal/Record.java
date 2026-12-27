package com.sneha.kvdb.wal;

public record Record(byte type, String key, byte[] value) {
    public static final byte PUT = 1;
    public static final byte DEL = 2;
}
