package com.kvengine;

public record WalEntry(long seq, String key, String value, boolean tombstone) {}
