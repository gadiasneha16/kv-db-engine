# KV DB Engine (Java 21 WAL + LSM)

A lightweight, dependency-free key-value storage engine in Java 21 featuring a CRC32-verified Write-Ahead Log (WAL), in-memory MemTable, immutable SSTables, tombstone deletes, and compaction.

## Architecture & Read/Write Path

- **Write path (`put` / `delete`)**: Assigns a sequence number, appends a `Record` (`PUT` / `DEL`) to `wal.log`, updates the `MemTable`, and flushes to an `sst-*.db` file once `flushThreshold` is reached.
- **Read path (`get`)**: Checks the active `MemTable` first, then scans SSTables from newest to oldest. Tombstones shadow older values and return `Optional.empty()`.
- **Crash recovery (`recoverFromWal`)**: Opens existing `sst-*.db` files in sorted order, replays `wal.log` via `recoverAndTruncate()`, rebuilds the `MemTable`, and rotates the WAL after flushes.
- **Compaction (`compactAll`)**: Flushes pending writes and merges SSTables via `Compactor.compact(...)` (with optional tombstone dropping).

## Project Structure

src/main/java/com/sneha/kvdb/
├── engine/
│   ├── KvEngine.java
│   └── SmokeTest.java
├── memtable/
│   └── MemTable.java
├── sstable/
│   ├── Compactor.java
│   └── SSTable.java
└── wal/
    ├── Record.java
    └── WalLog.java

## Build & Run

Requires JDK 21 (no external build tool or dependencies required):

rm -rf out && mkdir -p out
javac --release 21 -d out $(find src/main/java -name "*.java")
java -cp out com.sneha.kvdb.engine.SmokeTest

Expected output:

user:1 -> Sneha Gadia
role   -> <deleted>

## Current Limitations & Future Work

- Single-node, in-process engine (no network layer or client protocol yet).
- Full-table compaction (`compactAll`) rather than leveled/size-tiered background compaction.
- No Bloom filters, block cache, or checksum verification on SSTable reads yet.
