package com.sneha.kvdb.engine;

import java.nio.file.Path;

public final class SmokeTest {
    public static void main(String[] args) throws Exception {
        Path dir = Path.of("data/smoke-db");
        try (KvEngine db = new KvEngine(dir, 2)) {
            db.put("user:1", "Sneha");
            db.put("role", "SDE");
            db.put("user:1", "Sneha Gadia");
            db.delete("role");
            db.compactAll(true);
        }

        try (KvEngine reopened = new KvEngine(dir, 2)) {
            System.out.println("user:1 -> " + reopened.get("user:1").orElse("<missing>"));
            System.out.println("role   -> " + reopened.get("role").orElse("<deleted>"));
        }
    }
}
