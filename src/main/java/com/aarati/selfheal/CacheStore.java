package com.aarati.selfheal;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** One cached value plus its absolute expiry timestamp (0 = never expires). */
class CacheEntry {
    final String value;
    final long expiryAtMillis;

    CacheEntry(String value, long expiryAtMillis) {
        this.value = value;
        this.expiryAtMillis = expiryAtMillis;
    }

    boolean isExpired(long nowMillis) {
        return expiryAtMillis != 0 && nowMillis >= expiryAtMillis;
    }
}

/**
 * Local, in-memory, thread-safe key/value store for this node with
 * TTL-based expiry (req 06). The expiry timestamp is always stored and
 * replicated as an *absolute* epoch millis value (never a relative
 * duration), so every replica of a key expires at the same instant
 * regardless of which node it was written through or when the copy
 * arrived on a replica.
 */
public class CacheStore {

    private final Map<String, CacheEntry> data = new ConcurrentHashMap<>();
    private final ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor();

    public CacheStore() {
        sweeper.scheduleWithFixedDelay(this::sweepExpired, 1, 1, TimeUnit.SECONDS);
    }

    public void put(String key, String value, long expiryAtMillis) {
        data.put(key, new CacheEntry(value, expiryAtMillis));
    }

    /** Returns the value, or null if absent/expired. */
    public String get(String key) {
        CacheEntry e = data.get(key);
        if (e == null) return null;
        if (e.isExpired(System.currentTimeMillis())) {
            data.remove(key);
            return null;
        }
        return e.value;
    }

    public long expiryOf(String key) {
        CacheEntry e = data.get(key);
        return e == null ? -1 : e.expiryAtMillis;
    }

    public void delete(String key) {
        data.remove(key);
    }

    public boolean contains(String key) {
        return get(key) != null;
    }

    /** Snapshot of local keys, safe to iterate while writes continue concurrently. */
    public Iterable<String> keys() {
        return data.keySet();
    }

    public int size() {
        return data.size();
    }

    private void sweepExpired() {
        long now = System.currentTimeMillis();
        data.entrySet().removeIf(e -> e.getValue().isExpired(now));
    }

    public void stop() {
        sweeper.shutdownNow();
    }
}
