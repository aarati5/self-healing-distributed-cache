package com.aarati.selfheal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/**
 * Consistent hashing ring (req 02) with virtual nodes for even key
 * distribution. Rebuilt cheaply from the current membership on every
 * lookup so that node join/leave only reshuffles a small fraction of keys
 * (the whole point of consistent hashing over naive modulo hashing).
 */
public class HashRing {

    private static final int VIRTUAL_NODES_PER_PHYSICAL_NODE = 150;

    private final NavigableMap<Long, String> ring = new TreeMap<>();

    public HashRing(Collection<String> aliveNodeIds) {
        for (String nodeId : aliveNodeIds) {
            for (int v = 0; v < VIRTUAL_NODES_PER_PHYSICAL_NODE; v++) {
                long h = hash(nodeId + "#vn" + v);
                ring.put(h, nodeId);
            }
        }
    }

    /**
     * Walk the ring clockwise starting at hash(key), collecting up to
     * {replicationFactor} *distinct physical* node ids. This list is
     * [primary, replica1, replica2, ...] in priority order.
     */
    public List<String> getOwners(String key, int replicationFactor) {
        List<String> owners = new ArrayList<>();
        if (ring.isEmpty()) return owners;

        long h = hash(key);
        NavigableMap<Long, String> tail = ring.tailMap(h, true);
        Iterator<String> it = concatIterator(tail.values().iterator(), ring.values().iterator());

        while (it.hasNext() && owners.size() < replicationFactor) {
            String candidate = it.next();
            if (!owners.contains(candidate)) {
                owners.add(candidate);
            }
        }
        return owners;
    }

    private static <T> Iterator<T> concatIterator(Iterator<T> first, Iterator<T> wrapAround) {
        List<T> combined = new ArrayList<>();
        first.forEachRemaining(combined::add);
        wrapAround.forEachRemaining(combined::add);
        return combined.iterator();
    }

    public static long hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            long h = 0;
            for (int i = 0; i < 8; i++) {
                h = (h << 8) | (digest[i] & 0xFF);
            }
            return h & Long.MAX_VALUE; // keep positive for readable ring printouts
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public int size() {
        return ring.size();
    }
}
