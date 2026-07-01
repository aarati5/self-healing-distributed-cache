package com.aarati.selfheal;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Automatic, zero-downtime rebalancing (req 05).
 *
 * Every {intervalMs}, each node re-evaluates ITS OWN local keys against
 * the ring computed from the CURRENT alive membership:
 *
 *   - If this node is no longer one of the key's owners (e.g. a new node
 *     joined and now sits closer on the ring, or this node was replaced
 *     because the previous owner recovered), it PUSHES the key/value to
 *     whoever the current owners are, then deletes its own local copy
 *     once at least one push has succeeded.
 *
 *   - If this node IS still an owner, it also makes sure every other
 *     current owner has a copy (idempotent push) - this is what lets a
 *     brand-new node "pull" data without needing a separate handoff
 *     protocol: the existing owner pushes to it on the next tick.
 *
 * Because every owner set always has up to {replicationFactor} members,
 * and reads/writes fall back through the whole owner list, clients never
 * see a failed request while this reshuffling is happening in the
 * background - that's the "zero downtime" part.
 */
public class Rebalancer {

    private final Membership membership;
    private final CacheStore store;
    private final int replicationFactor;
    private final int intervalMs;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public Rebalancer(Membership membership, CacheStore store, int replicationFactor, int intervalMs) {
        this.membership = membership;
        this.store = store;
        this.replicationFactor = replicationFactor;
        this.intervalMs = intervalMs;
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::reconcile, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    private void reconcile() {
        try {
            HashRing ring = new HashRing(membership.aliveIds());
            String selfId = membership.getSelfId();

            for (String key : java.util.List.copyOf((java.util.Collection<String>)
                    java.util.stream.StreamSupport.stream(store.keys().spliterator(), false)
                            .collect(java.util.stream.Collectors.toList()))) {

                List<String> owners = ring.getOwners(key, replicationFactor);
                String value = store.get(key); // null if it expired mid-loop, skip
                if (value == null) continue;
                long expiryAt = store.expiryOf(key);

                if (!owners.contains(selfId)) {
                    // We no longer own this key at all - hand it off then drop it.
                    boolean pushedSomewhere = false;
                    for (String ownerId : owners) {
                        if (pushToNode(ownerId, key, value, expiryAt)) pushedSomewhere = true;
                    }
                    if (pushedSomewhere) {
                        store.delete(key);
                    }
                } else {
                    // Still an owner - make sure the other current owners have a copy too
                    // (heals a node that just joined, or a replica that fell behind).
                    for (String ownerId : owners) {
                        if (!ownerId.equals(selfId)) {
                            pushToNode(ownerId, key, value, expiryAt);
                        }
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("[rebalancer] reconcile pass failed: " + e.getMessage());
        }
    }

    private boolean pushToNode(String nodeId, String key, String value, long expiryAt) {
        NodeInfo target = membership.get(nodeId);
        if (target == null || !target.isAlive()) return false;
        String url = target.baseUrl() + "/internal/replicate?key="
                + java.net.URLEncoder.encode(key, java.nio.charset.StandardCharsets.UTF_8)
                + "&expiryAt=" + expiryAt;
        return HttpUtil.post(url, value, 1000).map(r -> r.ok()).orElse(false);
    }
}
