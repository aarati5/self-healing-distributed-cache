package com.aarati.selfheal;

import java.net.http.HttpClient;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Simple all-to-all heartbeat / gossip failure detector (req 04).
 *
 * Every {heartbeatIntervalMs} this node pings every other known peer's
 * /internal/heartbeat endpoint, piggy-backing its own membership snapshot
 * on the request and merging whatever snapshot comes back on the response.
 * That piggy-backed exchange is the "gossip" part: knowledge of a failure
 * (or a recovery) spreads to the whole cluster within a couple of rounds,
 * not just to the node that happened to notice it first.
 *
 * A node is marked DEAD after {deadThreshold} consecutive missed
 * heartbeats, and flipped back to ALIVE (with a bumped incarnation number)
 * the moment a heartbeat to it succeeds again.
 */
public class Membership {

    private final String selfId;
    private final Map<String, NodeInfo> members = new ConcurrentHashMap<>();
    private final HttpClient http;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    private final int heartbeatIntervalMs;
    private final int deadThreshold;

    public Membership(String selfId, String selfHost, int selfPort,
                       int heartbeatIntervalMs, int deadThreshold) {
        this.selfId = selfId;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.deadThreshold = deadThreshold;
        this.http = HttpClient.newBuilder()
                .connectTimeout(java.time.Duration.ofMillis(Math.max(300, heartbeatIntervalMs / 2)))
                .build();
        NodeInfo self = new NodeInfo(selfId, selfHost, selfPort);
        self.markAlive();
        members.put(selfId, self);
    }

    public void addPeer(String id, String host, int port) {
        members.putIfAbsent(id, new NodeInfo(id, host, port));
    }

    public String getSelfId() {
        return selfId;
    }

    public Collection<NodeInfo> allMembers() {
        return members.values();
    }

    public List<String> aliveIds() {
        List<String> ids = new ArrayList<>();
        for (NodeInfo n : members.values()) {
            if (n.isAlive()) ids.add(n.id);
        }
        Collections.sort(ids);
        return ids;
    }

    public NodeInfo get(String id) {
        return members.get(id);
    }

    public boolean isAlive(String id) {
        NodeInfo n = members.get(id);
        return n != null && n.isAlive();
    }

    /** Encode our current view as "id,host,port,STATE,incarnation;id,host,port,STATE,incarnation;..." */
    public String encodeSnapshot() {
        StringBuilder sb = new StringBuilder();
        for (NodeInfo n : members.values()) {
            if (sb.length() > 0) sb.append(';');
            sb.append(n.id).append(',').append(n.host).append(',').append(n.port)
                    .append(',').append(n.getState()).append(',').append(n.getIncarnation());
        }
        return sb.toString();
    }

    /** Merge a peer's snapshot into our own view, newest incarnation per node wins. */
    public void mergeSnapshot(String snapshot) {
        if (snapshot == null || snapshot.isEmpty()) return;
        for (String entry : snapshot.split(";")) {
            if (entry.isBlank()) continue;
            String[] parts = entry.split(",");
            if (parts.length != 5) continue;
            String id = parts[0];
            String host = parts[1];
            int port = Integer.parseInt(parts[2]);
            NodeInfo.State state = NodeInfo.State.valueOf(parts[3]);
            long incarnation = Long.parseLong(parts[4]);

            if (id.equals(selfId)) continue; // never let gossip override our own state
            NodeInfo existing = members.computeIfAbsent(id, k -> new NodeInfo(id, host, port));
            existing.mergeFrom(state, incarnation);
        }
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::heartbeatRound, heartbeatIntervalMs,
                heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    private void heartbeatRound() {
        String mySnapshot = encodeSnapshot();
        for (NodeInfo peer : members.values()) {
            if (peer.id.equals(selfId)) continue;
            pingPeer(peer, mySnapshot);
        }
    }

    private void pingPeer(NodeInfo peer, String mySnapshot) {
        try {
            String url = peer.baseUrl() + "/internal/heartbeat?from=" + selfId;
            var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .timeout(java.time.Duration.ofMillis(heartbeatIntervalMs))
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(mySnapshot))
                    .build();
            var response = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 200) {
                peer.markAlive();
                mergeSnapshot(response.body());
            } else {
                peer.recordMissedHeartbeat(deadThreshold);
            }
        } catch (Exception e) {
            peer.recordMissedHeartbeat(deadThreshold);
        }
    }
}
