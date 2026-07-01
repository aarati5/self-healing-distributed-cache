package com.aarati.selfheal;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * Exposes:
 *
 *  Client-facing API (any node can act as coordinator for any key):
 *    PUT    /cache/{key}?ttlMs=NNN     body = value
 *    GET    /cache/{key}
 *    DELETE /cache/{key}
 *    GET    /status                    human-readable cluster + local state dump
 *
 *  Internal cluster protocol (used by nodes to talk to each other):
 *    POST   /internal/heartbeat?from=ID   body = sender's membership snapshot
 *    POST   /internal/replicate?key=&expiryAt=   body = value  (store locally, no forwarding)
 *    GET    /internal/local?key=          local-only read (no forwarding)
 *    DELETE /internal/local?key=          local-only delete
 */
public class ApiServer {

    private final CacheStore store;
    private final Membership membership;
    private final int replicationFactor;
    private final int retryCount;
    private final HttpServer server;

    public ApiServer(int port, CacheStore store, Membership membership,
                      int replicationFactor, int retryCount) throws IOException {
        this.store = store;
        this.membership = membership;
        this.replicationFactor = replicationFactor;
        this.retryCount = retryCount;

        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/cache/", this::handleClientCache);
        server.createContext("/status", this::handleStatus);
        server.createContext("/internal/heartbeat", this::handleHeartbeat);
        server.createContext("/internal/replicate", this::handleReplicate);
        server.createContext("/internal/local", this::handleLocal);
        server.setExecutor(Executors.newCachedThreadPool());
    }

    public void start() {
        server.start();
    }

    public void stop() {
        server.stop(0);
    }

    // ---------------------------------------------------------------
    // Client-facing coordinator logic
    // ---------------------------------------------------------------

    private void handleClientCache(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath(); // /cache/{key}
        String key = URLDecoder.decode(path.substring("/cache/".length()), StandardCharsets.UTF_8);
        if (key.isBlank()) {
            respond(ex, 400, "missing key");
            return;
        }

        HashRing ring = new HashRing(membership.aliveIds());
        List<String> owners = ring.getOwners(key, replicationFactor);

        switch (ex.getRequestMethod()) {
            case "PUT" -> handlePut(ex, key, owners);
            case "GET" -> handleGet(ex, key, owners);
            case "DELETE" -> handleDelete(ex, key, owners);
            default -> respond(ex, 405, "method not allowed");
        }
    }

    private void handlePut(HttpExchange ex, String key, List<String> owners) throws IOException {
        String value = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        long ttlMs = queryLong(ex, "ttlMs", 0);
        long expiryAt = ttlMs > 0 ? System.currentTimeMillis() + ttlMs : 0;

        if (owners.isEmpty()) {
            respond(ex, 503, "no alive nodes to serve write");
            return;
        }

        int successCount = 0;
        for (String ownerId : owners) {
            if (writeToOwner(ownerId, key, value, expiryAt)) successCount++;
        }

        if (successCount > 0) {
            respond(ex, 200, "OK stored=" + successCount + "/" + owners.size() + " owners=" + owners);
        } else {
            respond(ex, 502, "all " + owners.size() + " owners unreachable");
        }
    }

    private boolean writeToOwner(String ownerId, String key, String value, long expiryAt) {
        if (ownerId.equals(membership.getSelfId())) {
            store.put(key, value, expiryAt);
            return true;
        }
        NodeInfo target = membership.get(ownerId);
        if (target == null || !target.isAlive()) return false;
        String url = target.baseUrl() + "/internal/replicate?key="
                + java.net.URLEncoder.encode(key, StandardCharsets.UTF_8) + "&expiryAt=" + expiryAt;
        // one configurable retry (req 07) on top of the normal owner-list fallback
        for (int attempt = 0; attempt <= retryCount; attempt++) {
            if (HttpUtil.post(url, value, 800).map(r -> r.ok()).orElse(false)) return true;
        }
        return false;
    }

    private void handleGet(HttpExchange ex, String key, List<String> owners) throws IOException {
        for (String ownerId : owners) {
            String value = readFromOwner(ownerId, key);
            if (value != null) {
                respond(ex, 200, value);
                return;
            }
        }
        respond(ex, 404, "not found (checked owners=" + owners + ")");
    }

    private String readFromOwner(String ownerId, String key) {
        if (ownerId.equals(membership.getSelfId())) {
            return store.get(key);
        }
        NodeInfo target = membership.get(ownerId);
        if (target == null || !target.isAlive()) return null;
        String url = target.baseUrl() + "/internal/local?key=" + java.net.URLEncoder.encode(key, StandardCharsets.UTF_8);
        for (int attempt = 0; attempt <= retryCount; attempt++) {
            var result = HttpUtil.get(url, 800);
            if (result.isPresent()) {
                return result.get().status == 200 ? result.get().body : null; // 404 = genuinely absent, don't retry same node
            }
            // empty = network failure/timeout, worth one retry before giving up on this owner
        }
        return null;
    }

    private void handleDelete(HttpExchange ex, String key, List<String> owners) throws IOException {
        for (String ownerId : owners) {
            if (ownerId.equals(membership.getSelfId())) {
                store.delete(key);
            } else {
                NodeInfo target = membership.get(ownerId);
                if (target != null && target.isAlive()) {
                    String url = target.baseUrl() + "/internal/local?key=" + java.net.URLEncoder.encode(key, StandardCharsets.UTF_8);
                    HttpUtil.delete(url, 800);
                }
            }
        }
        respond(ex, 200, "OK deleted from owners=" + owners);
    }

    // ---------------------------------------------------------------
    // Internal cluster protocol
    // ---------------------------------------------------------------

    private void handleHeartbeat(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            respond(ex, 405, "method not allowed");
            return;
        }
        String senderSnapshot = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        membership.mergeSnapshot(senderSnapshot);
        respond(ex, 200, membership.encodeSnapshot());
    }

    private void handleReplicate(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            respond(ex, 405, "method not allowed");
            return;
        }
        Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
        String key = URLDecoder.decode(q.getOrDefault("key", ""), StandardCharsets.UTF_8);
        long expiryAt = Long.parseLong(q.getOrDefault("expiryAt", "0"));
        String value = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        store.put(key, value, expiryAt);
        respond(ex, 200, "OK");
    }

    private void handleLocal(HttpExchange ex) throws IOException {
        Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
        String key = URLDecoder.decode(q.getOrDefault("key", ""), StandardCharsets.UTF_8);
        switch (ex.getRequestMethod()) {
            case "GET" -> {
                String value = store.get(key);
                if (value != null) respond(ex, 200, value);
                else respond(ex, 404, "not found");
            }
            case "DELETE" -> {
                store.delete(key);
                respond(ex, 200, "OK");
            }
            default -> respond(ex, 405, "method not allowed");
        }
    }

    private void handleStatus(HttpExchange ex) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("node: ").append(membership.getSelfId()).append('\n');
        sb.append("local key count: ").append(store.size()).append('\n');
        sb.append("members:\n");
        for (NodeInfo n : membership.allMembers()) {
            sb.append("  ").append(n).append('\n');
        }
        respond(ex, 200, sb.toString());
    }

    // ---------------------------------------------------------------
    // small helpers
    // ---------------------------------------------------------------

    private long queryLong(HttpExchange ex, String param, long defaultVal) {
        Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
        try {
            return q.containsKey(param) ? Long.parseLong(q.get(param)) : defaultVal;
        } catch (NumberFormatException e) {
            return defaultVal;
        }
    }

    private Map<String, String> parseQuery(String raw) {
        Map<String, String> map = new java.util.HashMap<>();
        if (raw == null || raw.isBlank()) return map;
        for (String pair : raw.split("&")) {
            int i = pair.indexOf('=');
            if (i > 0) {
                map.put(pair.substring(0, i), pair.substring(i + 1));
            }
        }
        return map;
    }

    private void respond(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}
