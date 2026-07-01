package com.aarati.selfheal;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;

/** Small wrapper around java.net.http.HttpClient for internal node-to-node RPCs. */
public class HttpUtil {

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(800))
            .build();

    public static class Result {
        public final int status;
        public final String body;
        Result(int status, String body) { this.status = status; this.body = body; }
        public boolean ok() { return status >= 200 && status < 300; }
    }

    public static Optional<Result> put(String url, String body, int timeoutMs) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .PUT(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
            return Optional.of(new Result(resp.statusCode(), resp.body()));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    /** Returns empty if the call threw (timeout, connection refused, node down, etc). */
    public static Optional<Result> post(String url, String body, int timeoutMs) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
            return Optional.of(new Result(resp.statusCode(), resp.body()));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    public static Optional<Result> get(String url, int timeoutMs) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .GET()
                    .build();
            HttpResponse<String> resp = CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
            return Optional.of(new Result(resp.statusCode(), resp.body()));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    public static Optional<Result> delete(String url, int timeoutMs) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .DELETE()
                    .build();
            HttpResponse<String> resp = CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
            return Optional.of(new Result(resp.statusCode(), resp.body()));
        } catch (Exception e) {
            return Optional.empty();
        }
    }
}
