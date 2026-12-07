package com.example.worker.designa;

import com.example.worker.WorkerConfig;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import java.lang.reflect.Type;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Consul KV and Session-based distributed coordination for Design A crawl claims and publisher lock.
 * Crawl claims are backed by an ephemeral TTL session so crashed workers automatically relinquish claims.
 */
public class ConsulCoordinator implements LeaderElector {
    private static final Gson GSON = new Gson();
    private static final Type MAP_TYPE = new TypeToken<Map<String, Object>>() {}.getType();
    private static final String PUBLISHER_LOCK_KEY = "locks/design-a/publisher";

    private final WorkerConfig config;
    private final HttpClient httpClient;
    private volatile String sessionId;
    private volatile String crawlSessionId;
    private ScheduledExecutorService crawlRenewExecutor;

    public ConsulCoordinator(WorkerConfig config) {
        this(config, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build());
    }

    public ConsulCoordinator(WorkerConfig config, HttpClient httpClient) {
        this.config = config;
        this.httpClient = httpClient;
    }

    @Override
    public boolean tryClaimCrawl(int bookId, String workerId) {
        if (!config.consulEnabled) {
            return true;
        }
        String sid = ensureCrawlSession();
        if (sid == null) {
            return false;
        }
        String url = config.consulUrl + "/v1/kv/claims/crawl/" + bookId + "?acquire=" + sid;
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .PUT(HttpRequest.BodyPublishers.ofString(workerId, StandardCharsets.UTF_8))
                .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 200) {
                return "true".equalsIgnoreCase(resp.body().trim());
            }
            if (resp.statusCode() >= 400) {
                invalidateCrawlSession();
                String retrySid = ensureCrawlSession();
                if (retrySid != null) {
                    HttpRequest retryReq = HttpRequest.newBuilder()
                        .uri(URI.create(config.consulUrl + "/v1/kv/claims/crawl/" + bookId + "?acquire=" + retrySid))
                        .timeout(Duration.ofSeconds(3))
                        .PUT(HttpRequest.BodyPublishers.ofString(workerId, StandardCharsets.UTF_8))
                        .build();
                    HttpResponse<String> retryResp = httpClient.send(
                        retryReq, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
                    );
                    return retryResp.statusCode() == 200 && "true".equalsIgnoreCase(retryResp.body().trim());
                }
            }
            return false;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    @Override
    public void releaseCrawlClaim(int bookId, String workerId) {
        if (!config.consulEnabled) {
            return;
        }
        String url = config.consulUrl + "/v1/kv/claims/crawl/" + bookId;
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .DELETE()
                .build();
            httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public synchronized boolean tryAcquirePublisherLock() {
        if (!config.consulEnabled) {
            return true;
        }
        if (sessionId == null && !createPublisherSession()) {
            return false;
        }
        String url = config.consulUrl + "/v1/kv/" + PUBLISHER_LOCK_KEY + "?acquire=" + sessionId;
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .PUT(HttpRequest.BodyPublishers.ofString(config.workerId, StandardCharsets.UTF_8))
                .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 200 && "true".equalsIgnoreCase(resp.body().trim())) {
                return true;
            }
            if (resp.statusCode() >= 400) {
                sessionId = null;
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            sessionId = null;
        }
        return false;
    }

    @Override
    public synchronized boolean renewPublisherLock() {
        if (!config.consulEnabled) {
            return true;
        }
        if (sessionId == null) {
            return false;
        }
        if (renewSession(sessionId)) {
            return true;
        }
        sessionId = null;
        return false;
    }

    @Override
    public synchronized void releasePublisherLock() {
        if (!config.consulEnabled || sessionId == null) {
            sessionId = null;
            return;
        }
        destroySession(sessionId);
        sessionId = null;
    }

    @Override
    public String currentPublisherLeader() {
        if (!config.consulEnabled) {
            return config.workerId;
        }
        String url = config.consulUrl + "/v1/kv/" + PUBLISHER_LOCK_KEY + "?raw";
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .GET()
                .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                return resp.body().trim();
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
        return null;
    }

    @Override
    public synchronized void close() {
        if (crawlRenewExecutor != null) {
            crawlRenewExecutor.shutdownNow();
            crawlRenewExecutor = null;
        }
        if (config.consulEnabled && crawlSessionId != null) {
            destroySession(crawlSessionId);
        }
        crawlSessionId = null;
        releasePublisherLock();
    }

    private synchronized String ensureCrawlSession() {
        if (crawlSessionId != null) {
            return crawlSessionId;
        }
        String sid = createSession("design-a-crawl-" + config.workerId, "10s", "0s", "delete");
        if (sid == null) {
            return null;
        }
        crawlSessionId = sid;
        if (crawlRenewExecutor == null || crawlRenewExecutor.isShutdown()) {
            crawlRenewExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "consul-crawl-session-" + config.workerId);
                t.setDaemon(true);
                return t;
            });
            crawlRenewExecutor.scheduleAtFixedRate(() -> {
                String current = crawlSessionId;
                if (current != null && !renewSession(current)) {
                    invalidateCrawlSession();
                }
            }, 3L, 3L, TimeUnit.SECONDS);
        }
        return crawlSessionId;
    }

    private synchronized void invalidateCrawlSession() {
        crawlSessionId = null;
    }

    private boolean createPublisherSession() {
        String sid = createSession("design-a-publisher-" + config.workerId, "10s", "1s", "release");
        if (sid != null) {
            this.sessionId = sid;
            return true;
        }
        return false;
    }

    private String createSession(String name, String ttl, String lockDelay, String behavior) {
        String url = config.consulUrl + "/v1/session/create";
        String body = GSON.toJson(Map.of(
            "Name", name,
            "TTL", ttl,
            "LockDelay", lockDelay,
            "Behavior", behavior
        ));
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 200) {
                Map<String, Object> parsed = GSON.fromJson(resp.body(), MAP_TYPE);
                Object id = parsed != null ? parsed.get("ID") : null;
                if (id != null && !id.toString().isBlank()) {
                    return id.toString();
                }
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
        return null;
    }

    private boolean renewSession(String sid) {
        String url = config.consulUrl + "/v1/session/renew/" + sid;
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return resp.statusCode() == 200;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    private void destroySession(String sid) {
        String url = config.consulUrl + "/v1/session/destroy/" + sid;
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(3))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build();
            httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
