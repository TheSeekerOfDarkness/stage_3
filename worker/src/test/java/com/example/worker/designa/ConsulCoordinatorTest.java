package com.example.worker.designa;

import com.example.worker.WorkerConfig;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ConsulCoordinatorTest {

    @Test
    void claimsCrawlOnceAndManagesSessionLockedPublisherLeadership() throws Exception {
        Map<String, String> kvStore = new ConcurrentHashMap<>();
        Map<String, String> kvSessions = new ConcurrentHashMap<>();
        Set<String> validSessions = ConcurrentHashMap.newKeySet();
        AtomicInteger sessionSeq = new AtomicInteger(0);
        AtomicReference<String> lockHolder = new AtomicReference<>();
        AtomicReference<String> lockSession = new AtomicReference<>();

        HttpServer mockConsul = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockConsul.createContext("/v1/kv/claims/crawl/", exchange -> {
            String key = exchange.getRequestURI().getPath();
            if ("DELETE".equals(exchange.getRequestMethod())) {
                kvStore.remove(key);
                kvSessions.remove(key);
                byte[] resp = "true".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
                return;
            }
            String query = exchange.getRequestURI().getRawQuery();
            String body;
            try (InputStream is = exchange.getRequestBody()) {
                body = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            }
            String sid = (query != null && query.startsWith("acquire="))
                ? query.substring("acquire=".length())
                : "";
            boolean ok = validSessions.contains(sid) && kvStore.putIfAbsent(key, body) == null;
            if (ok) {
                kvSessions.put(key, sid);
            }
            byte[] resp = String.valueOf(ok).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });

        mockConsul.createContext("/v1/session/create", exchange -> {
            String sid = "sess-" + sessionSeq.incrementAndGet();
            validSessions.add(sid);
            byte[] resp = ("{\"ID\":\"" + sid + "\"}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });

        mockConsul.createContext("/v1/session/renew/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String sid = path.substring(path.lastIndexOf('/') + 1);
            boolean valid = validSessions.contains(sid);
            exchange.sendResponseHeaders(valid ? 200 : 404, -1);
            exchange.close();
        });

        mockConsul.createContext("/v1/session/destroy/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String sid = path.substring(path.lastIndexOf('/') + 1);
            validSessions.remove(sid);
            if (sid.equals(lockSession.get())) {
                lockHolder.set(null);
                lockSession.set(null);
            }
            kvSessions.entrySet().removeIf(e -> {
                if (sid.equals(e.getValue())) {
                    kvStore.remove(e.getKey());
                    return true;
                }
                return false;
            });
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });

        mockConsul.createContext("/v1/kv/locks/design-a/publisher", exchange -> {
            if ("GET".equals(exchange.getRequestMethod())) {
                String holder = lockHolder.get();
                if (holder == null) {
                    exchange.sendResponseHeaders(404, -1);
                    exchange.close();
                    return;
                }
                byte[] resp = holder.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
                return;
            }
            String body;
            try (InputStream is = exchange.getRequestBody()) {
                body = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            }
            String query = exchange.getRequestURI().getRawQuery();
            String sid = (query != null && query.startsWith("acquire="))
                ? query.substring("acquire=".length())
                : "";
            boolean acquired = validSessions.contains(sid) && lockHolder.compareAndSet(null, body);
            if (acquired) {
                lockSession.set(sid);
            }
            byte[] resp = String.valueOf(acquired).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });
        mockConsul.start();

        try {
            WorkerConfig c1 = WorkerConfig.fromMap(Map.of(
                "WORKER_ID", "w1",
                "CONSUL_ENABLED", "true",
                "CONSUL_URL", "http://127.0.0.1:" + mockConsul.getAddress().getPort()
            ));
            WorkerConfig c2 = WorkerConfig.fromMap(Map.of(
                "WORKER_ID", "w2",
                "CONSUL_ENABLED", "true",
                "CONSUL_URL", "http://127.0.0.1:" + mockConsul.getAddress().getPort()
            ));

            ConsulCoordinator coord1 = new ConsulCoordinator(c1);
            ConsulCoordinator coord2 = new ConsulCoordinator(c2);

            try {
                assertTrue(coord1.tryClaimCrawl(11, "w1"));
                assertFalse(coord2.tryClaimCrawl(11, "w2"));

                // Explicit release on error/completion allows another worker to claim
                coord1.releaseCrawlClaim(11, "w1");
                assertTrue(coord2.tryClaimCrawl(11, "w2"));

                // Session destruction (worker crash/shutdown) automatically deletes ephemeral crawl claim
                assertTrue(coord1.tryClaimCrawl(84, "w1"));
                assertFalse(coord2.tryClaimCrawl(84, "w2"));
                coord1.close();
                assertTrue(coord2.tryClaimCrawl(84, "w2"));

                ConsulCoordinator coord1Reborn = new ConsulCoordinator(c1);
                try {
                    assertTrue(coord1Reborn.tryAcquirePublisherLock());
                    assertTrue(coord1Reborn.renewPublisherLock());
                    assertEquals("w1", coord2.currentPublisherLeader());
                    assertFalse(coord2.tryAcquirePublisherLock());

                    coord1Reborn.releasePublisherLock();
                    assertNull(coord2.currentPublisherLeader());
                    assertTrue(coord2.tryAcquirePublisherLock());
                    assertEquals("w2", coord1Reborn.currentPublisherLeader());
                } finally {
                    coord1Reborn.close();
                }
            } finally {
                coord1.close();
                coord2.close();
            }
        } finally {
            mockConsul.stop(0);
        }
    }
}
