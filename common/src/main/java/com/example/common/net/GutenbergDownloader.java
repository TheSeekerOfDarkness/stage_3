package com.example.common.net;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Downloads books from Project Gutenberg or a configured local mirror template with retries
 * and an actively cancelled complete-body HTTP deadline.
 */
public class GutenbergDownloader {
    public static final String DEFAULT_URL_TEMPLATE = "https://www.gutenberg.org/cache/epub/%d/pg%d.txt";
    public static final String DEFAULT_USER_AGENT = "ULPGC-BigData-Bot/1.0 (Educational Search Engine)";

    private static final ScheduledExecutorService DEADLINE_SCHEDULER = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "http-body-deadline-watchdog");
        t.setDaemon(true);
        return t;
    });

    private final String urlTemplate;
    private final HttpClient client;
    private final Duration requestTimeout;
    private final int maxRetries;
    private final long backoffBaseMs;

    public static class BookNotFoundException extends Exception {
        public BookNotFoundException(String message) {
            super(message);
        }
    }

    public static class DownloaderException extends Exception {
        private final int statusCode;

        public DownloaderException(String message, int statusCode, Throwable cause) {
            super(message, cause);
            this.statusCode = statusCode;
        }

        public DownloaderException(String message, int statusCode) {
            super(message);
            this.statusCode = statusCode;
        }

        public int getStatusCode() {
            return statusCode;
        }
    }

    public GutenbergDownloader() {
        this(
            System.getenv().getOrDefault("GUTENBERG_URL_TEMPLATE", DEFAULT_URL_TEMPLATE),
            HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build(),
            Duration.ofSeconds(15),
            3,
            300
        );
    }

    public GutenbergDownloader(String urlTemplate, HttpClient client, Duration requestTimeout,
                               int maxRetries, long backoffBaseMs) {
        this.urlTemplate = urlTemplate;
        this.client = client;
        this.requestTimeout = requestTimeout;
        this.maxRetries = maxRetries;
        this.backoffBaseMs = backoffBaseMs;
    }

    public String download(int bookId) throws BookNotFoundException, DownloaderException {
        String url;
        if (urlTemplate.contains("%d") && urlTemplate.indexOf("%d") != urlTemplate.lastIndexOf("%d")) {
            url = String.format(urlTemplate, bookId, bookId);
        } else if (urlTemplate.contains("%d")) {
            url = String.format(urlTemplate, bookId);
        } else {
            url = urlTemplate + "/" + bookId;
        }
        return downloadFromUrl(url, bookId);
    }

    public String downloadFromUrl(String url, int bookId) throws BookNotFoundException, DownloaderException {
        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .timeout(requestTimeout)
            .header("User-Agent", DEFAULT_USER_AGENT)
            .build();

        Exception lastException = null;
        int lastStatusCode = 0;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                BoundedResponse response = sendWithCompleteBodyDeadline(request, requestTimeout);
                int status = response.statusCode;

                if (status == 200) {
                    return response.body;
                }

                if (status == 404) {
                    throw new BookNotFoundException("Book " + bookId + " not found at " + url + " (HTTP 404)");
                }

                lastStatusCode = status;
                lastException = new IOException("Server responded with HTTP " + status);

                if (status >= 400 && status < 500 && status != 429) {
                    break;
                }
            } catch (BookNotFoundException e) {
                throw e;
            } catch (HttpTimeoutException e) {
                lastStatusCode = 504;
                lastException = e;
            } catch (IOException | InterruptedException e) {
                lastStatusCode = 502;
                lastException = e;
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            if (attempt < maxRetries && backoffBaseMs > 0) {
                try {
                    Thread.sleep(backoffBaseMs * attempt);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        String msg = "Failed to download book " + bookId + " after " + maxRetries + " attempts: "
            + (lastException != null ? lastException.getMessage() : "HTTP " + lastStatusCode);
        throw new DownloaderException(msg, lastStatusCode != 0 ? lastStatusCode : 502, lastException);
    }

    private static final class BoundedResponse {
        final int statusCode;
        final String body;

        BoundedResponse(int statusCode, String body) {
            this.statusCode = statusCode;
            this.body = body;
        }
    }

    private BoundedResponse sendWithCompleteBodyDeadline(HttpRequest request, Duration deadline)
            throws IOException, InterruptedException {
        long timeoutMs = Math.max(1L, deadline.toMillis());
        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);

        AtomicBoolean timedOut = new AtomicBoolean(false);
        AtomicReference<InputStream> streamRef = new AtomicReference<>();
        CompletableFuture<HttpResponse<InputStream>> future =
            client.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

        ScheduledFuture<?> watchdog = DEADLINE_SCHEDULER.schedule(() -> {
            timedOut.set(true);
            future.cancel(true);
            InputStream stream = streamRef.getAndSet(null);
            if (stream != null) {
                try {
                    stream.close();
                } catch (IOException ignored) {
                }
            }
        }, timeoutMs, TimeUnit.MILLISECONDS);

        try {
            long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNs - System.nanoTime()));
            HttpResponse<InputStream> response = future.get(remainingMs, TimeUnit.MILLISECONDS);
            InputStream in = response.body();
            if (in == null) {
                return new BoundedResponse(response.statusCode(), "");
            }
            streamRef.set(in);
            if (timedOut.get()) {
                closeStream(streamRef);
                throw new HttpTimeoutException("Complete-body HTTP deadline exceeded (" + timeoutMs + "ms)");
            }

            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            byte[] chunk = new byte[8192];
            int read;
            while ((read = in.read(chunk)) != -1) {
                if (timedOut.get() || System.nanoTime() > deadlineNs) {
                    timedOut.set(true);
                    closeStream(streamRef);
                    throw new HttpTimeoutException("Complete-body HTTP deadline exceeded (" + timeoutMs + "ms)");
                }
                buffer.write(chunk, 0, read);
            }
            if (timedOut.get()) {
                throw new HttpTimeoutException("Complete-body HTTP deadline exceeded (" + timeoutMs + "ms)");
            }
            return new BoundedResponse(response.statusCode(), buffer.toString(StandardCharsets.UTF_8));
        } catch (TimeoutException | CancellationException e) {
            future.cancel(true);
            closeStream(streamRef);
            throw new HttpTimeoutException("Complete-body HTTP deadline exceeded (" + timeoutMs + "ms)");
        } catch (ExecutionException e) {
            closeStream(streamRef);
            Throwable cause = e.getCause();
            if (timedOut.get() || cause instanceof HttpTimeoutException) {
                throw new HttpTimeoutException(
                    cause != null && cause.getMessage() != null
                        ? cause.getMessage()
                        : "Complete-body HTTP deadline exceeded (" + timeoutMs + "ms)"
                );
            }
            if (cause instanceof IOException io) {
                throw io;
            }
            throw new IOException("HTTP request failed", cause);
        } catch (IOException e) {
            if (timedOut.get()) {
                throw new HttpTimeoutException("Complete-body HTTP deadline exceeded (" + timeoutMs + "ms)");
            }
            throw e;
        } finally {
            watchdog.cancel(false);
            future.cancel(true);
            closeStream(streamRef);
        }
    }

    private static void closeStream(AtomicReference<InputStream> streamRef) {
        InputStream stream = streamRef.getAndSet(null);
        if (stream != null) {
            try {
                stream.close();
            } catch (IOException ignored) {
            }
        }
    }
}
