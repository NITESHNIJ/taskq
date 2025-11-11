package examples.webhook;

import com.taskq.core.*;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Fan-out pattern: broadcast a single event payload to N independent webhook endpoints.
 *
 * <p>Each endpoint gets its own {@link Task}, so failures and retries are isolated —
 * a slow or unavailable endpoint does not block delivery to the others.
 *
 * <p>Retry policy: 4 attempts, 3s base delay, 2x multiplier, 10% jitter.
 * Endpoints that fail all attempts land in the DLQ without affecting siblings.
 *
 * <pre>
 *   event payload
 *       │
 *       ├─► Task → endpoint A   (priority 8)
 *       ├─► Task → endpoint B   (priority 8)
 *       ├─► Task → endpoint C   (priority 8)
 *       └─► Task → endpoint D   (priority 8)
 * </pre>
 */
public class WebhookFanout {

    record WebhookPayload(String endpointUrl, String event, String data) {}

    private static final RetryPolicy WEBHOOK_RETRY = RetryPolicy.builder()
            .maxAttempts(4)
            .baseDelay(Duration.ofSeconds(3))
            .maxDelay(Duration.ofMinutes(5))
            .multiplier(2.0)
            .jitterFraction(0.1)
            .build();

    /** Fake endpoints — in a real app these would come from a subscription database. */
    private static final List<String> ENDPOINTS = List.of(
            "https://hooks.example.com/service-a",
            "https://hooks.example.com/service-b",
            "https://hooks.example.com/service-c",
            "https://hooks.example.com/service-d",
            "https://hooks.example.com/service-e"
    );

    public static void main(String[] args) throws Exception {
        String event     = "order.shipped";
        String payload   = "{\"orderId\":\"ORD-9921\",\"carrier\":\"FedEx\",\"tracking\":\"274899\"}";
        int    endpoints = ENDPOINTS.size();

        CountDownLatch done         = new CountDownLatch(endpoints);
        AtomicInteger  delivered    = new AtomicInteger(0);
        AtomicInteger  failedPerm   = new AtomicInteger(0);

        TaskQueue<WebhookPayload> queue = TaskQueue.<WebhookPayload>builder()
                .workerCount(endpoints)    // one worker per endpoint for true parallelism
                .build();
        queue.start();

        System.out.printf("Broadcasting '%s' to %d endpoints%n", event, endpoints);

        for (String url : ENDPOINTS) {
            String idempotencyKey = event + ":" + url + ":" + UUID.randomUUID();
            queue.enqueue(Task.<WebhookPayload>builder(WebhookPayload.class)
                    .priority(8)
                    .idempotencyKey(idempotencyKey)
                    .payload(new WebhookPayload(url, event, payload))
                    .retryPolicy(WEBHOOK_RETRY)
                    .handler((ctx, hook) -> {
                        if (ctx.isCancelled()) throw new InterruptedException("cancelled");
                        deliverWebhook(hook, ctx);
                        System.out.printf("[OK  ] delivered to %s%n", hook.endpointUrl());
                        delivered.incrementAndGet();
                        done.countDown();
                    })
                    .build());
        }

        boolean allDone = done.await(60, TimeUnit.SECONDS);
        System.out.printf("%nResult: delivered=%d, still-pending=%d%n",
                delivered.get(), endpoints - delivered.get() - failedPerm.get());

        if (!allDone) {
            System.out.printf("DLQ entries: %d%n", queue.deadLetterQueue().size());
            queue.deadLetterQueue().list().forEach(e ->
                    System.out.printf("  DLQ: %s — %s%n", e.taskId(), e.failureReason()));
        }

        queue.close(5_000);
    }

    /**
     * Simulates an HTTP POST to a webhook endpoint.
     * Uses Java 11+ HttpClient; swaps to a mock for unit tests.
     */
    private static void deliverWebhook(WebhookPayload hook, CancellationToken ctx)
            throws IOException, InterruptedException {
        // Simulate network: random 30% transient failure on first attempt
        if (Math.random() < 0.30) {
            throw new IOException("Connection refused: " + hook.endpointUrl());
        }

        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(hook.endpointUrl()))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Event-Type", hook.event())
                .POST(HttpRequest.BodyPublishers.ofString(hook.data()))
                .build();

        // In the example we just simulate success; real code would check response status.
        // Sending to unreachable hosts will fail and trigger retry.
        try {
            client.send(request, HttpResponse.BodyHandlers.discarding());
        } catch (IOException e) {
            // surface as retryable
            throw new IOException("Webhook POST failed: " + e.getMessage(), e);
        }
    }
}
