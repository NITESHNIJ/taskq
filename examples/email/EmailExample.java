package examples.email;

import com.taskq.core.*;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates sending emails as background tasks with priority scheduling
 * and exponential backoff retry on transient SMTP failures.
 *
 * <p>Priority bands:
 * <pre>
 *   10 — password reset / security alerts  (run immediately)
 *    7 — order confirmation                (high)
 *    3 — weekly digest / newsletter        (low, can wait)
 * </pre>
 *
 * Run: javac + java, or add as a main-class target in pom.xml.
 */
public class EmailExample {

    record EmailPayload(String to, String subject, String body) {}

    private static final RetryPolicy EMAIL_RETRY = RetryPolicy.builder()
            .maxAttempts(5)
            .baseDelay(Duration.ofSeconds(2))
            .maxDelay(Duration.ofMinutes(10))
            .multiplier(2.0)
            .jitterFraction(0.1)
            .build();

    public static void main(String[] args) throws Exception {
        int totalEmails = 15;
        CountDownLatch done = new CountDownLatch(totalEmails);

        TaskQueue<EmailPayload> queue = TaskQueue.<EmailPayload>builder()
                .workerCount(4)
                .build();
        queue.start();

        // high-priority: password resets
        for (int i = 0; i < 3; i++) {
            final int idx = i;
            queue.enqueue(Task.<EmailPayload>builder(EmailPayload.class)
                    .priority(10)
                    .payload(new EmailPayload("user" + idx + "@example.com",
                            "Password Reset", "Click to reset..."))
                    .retryPolicy(EMAIL_RETRY)
                    .handler((ctx, email) -> {
                        sendEmail(email, ctx);
                        System.out.printf("[HIGH ] Sent password reset to %s%n", email.to());
                        done.countDown();
                    })
                    .build());
        }

        // medium-priority: order confirmations
        for (int i = 0; i < 7; i++) {
            final int idx = i;
            queue.enqueue(Task.<EmailPayload>builder(EmailPayload.class)
                    .priority(7)
                    .payload(new EmailPayload("customer" + idx + "@example.com",
                            "Order Confirmed #" + (1000 + idx), "Your order is on its way."))
                    .retryPolicy(EMAIL_RETRY)
                    .handler((ctx, email) -> {
                        sendEmail(email, ctx);
                        System.out.printf("[MED  ] Sent order confirmation to %s%n", email.to());
                        done.countDown();
                    })
                    .build());
        }

        // low-priority: newsletter
        for (int i = 0; i < 5; i++) {
            final int idx = i;
            queue.enqueue(Task.<EmailPayload>builder(EmailPayload.class)
                    .priority(3)
                    .payload(new EmailPayload("subscriber" + idx + "@example.com",
                            "Weekly Digest", "Here's what happened this week..."))
                    .retryPolicy(EMAIL_RETRY)
                    .handler((ctx, email) -> {
                        sendEmail(email, ctx);
                        System.out.printf("[LOW  ] Sent newsletter to %s%n", email.to());
                        done.countDown();
                    })
                    .build());
        }

        System.out.println("Enqueued " + totalEmails + " emails — watching priority order...");
        done.await(30, TimeUnit.SECONDS);
        System.out.println("All emails sent.");

        queue.close(5_000);
    }

    /** Simulates SMTP delivery with ~20% transient failure rate. */
    private static void sendEmail(EmailPayload email, CancellationToken ctx) throws Exception {
        if (ctx.isCancelled()) throw new InterruptedException("cancelled");
        Thread.sleep(50 + ThreadLocalRandom.current().nextInt(50)); // simulate network RTT
        if (ThreadLocalRandom.current().nextDouble() < 0.20) {
            throw new RuntimeException("SMTP connection refused (transient)");
        }
    }
}
