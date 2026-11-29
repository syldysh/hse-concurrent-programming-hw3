package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class RegistryRegistrationTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void reusesEachMetricRegardlessOfTagOrder() {
        var tags = new LinkedHashMap<String, String>();
        tags.put("route", "/orders");
        tags.put("method", "get");
        var reversed = new LinkedHashMap<String, String>();
        reversed.put("method", "get");
        reversed.put("route", "/orders");

        Counter counter = registry.counter("requests_total", tags);
        Gauge gauge = registry.gauge("queue", tags);
        Timer timer = registry.timer("request_seconds", tags, 10, 20);

        tags.put("route", "/changed");
        assertSame(counter, registry.counter("requests_total", reversed));
        assertSame(gauge, registry.gauge("queue", reversed));
        assertSame(timer, registry.timer("request_seconds", reversed, 10, 20));
        assertNotSame(counter, registry.counter("requests_total", Map.of("route", "/cart")));
        assertNotSame(gauge, registry.gauge("queue", Map.of()));
        assertNotSame(timer, registry.timer("request_seconds", Map.of(), 10, 20));
    }

    @Test
    void checksNullBeforeInvalidValues() {
        assertThrows(NullPointerException.class, () -> registry.onRegistration(null));
        assertThrows(NullPointerException.class, () -> registry.counter(null, Map.of()));
        assertThrows(NullPointerException.class, () -> registry.gauge(null, Map.of()));
        assertThrows(NullPointerException.class, () -> registry.timer(null, Map.of(), 10));
        assertThrows(NullPointerException.class, () -> registry.counter("bad-name", null));
        assertThrows(NullPointerException.class, () -> registry.gauge("bad-name", null));
        assertThrows(NullPointerException.class, () -> registry.timer("bad-name", null, -1));
        assertThrows(NullPointerException.class,
                () -> registry.timer("bad-name", Map.of("le", "value"), (long[]) null));

        var tags = new HashMap<String, String>();
        tags.put("node", null);
        assertNullTagsRejected(tags);
        tags.clear();
        tags.put(null, "value");
        assertNullTagsRejected(tags);
    }

    @Test
    void validatesTimerBoundsBeforeRegistration() {
        long[] tooManyBounds = new long[21];
        for (int i = 0; i < tooManyBounds.length; i++) {
            tooManyBounds[i] = i;
        }
        long[][] invalid = {{}, {-1}, {10, 10}, {20, 10}, tooManyBounds};
        for (int i = 0; i < invalid.length; i++) {
            String name = "invalid_" + i + "_seconds";
            long[] bounds = invalid[i];
            assertThrows(IllegalArgumentException.class, () -> registry.timer(name, Map.of(), bounds));
            assertEquals("", registry.scrape());
        }
        registry.timer("zero_seconds", Map.of(), 0);
        long[] maximumBounds = new long[20];
        for (int i = 0; i < maximumBounds.length; i++) {
            maximumBounds[i] = i;
        }
        Timer timer = registry.timer("maximum_seconds", Map.of(), maximumBounds);
        assertEquals(21, timer.snapshot().cumulativeBuckets().size());
    }

    @Test
    void concurrentRegistrationPublishesOneObjectAndOneNotificationPerKey() throws Exception {
        int workers = 8;
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        var executor = Executors.newFixedThreadPool(workers);
        try {
            for (MetricType type : MetricType.values()) {
                var start = new CyclicBarrier(workers + 1);
                var tasks = new ArrayList<Future<Object>>();
                for (int worker = 0; worker < workers; worker++) {
                    tasks.add(executor.submit(() -> {
                        start.await(5, TimeUnit.SECONDS);
                        return switch (type) {
                            case COUNTER -> registry.counter("requests_total", Map.of());
                            case GAUGE -> registry.gauge("queue", Map.of());
                            case TIMER -> registry.timer("request_seconds", Map.of(), 10, 20);
                        };
                    }));
                }
                start.await(5, TimeUnit.SECONDS);
                Object metric = tasks.getFirst().get(5, TimeUnit.SECONDS);
                for (var task : tasks) {
                    assertSame(metric, task.get(5, TimeUnit.SECONDS));
                }
            }
            assertEquals(3, notifications.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentConflictingBoundsHaveOneWinnerForDifferentTags() throws Exception {
        assertOneBoundsWinner(Map.of("node", "a"), Map.of("node", "b"));
    }

    @Test
    void invalidCallsLeaveExistingMetricsAndScrapeUnchanged() {
        registry.counter("requests_total", Map.of()).increment();
        registry.gauge("queue", Map.of()).set(-5);
        registry.timer("request_seconds", Map.of(), 10).record(7);
        String before = registry.scrape();
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        var invalid = new ArrayList<Runnable>();
        for (String name : List.of("", "1metric", "bad-name", "bad:name", "bad name")) {
            invalid.add(() -> registry.counter(name, Map.of()));
            invalid.add(() -> registry.gauge(name, Map.of()));
            invalid.add(() -> registry.timer(name, Map.of(), 10));
        }
        for (String key : List.of("", "1tag", "bad-tag", "__internal", "le")) {
            Map<String, String> tags = Map.of(key, "value");
            invalid.add(() -> registry.counter("requests_total", tags));
            invalid.add(() -> registry.gauge("queue", tags));
            invalid.add(() -> registry.timer("request_seconds", tags, 10));
        }
        for (String name : List.of("requests", "requests_seconds", "requests_total_extra")) {
            invalid.add(() -> registry.counter(name, Map.of()));
        }
        for (String name : List.of("request", "request_total", "request_seconds_extra")) {
            invalid.add(() -> registry.timer(name, Map.of(), 10));
        }
        for (String suffix : List.of("_total", "_seconds", "_bucket", "_count", "_sum")) {
            invalid.add(() -> registry.gauge("metric" + suffix, Map.of()));
        }
        invalid.add(() -> registry.gauge("requests_total", Map.of()));
        invalid.add(() -> registry.timer("request_seconds", Map.of(), 20));
        invalid.add(() -> registry.timer("request_seconds", Map.of("node", "b"), 20));
        for (Runnable call : invalid) {
            assertThrows(IllegalArgumentException.class, call::run);
            assertEquals(before, registry.scrape());
            assertEquals(0, notifications.get());
        }
    }

    private void assertNullTagsRejected(Map<String, String> tags) {
        assertThrows(NullPointerException.class, () -> registry.counter("bad-name", tags));
        assertThrows(NullPointerException.class, () -> registry.gauge("bad-name", tags));
        assertThrows(NullPointerException.class, () -> registry.timer("bad-name", tags, -1));
    }

    private void assertOneBoundsWinner(Map<String, String> firstTags, Map<String, String> secondTags)
            throws Exception {
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        var start = new CyclicBarrier(3);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> registerAtBarrier(start, firstTags, 10));
            var second = executor.submit(() -> registerAtBarrier(start, secondTags, 20));
            start.await(5, TimeUnit.SECONDS);
            Object firstResult = first.get(5, TimeUnit.SECONDS);
            Object secondResult = second.get(5, TimeUnit.SECONDS);
            assertTrue((firstResult instanceof Timer && secondResult instanceof IllegalArgumentException)
                    || (secondResult instanceof Timer && firstResult instanceof IllegalArgumentException));
            assertEquals(1, notifications.get());

            long winningBound = firstResult instanceof Timer ? 10 : 20;
            Map<String, String> winningTags = firstResult instanceof Timer ? firstTags : secondTags;
            Map<String, String> losingTags = firstResult instanceof Timer ? secondTags : firstTags;
            Object winner = firstResult instanceof Timer ? firstResult : secondResult;
            assertSame(winner, registry.timer("request_seconds", winningTags, winningBound));
            assertThrows(IllegalArgumentException.class,
                    () -> registry.timer("request_seconds", winningTags, winningBound == 10 ? 20 : 10));
            assertThrows(IllegalArgumentException.class,
                    () -> registry.timer("request_seconds", losingTags, winningBound == 10 ? 20 : 10));
            registry.timer("request_seconds", losingTags, winningBound);
            assertEquals(firstTags.equals(secondTags) ? 1 : 2, notifications.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private Object registerAtBarrier(CyclicBarrier start, Map<String, String> tags, long bound)
            throws Exception {
        start.await(5, TimeUnit.SECONDS);
        try {
            return registry.timer("request_seconds", tags, bound);
        } catch (IllegalArgumentException exception) {
            return exception;
        }
    }
}
