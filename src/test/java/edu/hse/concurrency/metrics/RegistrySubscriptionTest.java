package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class RegistrySubscriptionTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void runtimeExceptionDoesNotStopOtherListenersOrUndoRegistration() {
        var failedCalls = new AtomicInteger();
        var successfulCalls = new AtomicInteger();
        registry.onRegistration((id, type) -> {
            failedCalls.incrementAndGet();
            throw new IllegalStateException("listener failed");
        });
        registry.onRegistration((id, type) -> successfulCalls.incrementAndGet());
        Counter counter = assertDoesNotThrow(() -> registry.counter("requests_total", Map.of()));
        assertSame(counter, registry.counter("requests_total", Map.of()));
        assertEquals(1, failedCalls.get());
        assertEquals(1, successfulCalls.get());
        assertDoesNotThrow(() -> registry.gauge("queue", Map.of()));
        assertEquals(2, failedCalls.get());
        assertEquals(2, successfulCalls.get());
    }

    @Test
    void listenerDoesNotHoldRegistryLock() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var events = new AtomicInteger();
        try {
            registry.onRegistration((id, type) -> {
                events.incrementAndGet();
                if (id.name().equals("requests_total")) {
                    Counter same = assertDoesNotThrow(() -> executor.submit(
                            () -> registry.counter(id.name(), id.tags())).get(3, TimeUnit.SECONDS));
                    same.increment();
                    assertDoesNotThrow(() -> executor.submit(
                            () -> registry.counter("nested_total", Map.of())).get(3, TimeUnit.SECONDS));
                }
            });
            Counter counter = registry.counter("requests_total", Map.of());
            assertEquals(1, counter.count());
            assertEquals(2, events.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void notificationUsesCapturedSubscriptionsDespiteConcurrentChanges() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var removedCalls = new AtomicInteger();
        var addedCalls = new AtomicInteger();
        Registration blocker = registry.onRegistration((id, type) -> {
            entered.countDown();
            await(release);
        });
        Registration removed = registry.onRegistration((id, type) -> removedCalls.incrementAndGet());
        var executor = Executors.newSingleThreadExecutor();
        try {
            var registration = executor.submit(() -> registry.counter("first_total", Map.of()));
            await(entered);
            removed.close();
            removed.close();
            Registration added = registry.onRegistration((id, type) -> addedCalls.incrementAndGet());
            blocker.close();
            release.countDown();
            registration.get(5, TimeUnit.SECONDS);
            assertEquals(1, removedCalls.get());
            assertEquals(0, addedCalls.get());
            registry.counter("second_total", Map.of());
            assertEquals(1, removedCalls.get());
            assertEquals(1, addedCalls.get());
            added.close();
        } finally {
            release.countDown();
            blocker.close();
            removed.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }
}
