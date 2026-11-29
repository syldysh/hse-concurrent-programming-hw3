package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class TimerImplTest {

    @Test
    void snapshotsStayConsistentDuringConcurrentRecords() throws Exception {
        Timer timer = new TimerImpl(0, 6, 7, 14);
        int workers = 4;
        int rounds = 500;
        var startRound = new CyclicBarrier(workers + 1);
        var finishRound = new CyclicBarrier(workers + 1);
        var executor = Executors.newFixedThreadPool(workers + 1);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                tasks.add(executor.submit(() -> {
                    for (int round = 0; round < rounds; round++) {
                        startRound.await(5, TimeUnit.SECONDS);
                        timer.record(7);
                        finishRound.await(5, TimeUnit.SECONDS);
                    }
                    return null;
                }));
            }
            tasks.add(executor.submit(() -> {
                for (int round = 0; round < rounds; round++) {
                    startRound.await(5, TimeUnit.SECONDS);
                    for (int sample = 0; sample < 10; sample++) {
                        assertConsistentSnapshot(timer.snapshot());
                    }
                    finishRound.await(5, TimeUnit.SECONDS);
                    assertEquals((long) (round + 1) * workers, timer.snapshot().count());
                }
                return null;
            }));
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertConsistentSnapshot(timer.snapshot());
            assertEquals((long) workers * rounds, timer.snapshot().count());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void snapshotsMatchAWholePrefixOfVaryingMeasurements() throws Exception {
        Timer timer = new TimerImpl(0, 10, 20);
        long[] measurements = {0, 1, 10, 20, 30};
        int records = 10_000;
        var start = new CyclicBarrier(3);
        var executor = Executors.newFixedThreadPool(3);
        try {
            var tasks = new ArrayList<Future<?>>();
            tasks.add(executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                for (int i = 0; i < records; i++) {
                    timer.record(measurements[i % measurements.length]);
                }
                return null;
            }));
            for (int reader = 0; reader < 2; reader++) {
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < records; i++) {
                        assertMeasurementPrefix(timer.snapshot());
                    }
                    return null;
                }));
            }
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertMeasurementPrefix(timer.snapshot());
            assertEquals(records, timer.snapshot().count());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void assertMeasurementPrefix(TimerSnapshot snapshot) {
        long count = snapshot.count();
        long cycles = count / 5;
        int remainder = (int) (count % 5);
        long[] prefixSums = {0, 0, 1, 11, 31};
        long[] initialMaxima = {0, 0, 1, 10, 20};
        assertEquals(cycles * 61 + prefixSums[remainder], snapshot.totalNanos());
        assertEquals(cycles > 0 ? 30 : initialMaxima[remainder], snapshot.maxNanos());
        assertEquals(List.of(cycles + Math.min(remainder, 1), cycles * 3 + Math.min(remainder, 3),
                cycles * 4 + Math.min(remainder, 4), count), snapshot.cumulativeBuckets());
    }

    private static void assertConsistentSnapshot(TimerSnapshot snapshot) {
        long count = snapshot.count();
        assertEquals(count * 7, snapshot.totalNanos());
        assertEquals(count == 0 ? 0 : 7, snapshot.maxNanos());
        assertEquals(List.of(0L, 0L, count, count, count), snapshot.cumulativeBuckets());
    }
}
