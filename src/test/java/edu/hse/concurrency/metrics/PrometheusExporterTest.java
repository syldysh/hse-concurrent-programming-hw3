package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class PrometheusExporterTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void writesZeroValuesBeforeAnyUpdates() {
        assertEquals("", registry.scrape());
        registry.counter("requests_total", Map.of());
        registry.gauge("queue", Map.of());
        registry.timer("request_seconds", Map.of(), 0, 1_000_000_000);
        String text = registry.scrape();
        assertEquals(Set.of(
                "# TYPE requests_total counter", "requests_total 0",
                "# TYPE queue gauge", "queue 0",
                "# TYPE request_seconds histogram",
                "request_seconds_bucket{le=\"0\"} 0",
                "request_seconds_bucket{le=\"1\"} 0",
                "request_seconds_bucket{le=\"+Inf\"} 0",
                "request_seconds_count 0", "request_seconds_sum 0"), lines(text));
        assertEquals(List.of("request_seconds_bucket{le=\"0\"} 0",
                "request_seconds_bucket{le=\"1\"} 0", "request_seconds_bucket{le=\"+Inf\"} 0"),
                text.lines().filter(line -> line.startsWith("request_seconds_bucket")).toList());
    }

    @Test
    void convertsNanosExactlyWithoutExponentsOrTrailingZeros() {
        long[] nanos = {0, 1, 500_000, 1_000_000_000, 1_000_000_001, Long.MAX_VALUE};
        String[] seconds = {"0", "0.000000001", "0.0005", "1", "1.000000001", "9223372036.854775807"};
        for (int i = 0; i < nanos.length; i++) {
            String name = "duration_" + i + "_seconds";
            registry.timer(name, Map.of(), nanos[i]).record(nanos[i]);
        }
        Set<String> actual = lines(registry.scrape());
        for (int i = 0; i < nanos.length; i++) {
            String name = "duration_" + i + "_seconds";
            assertTrue(actual.contains(name + "_bucket{le=\"" + seconds[i] + "\"} 1"));
            assertTrue(actual.contains(name + "_sum " + seconds[i]));
        }
        assertEquals(nanos.length * 5, actual.size());
    }

    @Test
    void emitsOneTypeHeaderFollowedByAllSeriesOfThatName() {
        for (String route : List.of("a", "b", "c")) {
            Map<String, String> tags = Map.of("route", route, "method", "get");
            registry.counter("first_total", tags);
            registry.counter("second_total", tags);
            registry.gauge("first_queue", tags);
            registry.gauge("second_queue", tags);
            registry.timer("first_seconds", tags, 10);
            registry.timer("second_seconds", tags, 20);
        }
        String text = registry.scrape();
        assertGroupedTypes(text);
        assertEquals(6, text.lines().filter(line -> line.startsWith("# TYPE ")).count());
        assertEquals(42, text.lines().count());
        for (String line : text.lines().filter(sample -> !sample.startsWith("#")).toList()) {
            assertTrue(line.contains("method=\"get\""), line);
            assertTrue(line.contains("route=\""), line);
            String[] labels = line.substring(line.indexOf('{') + 1, line.indexOf('}')).split(",");
            assertEquals(line.contains("_bucket{") ? 3 : 2, labels.length, line);
        }
    }

    static void assertGroupedTypes(String text) {
        var names = new HashSet<String>();
        String currentName = "";
        String currentType = "";
        for (String line : text.lines().toList()) {
            if (line.startsWith("# TYPE ")) {
                String[] parts = line.split(" ");
                assertEquals(4, parts.length);
                currentName = parts[2];
                currentType = parts[3];
                assertTrue(names.add(currentName), line);
                assertTrue(Set.of("counter", "gauge", "histogram").contains(currentType), line);
            } else {
                assertFalse(line.startsWith("#"), line);
                int separator = line.indexOf('{');
                if (separator < 0) {
                    separator = line.indexOf(' ');
                }
                assertTrue(separator > 0, line);
                String name = line.substring(0, separator);
                if (currentType.equals("histogram")) {
                    assertTrue(name.equals(currentName + "_bucket") || name.equals(currentName + "_count")
                            || name.equals(currentName + "_sum"), line);
                } else {
                    assertEquals(currentName, name, line);
                }
            }
        }
    }

    private static Set<String> lines(String text) {
        List<String> lines = text.lines().toList();
        var unique = new HashSet<>(lines);
        assertEquals(lines.size(), unique.size());
        assertTrue(text.endsWith("\n"));
        return unique;
    }
}
