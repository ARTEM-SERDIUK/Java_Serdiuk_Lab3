package ua.kpi.comsys.streams;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class TelemetryStreamAnalyzerTest {

    private final TelemetryStreamAnalyzer analyzer = new TelemetryStreamAnalyzer();

    @Test
    void validationShouldThrowOnNullOrInvalidArguments() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(null, "dev-1", 50.0));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(Stream.empty(), null, 50.0));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(Stream.empty(), "  ", 50.0));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(Stream.empty(), "dev-1", Double.NaN));

        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(null, 20.0, 5));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(Stream.empty(), Double.NaN, 5));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(Stream.empty(), 20.0, 0));

        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(null, "TEMP", 3, 5));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.empty(), "", 3, 5));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.empty(), "TEMP", 0, 5));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.empty(), "TEMP", 3, -1));
    }

    @Test
    void findFirstAnomalyShouldReturnEmptyWhenNoMatchInFiniteStream() {
        Stream<SensorMetric> finiteStream = Stream.of(
                new SensorMetric("dev-1", "TEMP", 45.0, Instant.now()),
                new SensorMetric("dev-2", "TEMP", 99.0, Instant.now()),
                new SensorMetric("dev-1", "TEMP", 50.0, Instant.now())
        );

        Optional<SensorMetric> result = analyzer.findFirstAnomaly(finiteStream, "dev-1", 50.0);
        assertTrue(result.isEmpty());
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.SECONDS)
    void findFirstAnomalyShouldShortCircuitOnInfiniteStream() {
        AtomicInteger counter = new AtomicInteger(0);
        Stream<SensorMetric> infiniteStream = Stream.generate(() -> {
            int i = counter.incrementAndGet();
            String device = (i % 2 == 0) ? "sensor-A" : "sensor-B";
            double val = i * 10.0;
            return new SensorMetric(device, "TEMP", val, Instant.now());
        });

        Optional<SensorMetric> anomaly = analyzer.findFirstAnomaly(infiniteStream, "sensor-A", 75.0);

        assertTrue(anomaly.isPresent());
        assertEquals("sensor-A", anomaly.get().deviceId());
        assertEquals(80.0, anomaly.get().value(), 1e-6);
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.SECONDS)
    void streamActiveMetricsShouldDropInitialNormalAndLimitResults() {
        Stream<SensorMetric> infiniteStream = Stream.iterate(1, n -> n + 1)
                .map(n -> new SensorMetric("dev-1", "CPU", n * 10.0, Instant.now()));

        List<SensorMetric> active = analyzer.streamActiveMetrics(infiniteStream, 30.0, 3);

        assertEquals(3, active.size());
        assertEquals(List.of(40.0, 50.0, 60.0),
                active.stream().map(SensorMetric::value).toList());
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.SECONDS)
    void calculateMovingAveragesShouldComputeSlidingWindowAndStopAtLimit() {
        AtomicInteger seq = new AtomicInteger(0);
        double[] values = {10.0, 999.0, 20.0, 30.0, 40.0, 50.0};
        String[] types = {"TEMP", "HUMIDITY", "TEMP", "TEMP", "TEMP", "TEMP"};

        Stream<SensorMetric> infiniteStream = Stream.generate(() -> {
            int idx = seq.getAndIncrement() % values.length;
            return new SensorMetric("dev-1", types[idx], values[idx], Instant.now());
        });

        List<Double> averages = analyzer.calculateMovingAverages(infiniteStream, "TEMP", 3, 4);

        assertEquals(4, averages.size());
        assertEquals(10.0, averages.get(0), 1e-6);
        assertEquals(15.0, averages.get(1), 1e-6);
        assertEquals(20.0, averages.get(2), 1e-6);
        assertEquals(30.0, averages.get(3), 1e-6);
    }
}