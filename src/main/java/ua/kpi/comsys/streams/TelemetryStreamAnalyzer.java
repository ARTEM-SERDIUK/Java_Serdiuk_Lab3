package ua.kpi.comsys.streams;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

public class TelemetryStreamAnalyzer {

    public Optional<SensorMetric> findFirstAnomaly(
            Stream<SensorMetric> stream,
            String targetDeviceId,
            double criticalThreshold
    ) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        if (targetDeviceId == null || targetDeviceId.isBlank()) {
            throw new IllegalArgumentException("targetDeviceId cannot be null or blank");
        }
        if (Double.isNaN(criticalThreshold)) {
            throw new IllegalArgumentException("criticalThreshold cannot be NaN");
        }

        return stream
                .filter(Objects::nonNull)
                .filter(metric -> targetDeviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    public List<SensorMetric> streamActiveMetrics(
            Stream<SensorMetric> stream,
            double normalThreshold,
            int maxCount
    ) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        if (Double.isNaN(normalThreshold)) {
            throw new IllegalArgumentException("normalThreshold cannot be NaN");
        }
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than 0");
        }

        return stream
                .filter(Objects::nonNull)
                .dropWhile(metric -> metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    public List<Double> calculateMovingAverages(
            Stream<SensorMetric> stream,
            String metricType,
            int windowSize,
            int outputLimit
    ) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        if (metricType == null || metricType.isBlank()) {
            throw new IllegalArgumentException("metricType cannot be null or blank");
        }
        if (windowSize <= 0) {
            throw new IllegalArgumentException("windowSize must be greater than 0");
        }
        if (outputLimit <= 0) {
            throw new IllegalArgumentException("outputLimit must be greater than 0");
        }

        class MovingAverageState {
            final Deque<Double> window = new ArrayDeque<>(windowSize);
            double sum = 0.0;
            int emittedCount = 0;
        }

        Gatherer<SensorMetric, MovingAverageState, Double> movingAverageGatherer = Gatherer.ofSequential(
                MovingAverageState::new,
                Gatherer.Integrator.of((state, element, downstream) -> {
                    if (state.emittedCount >= outputLimit) {
                        return false;
                    }
                    if (element == null || !metricType.equals(element.metricType())) {
                        return true;
                    }

                    if (state.window.size() == windowSize) {
                        state.sum -= state.window.removeFirst();
                    }
                    state.window.addLast(element.value());
                    state.sum += element.value();
                    state.emittedCount++;

                    double average = state.sum / state.window.size();
                    boolean keepGoing = downstream.push(average);
                    return keepGoing && state.emittedCount < outputLimit;
                })
        );

        return stream
                .gather(movingAverageGatherer)
                .toList();
    }
}