package io.github.ncitakovic.raftkv.bench;

import java.util.Arrays;

/**
 * Latency samples in nanoseconds, with nearest-rank percentiles. Not thread-safe: each client keeps
 * its own and they are {@link #addAll merged} at the end.
 */
public final class Latencies {

    private long[] samples = new long[1024];
    private int count;

    public void add(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("Negative latency " + nanos);
        }
        if (count == samples.length) {
            samples = Arrays.copyOf(samples, count * 2);
        }
        samples[count++] = nanos;
    }

    public void addAll(Latencies other) {
        for (int i = 0; i < other.count; i++) {
            add(other.samples[i]);
        }
    }

    public int count() {
        return count;
    }

    /**
     * The nearest-rank percentile: the smallest sample such that at least {@code p}% of the samples
     * are at or below it. {@code percentile(100)} is the maximum.
     */
    public long percentile(double p) {
        if (count == 0) {
            throw new IllegalStateException("No samples");
        }
        if (!(p > 0 && p <= 100)) {
            throw new IllegalArgumentException("Percentile must be in (0, 100]: " + p);
        }
        long[] sorted = Arrays.copyOf(samples, count);
        Arrays.sort(sorted);
        int rank = (int) Math.ceil(p / 100 * count);
        return sorted[Math.max(rank, 1) - 1];
    }

    public long min() {
        return percentile(100.0 / count);
    }

    public long max() {
        return percentile(100);
    }

    public double mean() {
        if (count == 0) {
            throw new IllegalStateException("No samples");
        }
        double sum = 0;
        for (int i = 0; i < count; i++) {
            sum += samples[i];
        }
        return sum / count;
    }
}
