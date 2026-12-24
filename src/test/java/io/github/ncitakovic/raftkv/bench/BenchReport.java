package io.github.ncitakovic.raftkv.bench;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Markdown tables of benchmark results, as pasted into {@code docs/BENCHMARKS.md}. */
public final class BenchReport {

    /**
     * One measured configuration.
     *
     * @param newLeaders leaders elected while it was measured (each one means a leader was lost)
     */
    public record Row(String operation, int nodes, boolean groupCommit, LoadRunner.Result result, long newLeaders) {}

    private final List<Row> rows = new ArrayList<>();
    private final List<Long> failoverNanos = new ArrayList<>();

    public void add(Row row) {
        rows.add(row);
    }

    public void addFailover(long nanos) {
        failoverNanos.add(nanos);
    }

    /** The throughput and latency table, one line per row in the order added. */
    public String throughputTable() {
        StringBuilder sb = new StringBuilder();
        sb.append("| Operation | Nodes | Group commit | Clients | Ops/s | p50 ms | p99 ms | max ms | Failed | New leaders |\n");
        sb.append("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|\n");
        for (Row row : rows) {
            LoadRunner.Result r = row.result();
            sb.append(String.format(Locale.ROOT, "| %s | %d | %s | %d | %.0f | %s | %s | %s | %d | %d |%n",
                    row.operation(), row.nodes(), row.groupCommit() ? "on" : "off", r.clients(), r.perSecond(),
                    r.ok() == 0 ? "-" : ms(r.latencies().percentile(50)),
                    r.ok() == 0 ? "-" : ms(r.latencies().percentile(99)),
                    r.ok() == 0 ? "-" : ms(r.latencies().max()),
                    r.failed(), row.newLeaders()));
        }
        return sb.toString();
    }

    /** Failover times: every run in order, then min / median / p90 / max. */
    public String failoverSummary() {
        if (failoverNanos.isEmpty()) {
            return "no failover runs\n";
        }
        Latencies l = new Latencies();
        List<String> each = new ArrayList<>();
        for (long n : failoverNanos) {
            l.add(n);
            each.add(String.format(Locale.ROOT, "%.0f", n / 1e6));
        }
        return String.format(Locale.ROOT,
                "| Runs | min ms | median ms | p90 ms | max ms |%n|---:|---:|---:|---:|---:|%n| %d | %s | %s | %s | %s |%n%nEach run (ms): %s%n",
                l.count(), ms0(l.min()), ms0(l.percentile(50)), ms0(l.percentile(90)),
                ms0(l.max()), String.join(", ", each));
    }

    static String ms(long nanos) {
        return String.format(Locale.ROOT, "%.1f", nanos / 1e6);
    }

    private static String ms0(long nanos) {
        return String.format(Locale.ROOT, "%.0f", nanos / 1e6);
    }
}
