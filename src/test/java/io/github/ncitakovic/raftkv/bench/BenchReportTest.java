package io.github.ncitakovic.raftkv.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class BenchReportTest {

    private static final long MS = 1_000_000;

    @Test
    void throughputTableHasOneLinePerRow() {
        Latencies l = new Latencies();
        for (int i = 1; i <= 100; i++) {
            l.add(i * MS / 10); // 0.1 .. 10.0 ms
        }
        BenchReport report = new BenchReport();
        report.add(new BenchReport.Row("put", 3, true, new LoadRunner.Result(16, 100, 2, 2_000 * MS, l), 0));
        report.add(new BenchReport.Row("get", 1, false, new LoadRunner.Result(8, 0, 5, 1_000 * MS, new Latencies()), 1));

        assertEquals("""
                | Operation | Nodes | Group commit | Clients | Ops/s | p50 ms | p99 ms | max ms | Failed | New leaders |
                |---|---:|---|---:|---:|---:|---:|---:|---:|---:|
                | put | 3 | on | 16 | 50 | 5.0 | 9.9 | 10.0 | 2 | 0 |
                | get | 1 | off | 8 | 0 | - | - | - | 5 | 1 |
                """, report.throughputTable().replace("\r\n", "\n"));
    }

    @Test
    void failoverSummaryListsEveryRun() {
        BenchReport report = new BenchReport();
        for (long ms : new long[] {400, 300, 900, 500, 350}) {
            report.addFailover(ms * MS);
        }

        assertEquals("""
                | Runs | min ms | median ms | p90 ms | max ms |
                |---:|---:|---:|---:|---:|
                | 5 | 300 | 400 | 900 | 900 |

                Each run (ms): 400, 300, 900, 500, 350
                """, report.failoverSummary().replace("\r\n", "\n"));
    }
}
