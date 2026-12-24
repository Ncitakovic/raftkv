package io.github.ncitakovic.raftkv.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class LatenciesTest {

    @Test
    void nearestRankPercentilesOfOneToAHundred() {
        Latencies l = new Latencies();
        for (int i = 100; i >= 1; i--) { // added out of order
            l.add(i);
        }
        assertEquals(100, l.count());
        assertEquals(50, l.percentile(50));
        assertEquals(99, l.percentile(99));
        assertEquals(100, l.percentile(99.5));
        assertEquals(1, l.min());
        assertEquals(100, l.max());
        assertEquals(50.5, l.mean());
    }

    @Test
    void percentilesOfFewSamplesRoundUp() {
        Latencies l = new Latencies();
        l.add(10);
        l.add(30);
        l.add(20);
        assertEquals(20, l.percentile(50)); // rank ceil(1.5) = 2
        assertEquals(30, l.percentile(90)); // rank ceil(2.7) = 3
        assertEquals(10, l.percentile(1));
    }

    @Test
    void growsPastItsInitialCapacityAndMerges() {
        Latencies a = new Latencies();
        Latencies b = new Latencies();
        for (int i = 0; i < 3000; i++) {
            a.add(i);
            b.add(10_000 + i);
        }
        a.addAll(b);
        assertEquals(6000, a.count());
        assertEquals(12_999, a.max());
        assertEquals(2999, a.percentile(50));
    }

    @Test
    void refusesWhatHasNoMeaning() {
        Latencies l = new Latencies();
        assertThrows(IllegalStateException.class, () -> l.percentile(50));
        assertThrows(IllegalStateException.class, l::mean);
        assertThrows(IllegalArgumentException.class, () -> l.add(-1));
        l.add(1);
        assertThrows(IllegalArgumentException.class, () -> l.percentile(0));
        assertThrows(IllegalArgumentException.class, () -> l.percentile(101));
    }
}
