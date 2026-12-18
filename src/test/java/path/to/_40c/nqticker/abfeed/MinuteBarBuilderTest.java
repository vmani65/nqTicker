package path.to._40c.nqTicker.abfeed;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The cases of the plugin's own tests (accelpix-ab-bridge, tests/test_logic.cpp) for
 * BarSeries::onTick, plus the replay-only rules. The replay must build what the plugin builds.
 */
class MinuteBarBuilderTest {

    /** Epoch ms of an IST wall-clock time. */
    static long ist(int y, int mo, int d, int h, int mi, int sec, int ms) {
        return LocalDateTime.of(y, mo, d, h, mi, sec).atZone(ZoneId.of("Asia/Kolkata"))
                .toInstant().toEpochMilli() + ms;
    }

    static long ist(int y, int mo, int d, int h, int mi) {
        return ist(y, mo, d, h, mi, 0, 0);
    }

    @Test
    void timeHelpers() {
        assertEquals(1797565500000L, ist(2026, 12, 18, 9, 15));   // 03:45 UTC
        assertTrue(MinuteBarBuilder.inSession(ist(2026, 12, 18, 9, 15)));
        assertTrue(MinuteBarBuilder.inSession(ist(2026, 12, 18, 15, 45)));
        assertTrue(MinuteBarBuilder.inSession(ist(2026, 12, 18, 15, 59, 59, 999)));
        assertFalse(MinuteBarBuilder.inSession(ist(2026, 12, 18, 9, 14, 59, 999)));
        assertFalse(MinuteBarBuilder.inSession(ist(2026, 12, 18, 16, 0)));
        assertEquals(ist(2026, 12, 18, 0, 0), MinuteBarBuilder.istDayStart(ist(2026, 12, 18, 9, 15)));
        assertEquals(ist(2026, 12, 18, 0, 0), MinuteBarBuilder.istDayStart(ist(2026, 12, 18, 0, 0)));
        assertEquals(ist(2026, 12, 18, 0, 0), MinuteBarBuilder.istDayStart(ist(2026, 12, 18, 23, 59, 59, 999)));
        assertEquals(ist(2026, 12, 18, 10, 7), MinuteBarBuilder.minuteStart(ist(2026, 12, 18, 10, 7, 42, 13)));
    }

    @Test
    void ticksBecomeBars() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        // The opening tick is held until the next one proves the feed is live.
        assertFalse(s.onTick(ist(2026, 12, 18, 9, 15, 0, 100), 100.0, 500, 10));
        assertTrue(s.bars().isEmpty());
        assertTrue(s.onTick(ist(2026, 12, 18, 9, 15, 0, 350), 101.0, 700, 11));
        assertTrue(s.onTick(ist(2026, 12, 18, 9, 15, 30, 0), 99.0, 900, 12));
        assertTrue(s.onTick(ist(2026, 12, 18, 9, 16, 1, 0), 102.0, 1000, 13));

        List<MinuteBarBuilder.Bar> bars = s.bars();
        assertEquals(2, bars.size());
        assertEquals(new MinuteBarBuilder.Bar(ist(2026, 12, 18, 9, 15), 100, 101, 99, 99, 900, 900, 12),
                bars.get(0));   // the opening tick counts from zero
        assertEquals(new MinuteBarBuilder.Bar(ist(2026, 12, 18, 9, 16), 102, 102, 102, 102, 100, 1000, 13),
                bars.get(1));
    }

    @Test
    void idleFeedBuildsNothing() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        // A holiday: the same quote over and over, inside session hours.
        for (int i = 0; i < 20; i++) {
            assertFalse(s.onTick(ist(2026, 12, 25, 10, 0, i, 0), 100.0, 5_000_000, 10));
        }
        assertTrue(s.bars().isEmpty());
    }

    @Test
    void staleQuoteBeforeTheOpen() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        // Yesterday's last trade is still quoted before today's open.
        assertFalse(s.onTick(ist(2026, 12, 18, 9, 0), 250.0, 5_000_000, 10));
        assertFalse(s.onTick(ist(2026, 12, 18, 9, 14, 59, 0), 250.0, 5_000_000, 10));
        assertFalse(s.onTick(ist(2026, 12, 18, 9, 15, 0, 100), 250.0, 5_000_000, 10));
        // First real trade: the day's count restarts.
        assertTrue(s.onTick(ist(2026, 12, 18, 9, 15, 0, 350), 260.0, 800, 11));
        assertEquals(List.of(new MinuteBarBuilder.Bar(ist(2026, 12, 18, 9, 15), 260, 260, 260, 260, 800, 800, 11)),
                s.bars());
    }

    @Test
    void nothingOutsideTheSession() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        s.onTick(ist(2026, 12, 18, 15, 59, 50, 0), 100.0, 1000, 1);
        s.onTick(ist(2026, 12, 18, 15, 59, 55, 0), 101.0, 1100, 1);
        assertEquals(1, s.bars().size());
        // Volume reported after the window changes no bar.
        assertFalse(s.onTick(ist(2026, 12, 18, 16, 0, 1, 0), 102.0, 1200, 1));
        assertEquals(1, s.bars().size());
        assertEquals(101.0, s.bars().get(0).close());
    }

    @Test
    void nextDayStartsFromZero() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        s.onTick(ist(2026, 12, 17, 15, 29, 0, 0), 100.0, 4_000_000, 1);
        s.onTick(ist(2026, 12, 17, 15, 29, 30, 0), 101.0, 4_000_100, 1);
        // Next morning, no quote at all before the open.
        assertFalse(s.onTick(ist(2026, 12, 18, 9, 15, 0, 100), 105.0, 600, 2));
        assertTrue(s.onTick(ist(2026, 12, 18, 9, 15, 0, 350), 106.0, 900, 2));
        assertEquals(2, s.bars().size());
        assertEquals(105.0, s.bars().get(1).open());
        assertEquals(900, s.bars().get(1).volume());
    }

    @Test
    void firstTickSeenMidSessionHasUnknownShare() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        // The store has nothing earlier that day: the first tick's own volume cannot be known.
        s.onTick(ist(2026, 12, 18, 11, 0, 0, 0), 100.0, 2_000_000, 1);
        s.onTick(ist(2026, 12, 18, 11, 0, 1, 0), 101.0, 2_000_050, 1);
        assertEquals(List.of(new MinuteBarBuilder.Bar(ist(2026, 12, 18, 11, 0), 100, 101, 100, 101, 50, 2_000_050, 1)),
                s.bars());
    }

    @Test
    void repeatedAndInvalidTicksAreIgnored() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        s.onTick(ist(2026, 12, 18, 10, 0, 0, 0), 100.0, 1000, 1);
        s.onTick(ist(2026, 12, 18, 10, 0, 1, 0), 101.0, 1100, 1);
        assertFalse(s.onTick(ist(2026, 12, 18, 10, 0, 2, 0), 150.0, 1100, 1));    // nothing traded
        assertFalse(s.onTick(ist(2026, 12, 18, 10, 0, 0, 500), 90.0, 1050, 1));   // older tick again
        assertFalse(s.onTick(ist(2026, 12, 18, 10, 0, 3, 0), 0.0, 1200, 1));
        assertFalse(s.onTick(ist(2026, 12, 18, 10, 0, 3, 0), Double.NaN, 1200, 1));
        assertFalse(s.onTick(ist(2026, 12, 18, 10, 0, 3, 0), 100.0, -1, 1));
        MinuteBarBuilder.Bar bar = s.bars().get(0);
        assertEquals(101.0, bar.high());
        assertEquals(100.0, bar.low());
        assertEquals(100, bar.volume());
    }

    @Test
    void barsFromKeepsTheVolumeBaselineOfEarlierTicks() {
        MinuteBarBuilder s = new MinuteBarBuilder();
        s.onTick(ist(2026, 12, 18, 9, 0), 250.0, 5_000_000, 10);              // stale
        s.onTick(ist(2026, 12, 18, 9, 15, 0, 200), 260.0, 800, 11);            // open
        s.onTick(ist(2026, 12, 18, 9, 15, 40, 0), 261.0, 1500, 11);
        s.onTick(ist(2026, 12, 18, 9, 16, 10, 0), 262.0, 1900, 11);
        s.onTick(ist(2026, 12, 18, 9, 16, 50, 0), 259.0, 2400, 12);
        s.onTick(ist(2026, 12, 18, 9, 18, 5, 0), 263.0, 2450, 13);             // 09:17 had no trade

        // Asked from inside 09:16: that minute is included, with its full volume.
        List<MinuteBarBuilder.Bar> bars = s.barsFrom(ist(2026, 12, 18, 9, 16, 30, 0));
        assertEquals(List.of(
                new MinuteBarBuilder.Bar(ist(2026, 12, 18, 9, 16), 262, 262, 259, 259, 900, 2400, 12),
                new MinuteBarBuilder.Bar(ist(2026, 12, 18, 9, 18), 263, 263, 263, 263, 50, 2450, 13)), bars);
        assertEquals(3, s.bars().size());
        assertEquals(1500, s.bars().get(0).volume());
        assertTrue(s.barsFrom(ist(2026, 12, 18, 9, 19)).isEmpty());
    }
}
