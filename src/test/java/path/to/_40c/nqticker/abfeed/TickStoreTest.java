package path.to._40c.nqTicker.abfeed;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static path.to._40c.nqTicker.abfeed.MinuteBarBuilderTest.ist;

/** Replay against a small database with the schema SqliteTickWriter creates. */
class TickStoreTest {

    private static final String SYM = "NIFTY-1";

    @TempDir Path dir;
    private Path db;
    private final List<long[]> ticks = new ArrayList<>();   // every NIFTY-1 tick: ms, ltp, cum, oi

    @BeforeEach
    void createDatabase() throws Exception {
        db = dir.resolve("ticks.db");
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db);
             Statement st = c.createStatement()) {
            st.execute("CREATE TABLE nifty_ticks (sym TEXT NOT NULL, ts_ms INTEGER NOT NULL, "
                    + "ltp REAL NOT NULL, vol INTEGER NOT NULL, oi INTEGER NOT NULL)");
            st.execute("CREATE INDEX idx_sym_ts ON nifty_ticks(sym, ts_ms)");
            c.setAutoCommit(false);
            try (PreparedStatement ins = c.prepareStatement("INSERT INTO nifty_ticks VALUES(?,?,?,?,?)")) {
                // 16 Dec: an ordinary day. 17 Dec: a holiday, the stale quote all day.
                // 18 Dec: the day in progress.
                long cum = day(ins, 16, 9_000_000, true);
                cum = day(ins, 17, cum, false);
                day(ins, 18, cum, true);
                // Another symbol in the same minutes must never leak in.
                add(ins, "NIFTY26DEC26000CE", ist(2026, 12, 18, 9, 15, 5, 0), 1.0, 1, 1);
                add(ins, "NIFTY26DEC26000CE", ist(2026, 12, 18, 9, 15, 6, 0), 2.0, 2, 1);
                ins.executeBatch();
            }
            c.commit();
        }
    }

    /** One IST day of ticks every 5 s; returns the cumulative volume it ended on. */
    private long day(PreparedStatement ins, int dayOfMonth, long staleCum, boolean trading) throws Exception {
        long cum = staleCum;
        boolean opened = false;
        long start = ist(2026, 12, dayOfMonth, 0, 0);
        for (long ms = start + 137; ms < start + MinuteBarBuilder.DAY_MS; ms += 5_000) {
            int minute = MinuteBarBuilder.istMinuteOfDay(ms);
            double ltp = 25_000;
            if (trading && minute >= 9 * 60 + 15 && minute < 15 * 60 + 30) {
                if (!opened) {
                    cum = 0;
                    opened = true;
                }
                cum += 75 * (1 + (ms / 5_000) % 7);
                ltp = 25_000 + (ms / 5_000) % 40 * 0.5;
            }
            add(ins, SYM, ms, ltp, cum, 12_000_000 + minute);
            ticks.add(new long[] {ms, Double.doubleToLongBits(ltp), cum, 12_000_000 + minute});
        }
        return cum;
    }

    private static void add(PreparedStatement ins, String sym, long ms, double ltp, long cum, long oi)
            throws Exception {
        ins.setString(1, sym);
        ins.setLong(2, ms);
        ins.setDouble(3, ltp);
        ins.setLong(4, cum);
        ins.setLong(5, oi);
        ins.addBatch();
    }

    /** The bars the plugin's rules give when every tick of the symbol is read, no shortcuts. */
    private List<MinuteBarBuilder.Bar> expected(long sinceMs) {
        MinuteBarBuilder all = new MinuteBarBuilder();
        for (long[] t : ticks) all.onTick(t[0], Double.longBitsToDouble(t[1]), t[2], t[3]);
        return all.barsFrom(sinceMs);
    }

    private List<MinuteBarBuilder.Bar> replay(long sinceMs, long nowMs) throws Exception {
        List<MinuteBarBuilder.Bar> out = new ArrayList<>();
        int count = new TickStore(db.toString()).replay(SYM, sinceMs, nowMs, out::add);
        assertEquals(out.size(), count);
        return out;
    }

    @Test
    void replaysWholeDaysLikeReadingEveryTick() throws Exception {
        long now = ist(2026, 12, 18, 23, 0);
        List<MinuteBarBuilder.Bar> bars = replay(1, now);
        assertEquals(expected(1), bars);
        // Two trading days of 09:15-15:29, nothing on the holiday or outside the session.
        assertEquals(2 * 375, bars.size());
        assertEquals(ist(2026, 12, 16, 9, 15), bars.get(0).startMs());
        assertEquals(ist(2026, 12, 18, 15, 29), bars.get(bars.size() - 1).startMs());
        assertTrue(bars.stream().noneMatch(b -> MinuteBarBuilder.istDay(b.startMs())
                == MinuteBarBuilder.istDay(ist(2026, 12, 17, 12, 0))));
        // The first bar of a day counts from zero: its volume is its cumulative volume.
        assertEquals(bars.get(0).cumVolume(), bars.get(0).volume());
        assertEquals(bars.get(375).cumVolume(), bars.get(375).volume());
        // Later bars are the change in the day's count.
        assertEquals(bars.get(1).cumVolume() - bars.get(0).cumVolume(), bars.get(1).volume());
    }

    @Test
    void startsAtTheMinuteContainingSinceWithACorrectBaseline() throws Exception {
        long since = ist(2026, 12, 18, 11, 30, 42, 0);
        List<MinuteBarBuilder.Bar> bars = replay(since, ist(2026, 12, 18, 23, 0));
        assertEquals(expected(since), bars);
        assertEquals(ist(2026, 12, 18, 11, 30), bars.get(0).startMs());
        // 12 ticks of 5 s in the minute, none of the morning's volume in it.
        assertTrue(bars.get(0).volume() <= 12 * 75 * 7, "volume " + bars.get(0).volume());
        assertTrue(bars.get(0).cumVolume() > 100_000);
    }

    @Test
    void sinceAfterTheSessionGivesNothingForThatDay() throws Exception {
        assertTrue(replay(ist(2026, 12, 18, 16, 0), ist(2026, 12, 18, 23, 0)).isEmpty());
        List<MinuteBarBuilder.Bar> fromEvening = replay(ist(2026, 12, 16, 20, 0), ist(2026, 12, 18, 23, 0));
        assertEquals(375, fromEvening.size());
        assertEquals(ist(2026, 12, 18, 9, 15), fromEvening.get(0).startMs());
    }

    @Test
    void neverGoesFurtherBackThanTenDays() throws Exception {
        // Seen from 27 Dec 12:00, ten days back is 17 Dec 12:00: the 16th is out of reach.
        List<MinuteBarBuilder.Bar> bars = replay(1, ist(2026, 12, 27, 12, 0));
        assertEquals(375, bars.size());
        assertEquals(ist(2026, 12, 18, 9, 15), bars.get(0).startMs());
        // Seen from 26 Dec 12:00 the cut falls inside the 16th's session.
        bars = replay(1, ist(2026, 12, 26, 12, 0));
        assertEquals(ist(2026, 12, 16, 12, 0), bars.get(0).startMs());
        assertEquals(expected(ist(2026, 12, 16, 12, 0)), bars);
    }

    @Test
    void unknownSymbolAndMissingDatabase() throws Exception {
        List<MinuteBarBuilder.Bar> out = new ArrayList<>();
        assertEquals(0, new TickStore(db.toString()).replay("NOSUCH", 1, ist(2026, 12, 18, 23, 0), out::add));

        Path missing = dir.resolve("missing.db");
        assertThrows(Exception.class,
                () -> new TickStore(missing.toString()).replay(SYM, 1, ist(2026, 12, 18, 23, 0), out::add));
        assertFalse(Files.exists(missing), "a read-only open must not create the file");
    }
}
