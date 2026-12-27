package path.to._40c.nqTicker.abfeed;

import org.sqlite.SQLiteConfig;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

import static path.to._40c.nqTicker.abfeed.MinuteBarBuilder.DAY_MS;
import static path.to._40c.nqTicker.abfeed.MinuteBarBuilder.MINUTE_MS;
import static path.to._40c.nqTicker.abfeed.MinuteBarBuilder.SESSION_END_MIN;
import static path.to._40c.nqTicker.abfeed.MinuteBarBuilder.SESSION_START_MIN;

/**
 * Reads replay bars from the tick database written by SqliteTickWriter
 * (table nifty_ticks(sym, ts_ms, ltp, vol, oi), index idx_sym_ts on (sym, ts_ms)).
 *
 * The database is opened read-only and is large, so it is read one IST day at a time and
 * every query is bounded on (sym, ts_ms):
 *
 *   1. the last tick before 09:15, which tells a stale quote from the first real trade
 *   2. the ticks from 09:15 up to 16:00, in time order
 *
 * Ticks outside the session never reach a bar and those before it matter only through the
 * last of them, so this gives the same bars as reading the whole day while skipping most of
 * its rows. Each day is its own short read, so a long replay never pins the write-ahead log.
 */
public final class TickStore implements BarSource {

    /** A replay never reaches further back than this. */
    public static final long MAX_REPLAY_MS = 10 * DAY_MS;

    private static final String LAST_BEFORE_SESSION =
            "SELECT ts_ms, ltp, vol, oi FROM nifty_ticks "
            + "WHERE sym = ? AND ts_ms >= ? AND ts_ms < ? ORDER BY ts_ms DESC LIMIT 1";

    private static final String SESSION_TICKS =
            "SELECT ts_ms, ltp, vol, oi FROM nifty_ticks "
            + "WHERE sym = ? AND ts_ms >= ? AND ts_ms < ? ORDER BY ts_ms";

    private static final int PROGRESS_EVERY_ROWS = 10_000;

    private final String dbPath;

    public TickStore(String dbPath) {
        this.dbPath = dbPath;
    }

    private Connection open() throws SQLException {
        SQLiteConfig config = new SQLiteConfig();
        config.setReadOnly(true);       // also means a missing file is an error, not created
        config.setBusyTimeout(5000);
        return DriverManager.getConnection("jdbc:sqlite:" + dbPath, config.toProperties());
    }

    @Override
    public int replay(String symbol, long sinceMs, long nowMs, Sink sink) throws Exception {
        long since = Math.max(sinceMs, nowMs - MAX_REPLAY_MS);
        long firstBar = MinuteBarBuilder.minuteStart(since);
        int sent = 0;

        try (Connection conn = open();
             PreparedStatement lastBefore = conn.prepareStatement(LAST_BEFORE_SESSION);
             PreparedStatement session = conn.prepareStatement(SESSION_TICKS)) {

            // Start at the beginning of the IST day of the first bar, so that bar's volume has
            // the right baseline even when the replay starts in the middle of a session.
            for (long day = MinuteBarBuilder.istDayStart(since); day <= nowMs; day += DAY_MS) {
                long sessionStart = day + SESSION_START_MIN * MINUTE_MS;
                long sessionEnd = day + SESSION_END_MIN * MINUTE_MS;
                if (sessionEnd <= firstBar) continue;   // the whole session is before the request

                MinuteBarBuilder builder = new MinuteBarBuilder();
                feed(builder, lastBefore, symbol, day, sessionStart, sink);
                feed(builder, session, symbol, sessionStart, sessionEnd, sink);

                List<MinuteBarBuilder.Bar> bars = builder.barsFrom(firstBar);
                for (MinuteBarBuilder.Bar bar : bars) sink.bar(bar);
                sent += bars.size();
                sink.progress();
            }
        }
        return sent;
    }

    private static void feed(MinuteBarBuilder builder, PreparedStatement query, String symbol,
                             long fromMs, long toMs, Sink sink) throws SQLException, IOException {
        query.setString(1, symbol);
        query.setLong(2, fromMs);
        query.setLong(3, toMs);
        try (ResultSet rows = query.executeQuery()) {
            for (int n = 1; rows.next(); n++) {
                builder.onTick(rows.getLong(1), rows.getDouble(2), rows.getLong(3), rows.getLong(4));
                // A day read from a cold disk can take seconds; let the link be kept alive.
                if (n % PROGRESS_EVERY_ROWS == 0) sink.progress();
            }
        }
    }
}
