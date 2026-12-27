package path.to._40c.nqTicker.abfeed;

import java.util.ArrayList;
import java.util.List;

/**
 * Builds 1-minute bars from ticks that carry the day's cumulative volume. Pure logic, no I/O.
 *
 * This is a port of BarSeries::onTick in the AmiBroker plugin (accelpix-ab-bridge,
 * plugin/bars.cpp). The replay bars sent to the plugin must be the bars the plugin would have
 * built from the same ticks, so the rules are kept identical:
 *
 *   - bars exist only from 09:15:00 up to but not including 16:00:00 IST
 *   - a tick counts only when its cumulative volume differs from the previous tick's, so the
 *     stale quote repeated before the open, after the close and on holidays builds nothing
 *   - bar volume is the change in cumulative volume; the opening tick of a session, and the
 *     first tick after the count restarts, count from zero
 *   - the first tick of an IST day is held back until the next tick shows whether it was a
 *     real trade or a stale quote
 *
 * All times are epoch milliseconds. IST is applied as a fixed offset (no daylight saving), so
 * the machine's time zone never matters.
 */
public final class MinuteBarBuilder {

    public static final long MINUTE_MS     = 60_000L;
    public static final long DAY_MS        = 24 * 60 * MINUTE_MS;
    public static final long IST_OFFSET_MS = 330 * MINUTE_MS;

    /** 09:15 IST, the first bar of the session. */
    public static final int SESSION_START_MIN = 9 * 60 + 15;
    /** 16:00 IST, exclusive. Later than the 15:30 close because closing trades keep arriving. */
    public static final int SESSION_END_MIN   = 16 * 60;

    /** One finished or in-progress bar, stamped at the start of its minute. */
    public record Bar(long startMs, double open, double high, double low, double close,
                      long volume, long cumVolume, long oi) {}

    // ── IST calendar helpers ──────────────────────────────────────────────────

    /** Days since the epoch on the IST calendar. */
    public static long istDay(long epochMs) {
        return Math.floorDiv(epochMs + IST_OFFSET_MS, DAY_MS);
    }

    public static int istMinuteOfDay(long epochMs) {
        return (int) (Math.floorMod(epochMs + IST_OFFSET_MS, DAY_MS) / MINUTE_MS);
    }

    public static boolean inSession(long epochMs) {
        int m = istMinuteOfDay(epochMs);
        return m >= SESSION_START_MIN && m < SESSION_END_MIN;
    }

    /** 00:00 IST of the day containing epochMs, as epoch ms. */
    public static long istDayStart(long epochMs) {
        return istDay(epochMs) * DAY_MS - IST_OFFSET_MS;
    }

    /** Start of the minute containing epochMs. */
    public static long minuteStart(long epochMs) {
        return epochMs - Math.floorMod(epochMs, MINUTE_MS);
    }

    // ── State ─────────────────────────────────────────────────────────────────

    private static final class MutableBar {
        long startMs;
        double open, high, low, close;
        long volume, cumVolume, oi;
    }

    private final List<MutableBar> bars = new ArrayList<>();

    // Most recent tick seen.
    private long    lastMs;
    private double  lastLtp;
    private long    lastCum;
    private long    lastOi;
    private boolean haveLast;
    private boolean lastApplied;   // false: the last tick is a first tick still held back

    /**
     * Feeds one tick, in time order. Returns true when a bar was created or changed.
     */
    public boolean onTick(long epochMs, double ltp, long cumVolume, long oi) {
        if (epochMs <= 0 || !(ltp > 0) || cumVolume < 0) return false;

        if (!haveLast || istDay(epochMs) != istDay(lastMs)) {
            // The first tick of a day cannot be told apart from a stale quote of the previous
            // session, so it is held back until the next tick shows which it was.
            remember(epochMs, ltp, cumVolume, oi);
            lastApplied = false;
            return false;
        }
        if (cumVolume == lastCum) return false;   // nothing traded

        boolean changed = false;
        if (cumVolume < lastCum) {
            if (epochMs <= lastMs) return false;  // older tick delivered again
            // The day's count restarted, so the last tick was a stale quote and this is the
            // first real tick of the session.
            changed = apply(epochMs, ltp, cumVolume, oi, 0);
        } else {
            if (!lastApplied) {
                // Only the opening tick of the session is known to count the day's volume
                // from zero; elsewhere its share is unknown.
                boolean opening = istMinuteOfDay(lastMs) == SESSION_START_MIN;
                changed |= apply(lastMs, lastLtp, lastCum, lastOi, opening ? 0 : lastCum);
            }
            changed |= apply(epochMs, ltp, cumVolume, oi, lastCum);
        }
        remember(epochMs, ltp, cumVolume, oi);
        lastApplied = true;
        return changed;
    }

    private void remember(long ms, double ltp, long cum, long oi) {
        lastMs = ms;
        lastLtp = ltp;
        lastCum = cum;
        lastOi = oi;
        haveLast = true;
    }

    private boolean apply(long ms, double ltp, long cum, long oi, long baseCum) {
        if (!inSession(ms)) return false;
        long start = minuteStart(ms);
        MutableBar newest = bars.isEmpty() ? null : bars.get(bars.size() - 1);
        if (newest != null && start < newest.startMs) return false;   // late tick

        long volume = Math.max(0, cum - baseCum);
        if (newest == null || start > newest.startMs) {
            MutableBar b = new MutableBar();
            b.startMs = start;
            b.open = b.high = b.low = b.close = ltp;
            b.volume = volume;
            b.cumVolume = cum;
            b.oi = oi;
            bars.add(b);
        } else {
            newest.high = Math.max(newest.high, ltp);
            newest.low = Math.min(newest.low, ltp);
            newest.close = ltp;
            newest.volume += volume;
            newest.cumVolume = cum;
            newest.oi = oi;
        }
        return true;
    }

    /** All bars built so far, ascending by start time. */
    public List<Bar> bars() {
        return barsFrom(Long.MIN_VALUE);
    }

    /**
     * Bars from the minute containing sinceMs (inclusive) onward, ascending. Earlier bars were
     * needed only to give the first of these a correct volume baseline.
     */
    public List<Bar> barsFrom(long sinceMs) {
        long from = sinceMs == Long.MIN_VALUE ? Long.MIN_VALUE : minuteStart(sinceMs);
        List<Bar> out = new ArrayList<>();
        for (MutableBar b : bars) {
            if (b.startMs >= from) {
                out.add(new Bar(b.startMs, b.open, b.high, b.low, b.close, b.volume, b.cumVolume, b.oi));
            }
        }
        return out;
    }
}
