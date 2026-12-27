package path.to._40c.nqTicker.consumer;

import static path.to._40c.nqTicker.NqCoreConstants.IST;
import static path.to._40c.nqTicker.NqCoreConstants.NIFTY1;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import path.to._40c.nqTicker.model.TickData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.*;
import java.time.LocalTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Monitors live CE/PE position liquidity and fires a profit-recenter trigger to novaquant
 * when liquidity deteriorates — protecting against deep ITM illiquidity on large moves.
 *
 * Two sequential gates before a recenter fires:
 *
 *   Gate 1 — 500pt profit threshold (permanent)
 *     Computed on every NIFTY-1 tick. Below 500pts the position is near ATM,
 *     spreads are tight, no liquidity concern. State machine is dormant.
 *
 *   Gate 2 — Liquidity state machine (armed when Gate 1 is open)
 *     Watches CE/PE ticks continuously. Classifies each leg into one of five states.
 *     Fires recenter when ANY leg shows deteriorating liquidity:
 *       SPREAD_WIDE       — spread >= 2% for > 30s continuously
 *       SPREAD_EXPLODING  — spread increased > 1% within the last 5s (pre-emptive)
 *       LTP_STALE_NO_BOOK — no LTP change > 10s AND bid/ask also stale (true illiquidity)
 *
 *     LTP_STALE_BOOK_PRESENT is a wait state (market repricing) — not a trigger.
 *     It escalates naturally to LTP_STALE_NO_BOOK if the book also dries up.
 *
 * Cadence independence — this consumer makes no assumption about how often ticks arrive
 * (the feed may be a dense 250ms poll or a change-only push feed):
 *   - onTick() only records observations (prices, book, spread samples). All decisions —
 *     DB refresh, Gate 1, Gate 2 classification and firing — run in onTimer(), so staleness
 *     keeps escalating and fires even when an illiquid leg stops ticking entirely.
 *   - Firing requires isFeedUp(): when the pipeline is down (gateway dead, AccelPix
 *     unreachable), silence is not illiquidity. On feed recovery every staleness clock is
 *     re-based to "now", so a reconnect must earn a full stale window before firing.
 *   - A leg that has never ticked classifies as LIQUID (no data, no conclusions). The
 *     Phase-6 change-only gateway must therefore emit one snapshot per symbol when it
 *     starts polling it, so every armed leg gets at least one observation.
 *   - Starts from the end of the queue: a replayed backlog must never drive trading calls.
 *
 * Other guards:
 *   - Only fires during market hours: 09:15–15:20 IST
 *   - Skips rollover window: 14:44–14:50
 *   - 10-minute cooldown after each fire
 *   - AtomicBoolean prevents concurrent HTTP calls
 */
public class ProfitRecenterConsumer extends AbstractTickConsumer {

    private static final Logger log = LoggerFactory.getLogger(ProfitRecenterConsumer.class);

    // ── Gate 1 threshold ─────────────────────────────────────────────────────
    private static final double RECENTER_THRESHOLD       = 500.0;  // NIFTY points — Gate 1 opens
    private static final double RECENTER_THRESHOLD_CLOSE = 450.0;  // hysteresis — Gate 1 closes only below this

    // ── Market hours ──────────────────────────────────────────────────────────
    private static final LocalTime MARKET_OPEN          = LocalTime.of(9, 15);
    private static final LocalTime MARKET_CLOSE         = LocalTime.of(15, 20);
    private static final LocalTime OPEN_SETTLE_UNTIL    = LocalTime.of(9, 25);  // suppress Gate 2 during open price discovery
    private static final LocalTime ROLLOVER_BLOCK_FROM  = LocalTime.of(14, 44);
    private static final LocalTime ROLLOVER_BLOCK_UNTIL = LocalTime.of(14, 50);

    // ── Liquidity state machine thresholds ────────────────────────────────────
    private static final long   LTP_STALE_THRESHOLD_MS      = 3_000L;   // LTP unchanged → stale
    private static final long   LTP_STALE_ESCALATE_MS       = 10_000L;  // stale → no-book escalation
    private static final double SPREAD_WIDE_PCT              = 2.0;      // % above → wide
    private static final double SPREAD_WIDE_PCT_CLOSE        = 1.5;      // hysteresis — wide resets only below this
    private static final long   SPREAD_WIDE_CONFIRM_MS       = 30_000L;  // wide for this long → fire
    private static final double SPREAD_EXPLODING_DELTA_PCT   = 1.0;      // % increase within the window
    private static final long   SPREAD_EXPLODING_WINDOW_MS   = 5_000L;   // time window, not tick count

    // ── Timings ───────────────────────────────────────────────────────────────
    private static final long REFRESH_INTERVAL_MS = 30_000L;
    private static final long COOLDOWN_MS         = 10 * 60 * 1000L;

    private final HttpClient httpClient = HttpClient.newHttpClient();

    // ── Injected config (production values in the default constructor) ────────
    private final String signalsDbPath;
    private final String novaquantUrl;

    public ProfitRecenterConsumer() {
        this(AccelPixConfig.SIGNALS_DB_PATH, AccelPixConfig.NQCORE_URL, System::currentTimeMillis);
    }

    /** For tests: any signals.db, any novaquant URL, any clock. */
    ProfitRecenterConsumer(String signalsDbPath, String novaquantUrl,
                           java.util.function.LongSupplier wallClock) {
        super(wallClock);
        this.signalsDbPath = signalsDbPath;
        this.novaquantUrl  = novaquantUrl;
    }

    // ── Cached from signals.db (refreshed every 30s) ─────────────────────────
    private volatile Double cachedBaselineSpot = null;
    private volatile String cachedDirection  = null;

    // ── NIFTY state ───────────────────────────────────────────────────────────
    private volatile double lastNiftyLtp      = 0.0;
    private          long   lastNiftyChangeMs = 0L;

    // ── Gate 1 ────────────────────────────────────────────────────────────────
    private volatile boolean gate1Open = false;

    // ── Post-recenter in-memory baseline ─────────────────────────────────────
    /** LTP at the moment the last recenter fired. Baseline for the next profit check
     *  until the DB refresh picks up the new baseline_spot from novaquant. */
    private volatile Double lastRecenterLtp = null;

    // ── Timing ────────────────────────────────────────────────────────────────
    private long lastRefreshMs  = 0L;
    private long lastRecenterMs = 0L;

    /** Prevents a second HTTP call being dispatched while one is already in flight. */
    private final AtomicBoolean recenterInFlight = new AtomicBoolean(false);

    // ── Per-leg liquidity trackers ────────────────────────────────────────────
    /** symbol → tracker. Replaced atomically on each DB refresh. */
    private volatile Map<String, LiquidityTracker> liquidityTrackers = Collections.emptyMap();

    // ── AbstractTickConsumer contract ─────────────────────────────────────────

    @Override protected String  consumerId()   { return "profit-recenter"; }
    @Override protected long    pauseNanos()   { return PAUSE_1MS; }
    @Override protected boolean startFromEnd() { return true; }  // never trade off a replayed backlog

    /** Observations only — no decisions here. Decisions run in onTimer(). */
    @Override
    protected void onTick(TickData tick) {
        Map<String, LiquidityTracker> trackers = liquidityTrackers;
        if (trackers.containsKey(tick.symbol)) {
            updateTracker(tick.symbol, tick, tick.timestampMs, trackers);
            return;
        }

        if (!NIFTY1.equals(tick.symbol)) return;

        if (tick.ltp != lastNiftyLtp) {
            lastNiftyLtp      = tick.ltp;
            lastNiftyChangeMs = tick.timestampMs;
        }
    }

    /** All decisions — runs ~every 250ms whether or not any tick arrived. */
    @Override
    protected void onTimer(long nowMs) {
        if (nowMs - lastRefreshMs > REFRESH_INTERVAL_MS) {
            refreshTradeInfo();
            lastRefreshMs = nowMs;
        }

        evaluateGate1(nowMs);
        if (gate1Open) {
            checkAndFireIfIlliquid(nowMs);
        }
    }

    /**
     * On feed recovery, re-base every staleness clock to "now": the outage gap carries no
     * information, and a reconnect must earn a full stale window before it may fire.
     * Spread-velocity samples from before the outage are discarded for the same reason.
     */
    @Override
    protected void onFeedStatus(boolean up, long nowMs) {
        if (!up) {
            log.warn("Feed DOWN - Gate 2 suspended (silence is not illiquidity)");
            return;
        }
        log.info("Feed UP - re-basing staleness clocks");
        for (LiquidityTracker t : liquidityTrackers.values()) {
            if (t.lastLtpChangeMs    != 0) t.lastLtpChangeMs    = nowMs;
            if (t.lastBidAskChangeMs != 0) t.lastBidAskChangeMs = nowMs;
            if (t.spreadWideMs       != 0) t.spreadWideMs       = nowMs;  // restart confirmation
            t.clearSpreadHistory();
        }
        if (lastNiftyChangeMs != 0) lastNiftyChangeMs = nowMs;
    }

    /** Gate 1: profit vs baseline, with open/close hysteresis. Uses the last-known NIFTY LTP. */
    private void evaluateGate1(long nowMs) {
        if (cachedBaselineSpot == null || cachedDirection == null || lastNiftyLtp <= 0) {
            gate1Open = false;
            return;
        }

        // Profit relative to last-known baseline (in-memory takes priority so the
        // new baseline is effective immediately after firing, before DB refresh)
        double baseline = lastRecenterLtp != null ? lastRecenterLtp : cachedBaselineSpot;
        double profit   = "LONG".equals(cachedDirection)
                ? lastNiftyLtp - baseline
                : baseline - lastNiftyLtp;

        boolean wasOpen = gate1Open;
        if (!wasOpen && profit > RECENTER_THRESHOLD) {
            gate1Open = true;
        } else if (wasOpen && profit < RECENTER_THRESHOLD_CLOSE) {
            gate1Open = false;
        }

        if (gate1Open && !wasOpen) {
            log.info("Gate 1 OPEN - profit={}pts > {}pts threshold. Liquidity watch armed.",
                    String.format("%.1f", profit), RECENTER_THRESHOLD);
        } else if (!gate1Open && wasOpen) {
            log.info("Gate 1 CLOSED - profit={}pts dropped below {}pts.", String.format("%.1f", profit), RECENTER_THRESHOLD_CLOSE);
        }
    }

    // ── Liquidity state machine ───────────────────────────────────────────────

    /**
     * Updates the tracker for a position symbol on each tick.
     * Tracks LTP change time, bid/ask change time, spread history, and the
     * SPREAD_WIDE confirmation timer.
     */
    private void updateTracker(String symbol, TickData tick, long nowMs,
                                Map<String, LiquidityTracker> trackers) {
        LiquidityTracker t = trackers.get(symbol);
        if (t == null) return;

        // LTP change detection (value change, not just tick arrival)
        if (tick.ltp != t.lastLtpValue) {
            t.lastLtpValue    = tick.ltp;
            t.lastLtpChangeMs = nowMs;
        }

        // Bid/ask change detection
        if (tick.bid != t.lastBid || tick.ask != t.lastAsk) {
            t.lastBid          = tick.bid;
            t.lastAsk          = tick.ask;
            t.lastBidAskChangeMs = nowMs;
        }

        // Rolling timestamped spread samples (time-window velocity detection — a tick
        // count would mean nothing on a sparse feed)
        double spread    = tick.ask - tick.bid;
        double spreadPct = tick.ltp > 0 ? (spread / tick.ltp) * 100.0 : 0.0;
        t.recordSpread(nowMs, spreadPct);

        // SPREAD_WIDE timer: start at >= 2%, reset only below 1.5% (hysteresis prevents chatter)
        if (spreadPct >= SPREAD_WIDE_PCT) {
            if (t.spreadWideMs == 0) {
                t.spreadWideMs = nowMs;
                log.info("[LIQUIDITY] {} spread widening - spreadPct={}% timer started", symbol,
                        String.format("%.2f", spreadPct));
            }
        } else if (spreadPct < SPREAD_WIDE_PCT_CLOSE) {
            if (t.spreadWideMs != 0) {
                log.info("[LIQUIDITY] {} spread normalised - spreadPct={}% timer reset", symbol,
                        String.format("%.2f", spreadPct));
            }
            t.spreadWideMs = 0;
        }

    }

    /**
     * Classifies the current liquidity state for a single leg.
     * Priority order: SPREAD_EXPLODING > LTP_STALE_NO_BOOK > LTP_STALE_BOOK_PRESENT
     *                 > SPREAD_WIDE (confirmed) > LIQUID
     */
    private LiquidityState classifyLiquidity(LiquidityTracker t, long nowMs) {
        if (t.lastLtpChangeMs == 0) return LiquidityState.LIQUID;  // no data yet

        // SPREAD_EXPLODING: spread increased > 1% within the last SPREAD_EXPLODING_WINDOW_MS
        if (t.spreadRoseBy(SPREAD_EXPLODING_DELTA_PCT, nowMs - SPREAD_EXPLODING_WINDOW_MS)) {
            return LiquidityState.SPREAD_EXPLODING;
        }

        long ltpAgeMs      = nowMs - t.lastLtpChangeMs;
        long bidAskAgeMs   = nowMs - t.lastBidAskChangeMs;

        // LTP stale > 10s
        if (ltpAgeMs > LTP_STALE_ESCALATE_MS) {
            if (bidAskAgeMs > LTP_STALE_ESCALATE_MS) {
                return LiquidityState.LTP_STALE_NO_BOOK;
            }
            // LTP stale but book still updating — if NIFTY recently moved, give it patience
            boolean niftyMovingFast = (nowMs - lastNiftyChangeMs) < 5_000L;
            return niftyMovingFast
                    ? LiquidityState.LTP_STALE_BOOK_PRESENT
                    : LiquidityState.LTP_STALE_NO_BOOK;
        }

        // LTP stale 3–10s
        if (ltpAgeMs > LTP_STALE_THRESHOLD_MS) {
            return bidAskAgeMs < LTP_STALE_THRESHOLD_MS
                    ? LiquidityState.LTP_STALE_BOOK_PRESENT
                    : LiquidityState.LTP_STALE_NO_BOOK;
        }

        // SPREAD_WIDE confirmed (spread has been wide for > 30s)
        if (t.spreadWideMs != 0 && (nowMs - t.spreadWideMs) >= SPREAD_WIDE_CONFIRM_MS) {
            return LiquidityState.SPREAD_WIDE;
        }

        return LiquidityState.LIQUID;
    }

    /**
     * Checks every live leg. If ANY leg is in a trigger state, fires recenter.
     * Called from onTimer() while Gate 1 is open — never from onTick(), so an illiquid
     * leg that stops ticking entirely still escalates and fires.
     *
     * The system property nqticker.test.bypassTimeGuards (default false → prod behaviour unchanged)
     * skips the market-hours/open-settle/rollover-block windows so an isolated integration run can
     * fire outside 09:15–15:20 IST. Never set in production.
     */
    private void checkAndFireIfIlliquid(long nowMs) {
        // Feed down = OUR pipeline is broken; silence carries no liquidity information.
        // onFeedStatus(true) re-bases every staleness clock before this can run again.
        if (!isFeedUp()) return;

        if (nowMs - lastRecenterMs < COOLDOWN_MS) return;
        if (recenterInFlight.get()) return;

        if (!Boolean.getBoolean("nqticker.test.bypassTimeGuards")) {
            LocalTime nowIst = LocalTime.now(IST);
            if (nowIst.isBefore(MARKET_OPEN) || nowIst.isAfter(MARKET_CLOSE)) return;
            if (nowIst.isBefore(OPEN_SETTLE_UNTIL)) return;
            if (!nowIst.isBefore(ROLLOVER_BLOCK_FROM) && !nowIst.isAfter(ROLLOVER_BLOCK_UNTIL)) return;
        }

        double baseline = lastRecenterLtp != null ? lastRecenterLtp : cachedBaselineSpot;
        double profit   = "LONG".equals(cachedDirection)
                ? lastNiftyLtp - baseline
                : baseline - lastNiftyLtp;
        String tradeCtx = String.format("direction=%s baseline=%.1f niftyLtp=%.1f profit=%.1fpts",
                cachedDirection, baseline, lastNiftyLtp, profit);

        for (Map.Entry<String, LiquidityTracker> entry : liquidityTrackers.entrySet()) {
            LiquidityState state = classifyLiquidity(entry.getValue(), nowMs);

            switch (state) {
                case SPREAD_EXPLODING:
                    log.info("Recenter triggered | reason: {} SPREAD_EXPLODING | {}", entry.getKey(), tradeCtx);
                    fireRecenter(nowMs);
                    return;

                case LTP_STALE_NO_BOOK:
                    log.info("Recenter triggered | reason: {} LTP_STALE_NO_BOOK | {}", entry.getKey(), tradeCtx);
                    fireRecenter(nowMs);
                    return;

                case SPREAD_WIDE:
                    log.info("Recenter triggered | reason: {} SPREAD_WIDE confirmed ({}s) | {}",
                            entry.getKey(), (nowMs - entry.getValue().spreadWideMs) / 1000, tradeCtx);
                    fireRecenter(nowMs);
                    return;

                case LTP_STALE_BOOK_PRESENT:
                    log.debug("[LIQUIDITY] {} LTP_STALE_BOOK_PRESENT - waiting, market repricing",
                            entry.getKey());
                    break;

                case LIQUID:
                    break;
            }
        }
    }

    private void fireRecenter(long nowMs) {
        if (!recenterInFlight.compareAndSet(false, true)) return;
        try {
            // Fresh DB check — trade may have closed in the 30s since last cache refresh
            if (!isTradeStillLive()) {
                log.info("Recenter aborted - trade no longer LIVE in signals.db");
                cachedBaselineSpot  = null;
                cachedDirection   = null;
                lastRecenterLtp   = null;
                gate1Open         = false;
                liquidityTrackers = Collections.emptyMap();
                return;
            }

            log.info("Recenter firing | direction={} baseline={} niftyLtp={}",
                    cachedDirection,
                    lastRecenterLtp != null ? lastRecenterLtp : cachedBaselineSpot,
                    lastNiftyLtp);

            boolean ok = callRealizeProfits(lastNiftyLtp);
            if (ok) {
                lastRecenterLtp = lastNiftyLtp;
                lastRecenterMs  = nowMs;
                lastRefreshMs   = 0L;  // force DB refresh on next tick
                gate1Open       = false; // reset — DB refresh will re-evaluate
                log.info("Recenter fired successfully. New baseline={}", lastNiftyLtp);
            } else {
                log.warn("Recenter HTTP call failed - will retry after cooldown expires");
            }
        } finally {
            recenterInFlight.set(false);
        }
    }

    private boolean isTradeStillLive() {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + signalsDbPath);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT COUNT(*) FROM position WHERE status='LIVE'")) {
            return rs.next() && rs.getInt(1) > 0;
        } catch (Exception e) {
            // Fail safe — if we can't confirm the trade is live, don't fire
            log.warn("Could not verify trade status before recenter: {}", e.getMessage());
            return false;
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /**
     * Reads live trade baseline spot, direction, and position symbols from signals.db.
     * Maintains existing LiquidityTracker state for symbols that haven't changed
     * — preserves spread history and timers across refresh cycles.
     *
     * baseline_spot is the strike-center of the CURRENT legs (reset by novaquant on every recenter
     * and rollover), NOT the original entry — so the profit gate measures how far spot has moved
     * from where the current legs actually sit.
     */
    private void refreshTradeInfo() {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + signalsDbPath)) {

            // ── 1. Live trade: direction + live baseline spot ─────────────────
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT direction, baseline_spot FROM position " +
                         "WHERE status='LIVE' LIMIT 1")) {

                if (rs.next()) {
                    String dir      = rs.getString("direction");
                    double baseline = rs.getDouble("baseline_spot");
                    cachedDirection  = dir;
                    cachedBaselineSpot = baseline;
                    // Sync in-memory baseline once novaquant updates baseline_spot
                    if (lastRecenterLtp != null) {
                        lastRecenterLtp = baseline;
                    }
                    log.debug("Trade cache refreshed: direction={} baselineSpot={}", dir, baseline);
                } else {
                    boolean hadTrade = cachedDirection != null;
                    Set<String> evicted = liquidityTrackers.keySet();
                    cachedDirection  = null;
                    cachedBaselineSpot = null;
                    lastRecenterLtp  = null;
                    gate1Open        = false;
                    liquidityTrackers = Collections.emptyMap();
                    if (hadTrade) {
                        log.info("Trade closed - evicting position symbols: {}", evicted);
                    } else {
                        log.debug("Trade cache refreshed: no live trade");
                    }
                    return;
                }
            }

            // ── 2. Position symbols: CE + PE of all live legs ─────────────────
            Set<String> fresh = new HashSet<>();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT w.instrument FROM weekly_leg w " +
                         "JOIN position t ON w.position_id = t.id " +
                         "WHERE t.status='LIVE' AND w.status='LIVE'")) {
                while (rs.next()) fresh.add(rs.getString(1));
            }

            // Preserve existing tracker state for unchanged symbols — don't reset
            // spread history or timers mid-session just because we re-queried.
            Map<String, LiquidityTracker> current = liquidityTrackers;
            if (!current.keySet().equals(fresh)) {
                boolean isFirst = current.isEmpty();
                Map<String, LiquidityTracker> updated = new HashMap<>();
                for (String sym : fresh) {
                    updated.put(sym, current.getOrDefault(sym, new LiquidityTracker()));
                }
                liquidityTrackers = Collections.unmodifiableMap(updated);
                if (isFirst) {
                    log.info("Live trade | direction={} baseline={} | symbols armed: {}",
                            cachedDirection, cachedBaselineSpot, fresh);
                } else {
                    log.info("Position symbols updated: {} (replaced: {})", fresh, current.keySet());
                }
            }

        } catch (Exception e) {
            log.warn("Could not refresh trade info from signals.db: {}", e.getMessage());
        }
    }

    private boolean callRealizeProfits(double niftyLtp) {
        String url = novaquantUrl + "/api/realize-profits?currentPrice=" + niftyLtp;
        try {
            HttpResponse<String> response = httpClient.send(
                    HttpRequest.newBuilder().uri(URI.create(url)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            log.info("realize-profits response: HTTP {} - {}", response.statusCode(), response.body());
            return response.statusCode() == 200;
        } catch (Exception e) {
            log.error("Failed to call realize-profits at {}: {}", url, e.getMessage());
            return false;
        }
    }

    // ── Inner types ───────────────────────────────────────────────────────────

    private enum LiquidityState {
        LIQUID,
        SPREAD_WIDE,
        LTP_STALE_BOOK_PRESENT,
        LTP_STALE_NO_BOOK,
        SPREAD_EXPLODING
    }

    private static class LiquidityTracker {
        /** Ring size for spread samples: 64 ≈ 16s of a dense 250ms feed, ample for a 5s window. */
        private static final int SPREAD_RING = 64;

        double lastLtpValue      = -1;
        long   lastLtpChangeMs   = 0;
        double lastBid           = 0;
        double lastAsk           = 0;
        long   lastBidAskChangeMs = 0;

        // Rolling timestamped spread samples for velocity (SPREAD_EXPLODING detection)
        private final long[]   spreadTs  = new long[SPREAD_RING];
        private final double[] spreadPct = new double[SPREAD_RING];
        private int spreadIdx = 0;   // next write slot (monotonic, wraps via %)

        // SPREAD_WIDE confirmation timer: 0 = not wide; non-zero = when it went wide
        long spreadWideMs = 0;

        void recordSpread(long tsMs, double pct) {
            int slot = spreadIdx % SPREAD_RING;
            spreadTs[slot]  = tsMs;
            spreadPct[slot] = pct;
            spreadIdx++;
        }

        /**
         * True when the newest sample's spread exceeds the earliest sample inside the
         * window (ts >= sinceMs) by more than deltaPct. Needs two distinct samples.
         */
        boolean spreadRoseBy(double deltaPct, long sinceMs) {
            if (spreadIdx == 0) return false;
            int newestSlot = (spreadIdx - 1) % SPREAD_RING;

            long   earliestTs  = Long.MAX_VALUE;
            double earliestPct = 0;
            int n = Math.min(spreadIdx, SPREAD_RING);
            for (int i = 0; i < n; i++) {
                if (spreadTs[i] >= sinceMs && spreadTs[i] < earliestTs) {
                    earliestTs  = spreadTs[i];
                    earliestPct = spreadPct[i];
                }
            }
            if (earliestTs == Long.MAX_VALUE || earliestTs >= spreadTs[newestSlot]) return false;
            return spreadPct[newestSlot] - earliestPct > deltaPct;
        }

        void clearSpreadHistory() {
            java.util.Arrays.fill(spreadTs, 0L);
            spreadIdx = 0;
        }
    }

    // ── Entry point ───────────────────────────────────────────────────────────

    public static void main(String[] args) throws InterruptedException {
        try (ProfitRecenterConsumer c = new ProfitRecenterConsumer()) {
            c.start();
            Runtime.getRuntime().addShutdownHook(new Thread(c::stop));
            Thread.currentThread().join();
        }
    }
}
