package path.to._40c.nqTicker.consumer;

import static path.to._40c.nqTicker.NqCoreConstants.HEARTBEAT_SYMBOL;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import path.to._40c.nqTicker.model.TickData;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.WireIn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.LongSupplier;

/**
 * Base class for all Chronicle Queue consumers.
 *
 * Each consumer runs as a separate JVM process.
 * They share the Chronicle Queue files on /dev/shm — no network, no IPC socket.
 *
 * Subclasses must implement:
 *   consumerId()     — unique name, persists cursor position across restarts
 *   pauseStrategy()  — busy-spin vs sleep (see constants below)
 *   onTick(TickData) — your business logic
 *
 * Optional hooks — these exist so NO consumer logic ever depends on tick cadence
 * (the feed may be a dense 250ms poll today and a change-only push feed tomorrow):
 *   onTimer(nowMs)        — called about every timerIntervalMs() on the consumer thread,
 *                           whether or not any data arrived. Time-based logic (deadlines,
 *                           staleness escalation) belongs here, never in onTick().
 *   onFeedStatus(up, now) — called on feed-health transitions, derived from the gateway's
 *                           heartbeat records. "Down" means the pipeline is broken (gateway
 *                           dead or AccelPix unreachable) — NOT that the market is quiet.
 *
 * Heartbeat records (sym = __HB__) are consumed here and never reach onTick().
 *
 * If this process crashes and restarts, Chronicle automatically resumes
 * from the last consumed tick — no missed ticks, no duplicates.
 */
public abstract class AbstractTickConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AbstractTickConsumer.class);

    /** Busy-spin: lowest latency, burns one CPU core. Use for Strategy/Risk/Orders. */
    public static final long PAUSE_BUSY_SPIN = 0;

    /** 1ms park: acceptable for dashboards, monitoring, logging. */
    public static final long PAUSE_1MS = 1_000_000L;

    /** 100µs park: middle ground for non-critical but near-real-time consumers. */
    public static final long PAUSE_100US = 100_000L;

    // ── Chronicle ──────────────────────────────────────────────────────────────
    private final ChronicleQueue queue;
    private final ExcerptTailer  tailer;

    // ── Hot-path reuse ─────────────────────────────────────────────────────────
    private final TickData reusableTick = new TickData();

    // ── Wall clock (injectable for tests) ──────────────────────────────────────
    private final LongSupplier wallClock;

    // ── Timer + feed health ────────────────────────────────────────────────────
    /** No fresh heartbeat for this long → the feed pipeline is considered down. */
    public static final long FEED_STALE_MS = 3_000L;

    private long    lastTimerMs       = 0L;
    private long    lastHeartbeatTsMs = 0L;     // the heartbeat's own tsm, not receipt time
    private boolean upstreamOk        = false;  // what the last heartbeat said about AccelPix
    private volatile boolean feedUp   = false;

    // ── Lifecycle ──────────────────────────────────────────────────────────────
    private volatile boolean running = false;
    private Thread consumerThread;

    protected AbstractTickConsumer() {
        this(System::currentTimeMillis);
    }

    /** For tests: a controllable wall clock driving onTimer() and feed-health staleness. */
    protected AbstractTickConsumer(LongSupplier wallClock) {
        this.wallClock = wallClock;
        this.queue = ChronicleQueue.singleBuilder(AccelPixConfig.QUEUE_PATH).build();
        // Named tailer — Chronicle persists cursor by this name to disk.
        // Restart recovery is automatic: tailer resumes from last read position.
        this.tailer = queue.createTailer(consumerId());
        log.info("[{}] Consumer initialised. Queue: {}", consumerId(), AccelPixConfig.QUEUE_PATH);
    }

    // ── Subclass contract ──────────────────────────────────────────────────────

    /** Unique ID for this consumer. Determines cursor persistence key. */
    protected abstract String consumerId();

    /**
     * Pause between empty polls.
     * Return PAUSE_BUSY_SPIN for sub-microsecond latency (burns a CPU core).
     * Return PAUSE_1MS for low-frequency consumers.
     */
    protected abstract long pauseNanos();

    /**
     * Called for every tick. Runs on the consumer's dedicated thread.
     * Keep this non-blocking — no DB calls, no network, no locks.
     */
    protected abstract void onTick(TickData tick);

    /**
     * Return true to skip whatever is already in the queue and receive only ticks written
     * after the read loop starts, instead of resuming from the saved cursor. For consumers
     * that must never treat a backlog as live data. Default: resume from the saved cursor.
     */
    protected boolean startFromEnd() { return false; }

    /**
     * Called on the consumer thread about every {@link #timerIntervalMs()}, whether or not
     * any data arrived — this is the consumer's clock. Put deadline checks and staleness
     * escalation here so they fire even when the feed goes quiet. Keep it non-blocking.
     */
    protected void onTimer(long nowMs) { }

    /** How often onTimer() fires. Default 250ms. */
    protected long timerIntervalMs() { return 250L; }

    /**
     * Called on the consumer thread when feed health changes, judged from the gateway's
     * heartbeats: up when a fresh heartbeat (within {@link #FEED_STALE_MS}) reports the
     * AccelPix upstream healthy, down when heartbeats stop or report upstream failure.
     * Not called for the initial down state before the first heartbeat is seen.
     *
     * While the feed is down, silence carries no information: do not treat quiet symbols
     * as stale/illiquid, and prefer last-known values over conclusions.
     */
    protected void onFeedStatus(boolean up, long nowMs) { }

    /** Current feed health, as described at {@link #onFeedStatus}. Starts false. */
    protected final boolean isFeedUp() { return feedUp; }

    // ── Public API ─────────────────────────────────────────────────────────────

    public void start() {
        running = true;
        consumerThread = new Thread(this::readLoop, consumerId() + "-consumer");
        consumerThread.setDaemon(false);
        consumerThread.setPriority(Thread.MAX_PRIORITY);
        consumerThread.start();
        log.info("[{}] Consumer started.", consumerId());
    }

    public void stop() {
        running = false;
        if (consumerThread != null) consumerThread.interrupt();
    }

    @Override
    public void close() {
        stop();
        tailer.close();
        queue.close();
    }

    // ── Core read loop ─────────────────────────────────────────────────────────

    private void readLoop() {
        log.info("[{}] Read loop started.", consumerId());

        if (startFromEnd()) {
            tailer.toEnd();
            log.info("[{}] Skipped to the end of the queue.", consumerId());
        }

        while (running) {
            long nowMs = wallClock.getAsLong();
            tickClocks(nowMs);

            try (DocumentContext dc = tailer.readingDocument()) {
                if (!dc.isPresent()) {
                    // Nothing in queue — pause according to strategy
                    pause();
                    continue;
                }

                // Deserialise into reusable struct — zero allocation on hot path
                reusableTick.reset();
                WireIn wire = dc.wire();
                reusableTick.timestampNanos = wire.read("ts") .int64();
                reusableTick.symbol         = wire.read("sym").text();
                reusableTick.ltp            = wire.read("ltp").float64();
                reusableTick.open           = wire.read("op") .float64();
                reusableTick.high           = wire.read("hp") .float64();
                reusableTick.low            = wire.read("lp") .float64();
                reusableTick.close          = wire.read("cp") .float64();
                reusableTick.bid            = wire.read("bid").float64();
                reusableTick.ask            = wire.read("ask").float64();
                reusableTick.volume         = wire.read("vol").int64();
                reusableTick.oi             = wire.read("oi") .int64();
                // tsm is absent on records written before the field existed — fall back to
                // our own clock, which matches the old behaviour of stamping at consume time.
                long tsm = wire.hasMore() ? wire.read("tsm").int64() : 0L;
                reusableTick.timestampMs = tsm > 0 ? tsm : nowMs;

                // Heartbeats feed the health state machine and never reach onTick().
                if (HEARTBEAT_SYMBOL.equals(reusableTick.symbol)) {
                    lastHeartbeatTsMs = reusableTick.timestampMs;
                    upstreamOk        = reusableTick.ltp >= 0.5;
                    continue;
                }

                onTick(reusableTick);

            } catch (Exception e) {
                log.error("[{}] Error processing tick: {}", consumerId(), e.getMessage(), e);
            }
        }
    }

    /**
     * Drives onTimer() and feed-health transitions. Runs on every loop iteration, so the
     * timer keeps firing through backlogs, bursts and dead silence alike.
     */
    private void tickClocks(long nowMs) {
        // Health first: onTimer() must never make a decision against stale feed state.
        // Staleness is judged against the heartbeat's own timestamp, so a replayed backlog
        // of old heartbeats reads as "down" until the consumer catches up to fresh ones.
        boolean up = upstreamOk && lastHeartbeatTsMs != 0
                && nowMs - lastHeartbeatTsMs <= FEED_STALE_MS;
        if (up != feedUp) {
            feedUp = up;
            log.info("[{}] Feed {}", consumerId(), up ? "UP" : "DOWN");
            try {
                onFeedStatus(up, nowMs);
            } catch (Exception e) {
                log.error("[{}] Error in onFeedStatus: {}", consumerId(), e.getMessage(), e);
            }
        }

        if (nowMs - lastTimerMs >= timerIntervalMs()) {
            lastTimerMs = nowMs;
            try {
                onTimer(nowMs);
            } catch (Exception e) {
                log.error("[{}] Error in onTimer: {}", consumerId(), e.getMessage(), e);
            }
        }
    }

    private void pause() {
        long ns = pauseNanos();
        if (ns == PAUSE_BUSY_SPIN) {
            Thread.onSpinWait(); // CPU hint: relaxed busy-spin
        } else {
            LockSupport_parkNanos(ns);
        }
    }

    private static void LockSupport_parkNanos(long ns) {
        java.util.concurrent.locks.LockSupport.parkNanos(ns);
    }
}
