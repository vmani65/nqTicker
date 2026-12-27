package path.to._40c.nqTicker.consumer;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import path.to._40c.nqTicker.NqCoreConstants;
import path.to._40c.nqTicker.gateway.AccelPixConfig;
import path.to._40c.nqTicker.model.TickData;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The cadence-independent machinery of the consumer base class, against a real scratch
 * Chronicle queue: tsm parsing with old-format fallback, heartbeat filtering, feed-health
 * transitions, and the data-independent timer.
 *
 * The wall clock is a controllable AtomicLong, so staleness and timer tests need no real waiting.
 */
@Timeout(30)
class AbstractTickConsumerTest {

    // Loading ScratchQueue here sets queue.path before AccelPixConfig is first touched.
    private static final String QUEUE_DIR = ScratchQueue.PATH;

    private static final long T0 = 1_766_800_000_000L;

    private final AtomicLong clock = new AtomicLong(T0);
    private ChronicleQueue queue;
    private ExcerptAppender appender;
    private TestConsumer consumer;

    private record CapturedTick(String symbol, long tsMs, double ltp) {}

    /** The base constructor names its tailer via consumerId() before subclass fields exist. */
    private static volatile String pendingId;

    private final class TestConsumer extends AbstractTickConsumer {
        final List<CapturedTick> ticks      = new CopyOnWriteArrayList<>();
        final List<Boolean>      feedEvents = new CopyOnWriteArrayList<>();
        final AtomicLong         timerCalls = new AtomicLong();
        private final String id = pendingId;   // assigned after super(), captured for later calls

        TestConsumer() {
            super(clock::get);
        }

        @Override protected String  consumerId()   { return id != null ? id : pendingId; }
        @Override protected long    pauseNanos()   { return PAUSE_1MS; }
        @Override protected boolean startFromEnd() { return true; }

        @Override protected void onTick(TickData t) { ticks.add(new CapturedTick(t.symbol, t.timestampMs, t.ltp)); }
        @Override protected void onTimer(long nowMs) { timerCalls.incrementAndGet(); }
        @Override protected void onFeedStatus(boolean up, long nowMs) { feedEvents.add(up); }

        boolean feedUpVisible() { return isFeedUp(); }
    }

    @BeforeEach
    void setUp() {
        assertEquals(QUEUE_DIR, AccelPixConfig.QUEUE_PATH,
                "another test loaded AccelPixConfig before the scratch queue path was set");
        queue    = ChronicleQueue.singleBuilder(AccelPixConfig.QUEUE_PATH)
                .rollCycle(RollCycles.FAST_HOURLY).build();
        appender = queue.createAppender();
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) consumer.close();
        if (appender != null) appender.close();
        if (queue != null) queue.close();
    }

    /** Starts a consumer and waits until its read loop is past toEnd() (first onTimer fired). */
    private TestConsumer startConsumer(String id) {
        pendingId = id;
        consumer = new TestConsumer();
        consumer.start();
        await(() -> consumer.timerCalls.get() > 0, "read loop did not start");
        return consumer;
    }

    /** Real-time wait for a condition driven by the consumer thread. */
    private static void await(BooleanSupplier condition, String what) {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) fail("timed out: " + what);
            try { Thread.sleep(5); } catch (InterruptedException e) { throw new RuntimeException(e); }
        }
    }

    private void appendTick(String sym, double ltp, long tsm) {
        try (DocumentContext dc = appender.writingDocument()) {
            var w = dc.wire()
                    .write("ts") .int64(System.nanoTime())
                    .write("sym").text(sym)
                    .write("ltp").float64(ltp)
                    .write("op") .float64(0).write("hp").float64(0)
                    .write("lp") .float64(0).write("cp").float64(0)
                    .write("bid").float64(ltp - 0.05)
                    .write("ask").float64(ltp + 0.05)
                    .write("vol").int64(100)
                    .write("oi") .int64(200);
            if (tsm > 0) w.write("tsm").int64(tsm);   // tsm <= 0 simulates the old wire format
        }
    }

    private void appendHeartbeat(boolean upstreamOk, long tsm) {
        try (DocumentContext dc = appender.writingDocument()) {
            dc.wire()
              .write("ts") .int64(System.nanoTime())
              .write("sym").text(NqCoreConstants.HEARTBEAT_SYMBOL)
              .write("ltp").float64(upstreamOk ? 1.0 : 0.0)
              .write("op") .float64(0).write("hp").float64(0)
              .write("lp") .float64(0).write("cp").float64(0)
              .write("bid").float64(0).write("ask").float64(0)
              .write("vol").int64(0)
              .write("oi") .int64(0)
              .write("tsm").int64(tsm);
        }
    }

    @Test
    void tickCarriesGatewayWallClock_andOldFormatFallsBackToConsumerClock() {
        TestConsumer c = startConsumer("t-tsm");

        appendTick("NIFTY-1", 25800.0, T0 - 7_000);           // new format: gateway-stamped
        await(() -> c.ticks.size() == 1, "new-format tick");
        assertEquals(T0 - 7_000, c.ticks.get(0).tsMs(), "tsm from the wire must win");

        appendTick("NIFTY-1", 25801.0, 0);                    // old format: no tsm field
        await(() -> c.ticks.size() == 2, "old-format tick");
        assertEquals(clock.get(), c.ticks.get(1).tsMs(), "old format falls back to consumer clock");
        assertEquals(25801.0, c.ticks.get(1).ltp());
    }

    @Test
    void heartbeatsNeverReachOnTick_andDriveFeedUpTransition() {
        TestConsumer c = startConsumer("t-hb");
        assertFalse(c.feedUpVisible(), "feed starts down");
        assertTrue(c.feedEvents.isEmpty(), "initial down state is silent");

        appendHeartbeat(true, clock.get());
        await(() -> c.feedEvents.size() == 1, "feed-up transition");
        assertEquals(Boolean.TRUE, c.feedEvents.get(0));
        assertTrue(c.feedUpVisible());
        assertTrue(c.ticks.isEmpty(), "heartbeat must not reach onTick");
    }

    @Test
    void staleHeartbeatTakesFeedDown_andFreshOneBringsItBack() {
        TestConsumer c = startConsumer("t-stale");

        appendHeartbeat(true, clock.get());
        await(() -> c.feedEvents.size() == 1, "feed up");

        // No further heartbeats; advance the clock past the staleness window.
        clock.addAndGet(AbstractTickConsumer.FEED_STALE_MS + 1_000);
        await(() -> c.feedEvents.size() == 2, "feed down on heartbeat silence");
        assertEquals(Boolean.FALSE, c.feedEvents.get(1));

        appendHeartbeat(true, clock.get());
        await(() -> c.feedEvents.size() == 3, "feed up again");
        assertEquals(Boolean.TRUE, c.feedEvents.get(2));
    }

    @Test
    void heartbeatReportingUpstreamFailureKeepsFeedDown() {
        TestConsumer c = startConsumer("t-upstream");

        appendHeartbeat(false, clock.get());   // gateway alive, AccelPix polls failing
        appendTick("NIFTY-1", 25800.0, clock.get());
        await(() -> c.ticks.size() == 1, "tick after bad heartbeat");

        assertFalse(c.feedUpVisible(), "upstream failure must not read as feed up");
        assertTrue(c.feedEvents.isEmpty(), "no transition ever happened");
    }

    @Test
    void timerFiresWithoutAnyData() {
        TestConsumer c = startConsumer("t-timer");

        long before = c.timerCalls.get();
        clock.addAndGet(250);
        await(() -> c.timerCalls.get() > before, "timer on clock advance, no data");

        long again = c.timerCalls.get();
        clock.addAndGet(250);
        await(() -> c.timerCalls.get() > again, "timer keeps firing");
    }
}
