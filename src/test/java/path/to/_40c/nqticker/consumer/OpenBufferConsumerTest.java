package path.to._40c.nqTicker.consumer;

import com.sun.net.httpserver.HttpServer;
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

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The two exit paths of the open buffer as rewired in Phase 3: target hit stays
 * event-driven in onTick(), the 09:28:59 deadline runs on the clock in onTimer() and
 * fires with the last-known price — so a quiet feed cannot delay the mandatory exit.
 */
@Timeout(60)
class OpenBufferConsumerTest {

    private static final String QUEUE_DIR = ScratchQueue.PATH;

    /** 09:20:00 IST on a weekday — before the 09:28:59 deadline. */
    private static final long T_0920 = ZonedDateTime.of(2026, 12, 28, 9, 20, 0, 0,
            NqCoreConstants.IST).toInstant().toEpochMilli();
    private static final long DEADLINE_PASSED_MS = 9 * 60_000 + 30_000;   // 09:29:30

    private final AtomicLong clock = new AtomicLong(T_0920);
    private final List<String> closeCalls = new CopyOnWriteArrayList<>();

    private ChronicleQueue queue;
    private ExcerptAppender appender;
    private HttpServer novaquant;
    private CountingBuffer consumer;

    private final class CountingBuffer extends OpenBufferConsumer {
        final AtomicLong timerCalls = new AtomicLong();
        CountingBuffer(String novaquantUrl) throws Exception {
            super(0, novaquantUrl, clock::get, false);   // ephemeral port, no auto-shutdown
        }
        @Override protected void onTimer(long nowMs) {
            super.onTimer(nowMs);
            timerCalls.incrementAndGet();
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        assertEquals(QUEUE_DIR, AccelPixConfig.QUEUE_PATH,
                "another test loaded AccelPixConfig before the scratch queue path was set");

        queue    = ChronicleQueue.singleBuilder(QUEUE_DIR).rollCycle(RollCycles.FAST_HOURLY).build();
        appender = queue.createAppender();

        closeCalls.clear();
        novaquant = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        novaquant.createContext("/api/execute-close", ex -> {
            closeCalls.add(ex.getRequestURI().getQuery());
            byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(body); }
        });
        novaquant.start();

        consumer = new CountingBuffer("http://127.0.0.1:" + novaquant.getAddress().getPort());
        consumer.start();
        await(() -> consumer.timerCalls.get() > 0, "consumer start");
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) consumer.close();
        if (appender != null) appender.close();
        if (queue != null) queue.close();
        if (novaquant != null) novaquant.stop(0);
    }

    // ── Scenarios ──────────────────────────────────────────────────────────────

    @Test
    void targetHitFiresImmediatelyOnTick() throws Exception {
        arm(25_000.0);   // target = 25000 * 1.0006 ≈ 25015 (exact tick depends on fp rounding)

        appendNifty(25_010.0);   // safely below target — no fire
        sleep(150);
        assertEquals(0, closeCalls.size(), "below target must not fire");

        appendNifty(25_020.0);   // safely above target
        await(() -> !closeCalls.isEmpty(), "target hit");
        assertTrue(closeCalls.get(0).contains("currentPrice=25020.0"), closeCalls.get(0));
    }

    @Test
    void deadlineFiresFromTimerWithLastKnownPrice_noTicksNeeded() throws Exception {
        arm(25_000.0);

        appendNifty(25_000.0);   // one price before the deadline, then total silence
        sleep(150);
        assertEquals(0, closeCalls.size(), "before deadline, below target - no fire");

        clock.addAndGet(DEADLINE_PASSED_MS);   // 09:29:30, not a single further tick
        for (int i = 0; i < 20 && closeCalls.isEmpty(); i++) {
            clock.addAndGet(500);              // keep the fake clock moving, still zero ticks
            sleep(50);
        }
        await(() -> !closeCalls.isEmpty(), "deadline must fire from the timer alone");
        assertTrue(closeCalls.get(0).contains("currentPrice=25000.0"),
                "fires with the last-known price: " + closeCalls.get(0));
    }

    @Test
    void deadlineWithNoPriceYetWaitsForFirstTick() throws Exception {
        arm(25_000.0);

        clock.addAndGet(DEADLINE_PASSED_MS);   // past deadline, but no price ever seen
        sleep(300);
        assertEquals(0, closeCalls.size(), "no price yet - novaquant cannot close against nothing");

        appendNifty(24_900.0);                 // first price arrives (below target)
        // Keep nudging the fake clock: the tick may be consumed after a timer evaluation,
        // and a frozen clock would never evaluate again.
        for (int i = 0; i < 20 && closeCalls.isEmpty(); i++) {
            clock.addAndGet(500);
            sleep(50);
        }
        await(() -> !closeCalls.isEmpty(), "fires on first price after deadline");
        assertTrue(closeCalls.get(0).contains("currentPrice=24900.0"), closeCalls.get(0));
    }

    // ── Helpers ────────────────────────────────────────────────────────────────

    private void arm(double openPrice) throws Exception {
        HttpResponse<String> resp = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + consumer.httpPort() + "/arm-buffer?openPrice=" + openPrice)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals("armed", resp.body());
    }

    private void appendNifty(double ltp) {
        try (DocumentContext dc = appender.writingDocument()) {
            dc.wire()
              .write("ts") .int64(System.nanoTime())
              .write("sym").text(NqCoreConstants.NIFTY1)
              .write("ltp").float64(ltp)
              .write("op") .float64(0).write("hp").float64(0)
              .write("lp") .float64(0).write("cp").float64(0)
              .write("bid").float64(ltp - 0.05)
              .write("ask").float64(ltp + 0.05)
              .write("vol").int64(100)
              .write("oi") .int64(200)
              .write("tsm").int64(clock.get());
        }
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { throw new RuntimeException(e); }
    }

    private static void await(BooleanSupplier condition, String what) {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) fail("timed out: " + what);
            sleep(5);
        }
    }
}
