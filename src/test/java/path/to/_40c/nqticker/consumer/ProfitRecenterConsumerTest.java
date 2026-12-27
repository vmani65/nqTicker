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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Gate 2 as rewired in Phase 2: decisions run on the clock, not on tick arrival.
 *
 * Full loop: scratch Chronicle queue -> ProfitRecenterConsumer -> stub novaquant HTTP
 * server, with a scratch signals.db holding one LIVE LONG position and a fake wall clock.
 * nqticker.test.bypassTimeGuards skips the market-hours windows.
 */
@Timeout(60)
class ProfitRecenterConsumerTest {

    private static final String QUEUE_DIR = ScratchQueue.PATH;
    static {
        System.setProperty("nqticker.test.bypassTimeGuards", "true");
    }

    private static final long   T0       = 1_766_800_000_000L;
    private static final String CE       = "NIFTY26JAN25000CE";
    private static final String PE       = "NIFTY26JAN25000PE";
    private static final double BASELINE = 25_000.0;
    private static final double NIFTY_UP = 25_600.0;   // profit 600 > 500 -> Gate 1 opens

    private final AtomicLong clock = new AtomicLong(T0);
    private final List<String> recenterCalls = new CopyOnWriteArrayList<>();

    private ChronicleQueue queue;
    private ExcerptAppender appender;
    private HttpServer novaquant;
    private CountingRecenter consumer;

    /** Exposes a progress counter so tests know the read loop (and first DB refresh) ran. */
    private final class CountingRecenter extends ProfitRecenterConsumer {
        final AtomicLong timerCalls = new AtomicLong();
        CountingRecenter(String dbPath, String url) {
            super(dbPath, url, clock::get);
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

        Path db = Files.createTempDirectory("recenter-test").resolve("signals.db");
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE position (id INTEGER PRIMARY KEY, status TEXT, " +
                       "direction TEXT, baseline_spot REAL)");
            st.execute("CREATE TABLE weekly_leg (position_id INTEGER, instrument TEXT, status TEXT)");
            st.execute("INSERT INTO position VALUES (1, 'LIVE', 'LONG', " + BASELINE + ")");
            st.execute("INSERT INTO weekly_leg VALUES (1, '" + CE + "', 'LIVE')");
            st.execute("INSERT INTO weekly_leg VALUES (1, '" + PE + "', 'LIVE')");
        }

        recenterCalls.clear();
        novaquant = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        novaquant.createContext("/api/realize-profits", ex -> {
            recenterCalls.add(ex.getRequestURI().getQuery());
            byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(body); }
        });
        novaquant.start();

        consumer = new CountingRecenter(db.toString(),
                "http://127.0.0.1:" + novaquant.getAddress().getPort());
        consumer.start();
        // First onTimer done = read loop is past toEnd() and the first DB refresh has run,
        // so the liquidity trackers for CE/PE exist before any tick is appended.
        await(() -> consumer.timerCalls.get() > 0, "consumer start + first refresh");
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
    void illiquidLegFiresFromTimer_evenWhenTicksStop() {
        heartbeat();
        appendTick(NqCoreConstants.NIFTY1, NIFTY_UP, NIFTY_UP - 0.1, NIFTY_UP + 0.1);
        appendTick(CE, 700.0, 699.0, 701.0);   // one observation, then the leg goes silent

        // Advance time with fresh heartbeats but NO further CE ticks: LTP and book both go
        // stale, and classification runs from onTimer, so it must still escalate and fire.
        stepUntilFired(10, "stale leg must fire without any further ticks");
        assertTrue(recenterCalls.get(0).contains("currentPrice=" + NIFTY_UP),
                "fired with the last-known NIFTY LTP: " + recenterCalls.get(0));
    }

    @Test
    void feedDownSuppressesFiring_andRecoveryRequiresFreshStaleWindow() {
        heartbeat();
        appendTick(NqCoreConstants.NIFTY1, NIFTY_UP, NIFTY_UP - 0.1, NIFTY_UP + 0.1);
        appendTick(CE, 700.0, 699.0, 701.0);

        // Heartbeats stop: the pipeline is down. Staleness may not escalate to a fire.
        for (int i = 0; i < 12; i++) {
            clock.addAndGet(1_000);
            sleep(30);
        }
        assertEquals(0, recenterCalls.size(), "feed down - silence is not illiquidity");

        // Feed recovers: clocks re-base, so no immediate fire off the outage gap...
        heartbeat();
        clock.addAndGet(1_000);
        heartbeat();
        sleep(100);
        assertEquals(0, recenterCalls.size(), "recovery must not fire off the outage gap");

        // ...but a fresh stale window after recovery does fire.
        stepUntilFired(10, "fresh stale window after recovery must fire");
    }

    @Test
    void spreadExplosionWithinWindowFires() {
        heartbeat();
        appendTick(NqCoreConstants.NIFTY1, NIFTY_UP, NIFTY_UP - 0.1, NIFTY_UP + 0.1);

        // Spread jumps from 1.0% to ~2.3% within 5s while LTP keeps trading (not stale).
        appendTick(CE, 100.0, 99.5, 100.5);
        clock.addAndGet(1_000);
        heartbeat();
        appendTick(CE, 100.1, 99.0, 101.3);

        stepUntilFired(3, "spread explosion inside the time window must fire");
    }

    // ── Helpers ────────────────────────────────────────────────────────────────

    /** Advances fake time in 1s steps with fresh heartbeats until the stub records a fire. */
    private void stepUntilFired(int maxSeconds, String what) {
        for (int i = 0; i < maxSeconds && recenterCalls.isEmpty(); i++) {
            clock.addAndGet(1_000);
            heartbeat();
            sleep(50);
        }
        await(() -> !recenterCalls.isEmpty(), what);
    }

    private void heartbeat() {
        try (DocumentContext dc = appender.writingDocument()) {
            dc.wire()
              .write("ts") .int64(System.nanoTime())
              .write("sym").text(NqCoreConstants.HEARTBEAT_SYMBOL)
              .write("ltp").float64(1.0)
              .write("op") .float64(0).write("hp").float64(0)
              .write("lp") .float64(0).write("cp").float64(0)
              .write("bid").float64(0).write("ask").float64(0)
              .write("vol").int64(0)
              .write("oi") .int64(0)
              .write("tsm").int64(clock.get());
        }
    }

    private void appendTick(String sym, double ltp, double bid, double ask) {
        try (DocumentContext dc = appender.writingDocument()) {
            dc.wire()
              .write("ts") .int64(System.nanoTime())
              .write("sym").text(sym)
              .write("ltp").float64(ltp)
              .write("op") .float64(0).write("hp").float64(0)
              .write("lp") .float64(0).write("cp").float64(0)
              .write("bid").float64(bid)
              .write("ask").float64(ask)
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
