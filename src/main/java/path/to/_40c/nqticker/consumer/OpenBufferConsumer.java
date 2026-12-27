package path.to._40c.nqTicker.consumer;

import static path.to._40c.nqTicker.NqCoreConstants.IST;
import static path.to._40c.nqTicker.NqCoreConstants.NIFTY1;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import path.to._40c.nqTicker.model.TickData;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 9:15 AM open buffer — monitors NIFTY ticks and fires the buffered long exit.
 *
 * Backtest result (2019–2023, 60 long exits):
 *   Immediate open exit:            0 pts (baseline)
 *   0.06% limit + cancel at 9:29: +138.86 pts total, +2.31 pts/trade, 63% hit rate
 *
 * Flow:
 *   1. AFL fires longExit at 9:15 → novaquant detects 9:15 AM
 *   2. novaquant calls GET http://localhost:9192/arm-buffer?openPrice=22450
 *   3. This consumer arms: target = round(openPrice × 1.0006 / 0.05) × 0.05
 *   4. Two independent exit paths:
 *        a. target HIT — on each NIFTY-1 tick: LTP >= target → fire /api/execute-close.
 *           Genuinely event-driven; stays in onTick().
 *        b. deadline — onTimer() checks the clock every ~250ms, whether or not ticks
 *           arrive: at/after 09:28:59 IST it fires /api/execute-close with the LAST-KNOWN
 *           NIFTY LTP. A quiet feed at 09:29 can no longer delay the mandatory exit.
 *           If no price has been seen at all yet, it fires on the first one that arrives.
 *   5. novaquant's /api/execute-close closes the trade directly — no 9:15 re-check, no loop.
 *
 * Starts from the end of the queue: arming is in-memory, and a replayed backlog must never
 * supply the "current" price for a trading call.
 *
 * Short exits: never use this — novaquant closes short exits immediately.
 * Only one buffer can be armed at a time (per-day, since there is only one trade).
 */
public class OpenBufferConsumer extends AbstractTickConsumer {

    private static final Logger  log  = LoggerFactory.getLogger(OpenBufferConsumer.class);
    // ── Buffer config ──────────────────────────────────────────────────────────
    private static final double    BUFFER_PCT   = 0.0006;               // 0.06% above open_915
    private static final double    NIFTY_TICK   = 0.05;                 // round to nearest tick
    private static final LocalTime DEADLINE     = LocalTime.of(9, 28, 59); // fire at 09:28:59 IST
    private static final LocalTime SHUTDOWN_TIME = LocalTime.of(9, 40, 0);  // self-terminate after buffer window

    // ── In-memory buffer state (set by /arm-buffer, cleared after firing) ─────
    private volatile double     bufferTarget = 0;
    private volatile boolean    bufferArmed  = false;
    private volatile double     lastNiftyLtp = 0;    // last-known price, for the deadline fire
    private final    AtomicBoolean fired      = new AtomicBoolean(false);

    private final HttpServer httpServer;
    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final String     novaquantUrl;

    public OpenBufferConsumer() throws Exception {
        this(AccelPixConfig.OPEN_BUFFER_PORT, AccelPixConfig.NQCORE_URL,
                System::currentTimeMillis, true);
    }

    /** For tests: any port (0 = ephemeral), any novaquant URL, any clock, no auto-shutdown. */
    OpenBufferConsumer(int port, String novaquantUrl,
                       java.util.function.LongSupplier clock, boolean autoShutdown) throws Exception {
        super(clock);
        this.novaquantUrl = novaquantUrl;
        httpServer = HttpServer.create(new InetSocketAddress(port), 0);
        httpServer.createContext("/arm-buffer", this::handleArmBuffer);
        httpServer.createContext("/disarm-buffer", this::handleDisarmBuffer);
        httpServer.setExecutor(Executors.newSingleThreadExecutor(
                r -> new Thread(r, "open-buffer-http")));
        httpServer.start();
        log.info("Open buffer HTTP server started on port {}", httpServer.getAddress().getPort());
        if (autoShutdown) scheduleAutoShutdown();
    }

    /** The actual bound port (tests pass 0 for an ephemeral one). */
    int httpPort() { return httpServer.getAddress().getPort(); }

    private void scheduleAutoShutdown() {
        java.time.ZonedDateTime now        = java.time.ZonedDateTime.now(IST);
        java.time.ZonedDateTime shutdownAt = now.toLocalDate().atTime(SHUTDOWN_TIME).atZone(IST);
        long delayMs = java.time.Duration.between(now, shutdownAt).toMillis();

        if (delayMs <= 0) {
            log.info("Open buffer: started after 09:30 - buffer window already closed, exiting");
            System.exit(0);
        }

        Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "open-buffer-shutdown");
            t.setDaemon(true);
            return t;
        }).schedule(() -> {
            log.info("Open buffer: 09:30 reached - buffer window closed, stopping");
            System.exit(0);
        }, delayMs, TimeUnit.MILLISECONDS);

        log.info("Open buffer: auto-shutdown scheduled at 09:30 IST ({} ms from now)", delayMs);
    }

    // ── AbstractTickConsumer contract ─────────────────────────────────────────

    @Override protected String  consumerId()   { return "open-buffer"; }
    @Override protected long    pauseNanos()   { return PAUSE_1MS; }
    @Override protected boolean startFromEnd() { return true; }  // never trade off a replayed backlog

    /** Event-driven path: target hit. The deadline lives in onTimer(), not here. */
    @Override
    protected void onTick(TickData tick) {
        if (!NIFTY1.equals(tick.symbol)) return;

        double ltp = tick.ltp;
        lastNiftyLtp = ltp;   // always record — the deadline fires with the last-known price

        if (!bufferArmed || fired.get()) return;
        if (ltp >= bufferTarget && fired.compareAndSet(false, true)) {
            bufferArmed = false;
            log.info("Open buffer: target HIT niftyLtp={} >= target={}. Firing execute-close.",
                    ltp, bufferTarget);
            fireExecuteClose(ltp);
        }
    }

    /**
     * Clock-driven path: the 09:28:59 deadline. Runs ~every 250ms whether or not ticks
     * arrive, so a quiet feed cannot delay the mandatory exit. Fires with the last-known
     * NIFTY LTP; if none has been seen yet, waits for the first one (novaquant cannot
     * close against no price).
     */
    @Override
    protected void onTimer(long nowMs) {
        if (!bufferArmed || fired.get()) return;

        double ltp = lastNiftyLtp;
        if (ltp <= 0) return;

        LocalTime now = java.time.Instant.ofEpochMilli(nowMs).atZone(IST).toLocalTime();
        if (now.isBefore(DEADLINE)) return;

        if (fired.compareAndSet(false, true)) {
            bufferArmed = false;
            log.info("Open buffer: deadline {} reached, last-known niftyLtp={}. Firing execute-close.",
                    now, ltp);
            fireExecuteClose(ltp);
        }
    }

    // ── Inbound HTTP: /arm-buffer ─────────────────────────────────────────────

    /**
     * Called by novaquant when a 9:15 AM long exit is detected.
     * Query param: openPrice=22450.50
     * Sets the buffer target and arms monitoring.
     */
    private void handleArmBuffer(HttpExchange ex) throws IOException {
        String query     = ex.getRequestURI().getQuery();
        double openPrice = parseDouble(query, "openPrice");

        if (openPrice <= 0) {
            log.warn("arm-buffer: missing or invalid openPrice - query={}", query);
            respond(ex, 400, "missing openPrice");
            return;
        }

        double rawTarget = openPrice * (1.0 + BUFFER_PCT);
        bufferTarget = Math.round(rawTarget / NIFTY_TICK) * NIFTY_TICK;
        fired.set(false);
        bufferArmed = true;

        log.info("Open buffer ARMED: open915={} target={} (+{}%)",
                openPrice, bufferTarget, BUFFER_PCT * 100);
        respond(ex, 200, "armed");
    }

    private void handleDisarmBuffer(HttpExchange ex) throws IOException {
        bufferArmed = false;
        fired.set(false);
        bufferTarget = 0;
        log.info("Open buffer DISARMED via /disarm-buffer");
        respond(ex, 200, "disarmed");
    }

    // ── Outbound HTTP: /api/execute-close ─────────────────────────────────────

    private void fireExecuteClose(double niftyLtp) {
        String url = novaquantUrl + "/api/execute-close?currentPrice=" + niftyLtp;
        try {
            HttpResponse<String> resp = httpClient.send(
                    HttpRequest.newBuilder().uri(URI.create(url)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            log.info("execute-close response: HTTP {} - {}", resp.statusCode(), resp.body());
        } catch (Exception e) {
            log.error("Failed to call execute-close at {}: {}", url, e.getMessage());
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static double parseDouble(String query, String name) {
        if (query == null) return -1;
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2 && name.equals(URLDecoder.decode(kv[0], StandardCharsets.UTF_8))) {
                try { return Double.parseDouble(URLDecoder.decode(kv[1], StandardCharsets.UTF_8)); }
                catch (NumberFormatException ignored) {}
            }
        }
        return -1;
    }

    private static void respond(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(bytes); }
    }

    @Override
    public void close() {
        httpServer.stop(0);
        super.close();
    }

    // ── Entry point ───────────────────────────────────────────────────────────

    public static void main(String[] args) throws Exception {
        try (OpenBufferConsumer c = new OpenBufferConsumer()) {
            c.start();
            Runtime.getRuntime().addShutdownHook(new Thread(c::stop));
            Thread.currentThread().join();
        }
    }
}
