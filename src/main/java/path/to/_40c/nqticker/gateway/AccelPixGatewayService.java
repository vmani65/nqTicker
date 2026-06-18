package path.to._40c.nqTicker.gateway;

import static path.to._40c.nqTicker.NqCoreConstants.IST;
import static path.to._40c.nqTicker.NqCoreConstants.NIFTY1;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import path.to._40c.nqTicker.model.QuoteResponse;
import path.to._40c.nqTicker.model.TickData;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import okhttp3.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Gateway Service — the ONLY writer to Chronicle Queue.
 *
 * Polls AccelPix /quote endpoint every POLL_INTERVAL_MS for:
 *   - NIFTY-1 (configured in application.properties)
 *   - ATM CE + PE (resolved dynamically from master data; auto-updates as NIFTY moves)
 *
 * One-writer rule: never instantiate ExcerptAppender anywhere else.
 */
public class AccelPixGatewayService implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AccelPixGatewayService.class);

    // ── SSL: trust all certs (AccelPix uses a cert not in the default JDK trust store) ──
    private static final X509TrustManager TRUST_ALL = new X509TrustManager() {
        @Override public void checkClientTrusted(X509Certificate[] c, String a) {}
        @Override public void checkServerTrusted(X509Certificate[] c, String a) {}
        @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
    };

    private static SSLContext trustAllSslContext() {
        try {
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(null, new TrustManager[]{TRUST_ALL}, null);
            return ctx;
        } catch (Exception e) {
            throw new RuntimeException("Failed to create trust-all SSL context", e);
        }
    }

    // ── HTTP ──────────────────────────────────────────────────────────────────
    private final OkHttpClient httpClient;
    private final String       quoteUrl;
    private final ObjectMapper mapper;

    // ── Symbols (mutable — ATM CE/PE added dynamically) ───────────────────────
    private final List<String> liveSymbols;   // NIFTY-1 + current ATM CE + ATM PE
    private       RequestBody  requestBody;   // rebuilt whenever liveSymbols changes
    private       int          currentAtmStrike = -1;

    // ── Tracked ATM symbols (identity-based removal — must not remove position symbols) ──
    private String currentAtmCe = null;
    private String currentAtmPe = null;

    // ── Position symbols (CE + PE of the live trade's entry strike) ───────────
    private final Set<String> positionSymbols          = new LinkedHashSet<>();
    private       long        lastPositionRefreshMs     = 0L;
    private static final long POSITION_REFRESH_INTERVAL_MS = 30_000L;

    // ── ATM resolver ──────────────────────────────────────────────────────────
    private final AtmSymbolResolver atmResolver; // null if master data fetch failed

    // ── Chronicle ─────────────────────────────────────────────────────────────
    private final ChronicleQueue queue;
    private final ExcerptAppender appender;

    // ── Hot-path reuse ────────────────────────────────────────────────────────
    private final TickData reusableTick = new TickData();

    // ── Lifecycle ─────────────────────────────────────────────────────────────
    private volatile boolean running = false;
    private Thread pollerThread;

    // ── Log rate-limiting (poll loop runs every 250ms — one bad state would
    //    otherwise burst thousands of identical WARN lines per minute) ─────────
    private static final LocalTime MARKET_OPEN       = LocalTime.of(9, 15);
    private static final LocalTime MARKET_CLOSE      = LocalTime.of(15, 30);
    private static final long      WARN_THROTTLE_MS  = 60_000L;
    private long pollErrorCount        = 0;  long pollErrorLastLogMs   = 0L;
    private long httpErrorCount        = 0;  long httpErrorLastLogMs   = 0L;
    private long emptyQuoteCount       = 0;  long emptyQuoteLastLogMs  = 0L;

    public AccelPixGatewayService() {
        this.httpClient = new OkHttpClient.Builder()
                .connectTimeout(AccelPixConfig.HTTP_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .readTimeout(AccelPixConfig.HTTP_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .retryOnConnectionFailure(true)
                .connectionPool(new ConnectionPool(1, 60, TimeUnit.SECONDS))
                .sslSocketFactory(trustAllSslContext().getSocketFactory(), TRUST_ALL)
                .hostnameVerifier((host, session) -> true)
                .build();

        String encodedKey = URLEncoder.encode(AccelPixConfig.API_KEY, StandardCharsets.UTF_8);
        this.quoteUrl = AccelPixConfig.API_BASE_URL + "/api/fda/rest/quote?api_token=" + encodedKey;

        this.mapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

        // Start with configured symbols; ATM CE/PE will be appended after first NIFTY tick
        this.liveSymbols = new ArrayList<>(AccelPixConfig.SYMBOLS);

        // Resolve ATM symbols from master data
        AtmSymbolResolver resolver = null;
        try {
            resolver = new AtmSymbolResolver(httpClient);
        } catch (IOException e) {
            log.warn("Could not load option master data - ATM symbols disabled: {}", e.getMessage());
        }
        this.atmResolver = resolver;

        buildRequestBody();

        // Chronicle init can fail transiently right after a forced reboot (shutdown /r /f):
        // the hard-killed previous gateway may still hold the single-writer lock, or the
        // memory-mapped files may not be ready yet. Guard it so a failure here CLOSES any
        // partially-opened queue before propagating — otherwise a leaked queue would hold the
        // writer lock and make every construction retry (see GatewayMain) fail too.
        ChronicleQueue q = null;
        ExcerptAppender a;
        try {
            q = ChronicleQueue.singleBuilder(AccelPixConfig.QUEUE_PATH)
                    .rollCycle(RollCycles.FAST_HOURLY)
                    .build();
            a = q.createAppender();
        } catch (RuntimeException | Error e) {
            // Catch Error too: a stale write-lock after a forced reboot can surface as a
            // Chronicle Error/lock-timeout. Close the partially-opened queue on ANY failure so it
            // doesn't keep holding the writer lock and starve the construction retry (GatewayMain).
            if (q != null) {
                try { q.close(); } catch (Exception ignore) { /* releasing the partial queue */ }
            }
            throw e;
        }
        this.queue = q;
        this.appender = a;

        log.info("Gateway initialised. Queue: {}", AccelPixConfig.QUEUE_PATH);
        log.info("Symbols: {}", liveSymbols);
    }

    // ── Public API ─────────────────────────────────────────────────────────────

    public void start() {
        running = true;
        pollerThread = new Thread(this::pollLoop, "accelpix-poller");
        pollerThread.setDaemon(false);
        pollerThread.setPriority(Thread.MAX_PRIORITY);
        pollerThread.start();
        log.info("Gateway started. Poll interval: {}ms", AccelPixConfig.POLL_INTERVAL_MS);
    }

    public void stop() {
        running = false;
        if (pollerThread != null) pollerThread.interrupt();
        log.info("Gateway stopped.");
    }

    @Override
    public void close() {
        stop();
        appender.close();
        queue.close();
        httpClient.dispatcher().executorService().shutdown();
        httpClient.connectionPool().evictAll();
    }

    // ── Core poll loop ────────────────────────────────────────────────────────

    private void pollLoop() {
        log.info("Poll loop started on thread: {}", Thread.currentThread().getName());

        while (running) {
            long pollStart = System.nanoTime();
            try {
                // Refresh position symbols every 30 seconds (adds CE/PE of live trade to poll list)
                long nowMs = System.currentTimeMillis();
                if (nowMs - lastPositionRefreshMs >= POSITION_REFRESH_INTERVAL_MS) {
                    refreshPositionSymbols();
                    lastPositionRefreshMs = nowMs;
                }

                pollAndPublish();
            } catch (Exception e) {
                pollErrorCount++;
                long now = System.currentTimeMillis();
                if (now - pollErrorLastLogMs >= WARN_THROTTLE_MS) {
                    log.warn("Poll error (will retry) - {} occurrence(s) in last {}s: {}",
                            pollErrorCount, WARN_THROTTLE_MS / 1000, e.getMessage());
                    pollErrorCount     = 0;
                    pollErrorLastLogMs = now;
                }
            }

            long elapsed = (System.nanoTime() - pollStart) / 1_000_000;
            long sleepMs = AccelPixConfig.POLL_INTERVAL_MS - elapsed;
            if (sleepMs > 0) {
                try { Thread.sleep(sleepMs); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            }
        }
    }

    private void pollAndPublish() throws IOException {
        Request request = new Request.Builder()
                .url(quoteUrl)
                .post(requestBody)
                .build();

        try (Response response = httpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                httpErrorCount++;
                long now = System.currentTimeMillis();
                if (now - httpErrorLastLogMs >= WARN_THROTTLE_MS) {
                    log.warn("AccelPix HTTP {} - {} occurrence(s) in last {}s",
                            response.code(), httpErrorCount, WARN_THROTTLE_MS / 1000);
                    httpErrorCount     = 0;
                    httpErrorLastLogMs = now;
                }
                return;
            }

            ResponseBody body = response.body();
            if (body == null) return;

            QuoteResponse[] quotes = mapper.readValue(body.byteStream(), QuoteResponse[].class);
            if (quotes.length == 0) {
                // Empty quotes are expected outside market hours — don't log at all.
                LocalTime nowIst = LocalTime.now(IST);
                if (nowIst.isBefore(MARKET_OPEN) || nowIst.isAfter(MARKET_CLOSE)) return;

                emptyQuoteCount++;
                long now = System.currentTimeMillis();
                if (now - emptyQuoteLastLogMs >= WARN_THROTTLE_MS) {
                    log.warn("AccelPix empty quote array during market hours - {} occurrence(s) in last {}s",
                            emptyQuoteCount, WARN_THROTTLE_MS / 1000);
                    emptyQuoteCount     = 0;
                    emptyQuoteLastLogMs = now;
                }
                return;
            }

            long now = System.nanoTime();

            for (QuoteResponse q : quotes) {
                writeToQueue(q, now);
                log.debug("[{}] LTP={} bid={} ask={} vol={} oi={}",
                        q.symbol, q.ltp, q.bid, q.ask, q.volume, q.oi);

                // On each NIFTY-1 tick, check whether the ATM strike has moved
                if (NIFTY1.equals(q.symbol)) {
                    maybeUpdateAtm(q.ltp);
                }
            }
        }
    }

    /**
     * If ATM strike has shifted (NIFTY crossed a 50-point boundary), swap out the
     * ATM CE/PE symbols and rebuild the request body. Called on the poller thread.
     */
    private void maybeUpdateAtm(double niftyLtp) {
        if (atmResolver == null) return;

        int newAtm = AtmSymbolResolver.atmStrike(niftyLtp);
        if (newAtm == currentAtmStrike) return;

        String[] pair = atmResolver.resolveAtm(niftyLtp);
        if (pair == null || pair[0] == null || pair[1] == null) return;

        // Remove ONLY the previous ATM pair by identity.
        // Do NOT use removeIf(endsWith CE/PE) — position symbols also end in CE/PE
        // and must stay in the poll list.
        if (currentAtmCe != null && !positionSymbols.contains(currentAtmCe)) liveSymbols.remove(currentAtmCe);
        if (currentAtmPe != null && !positionSymbols.contains(currentAtmPe)) liveSymbols.remove(currentAtmPe);
        liveSymbols.add(pair[0]);  // CE
        liveSymbols.add(pair[1]);  // PE

        currentAtmCe     = pair[0];
        currentAtmPe     = pair[1];
        currentAtmStrike = newAtm;
        buildRequestBody();

        log.info("ATM updated: strike={} CE={} PE={}", newAtm, pair[0], pair[1]);
    }

    /**
     * Queries signals.db for instrument of all live legs of the live position.
     * Adds new position symbols to the AccelPix poll list; removes stale ones.
     * Called every 30 s from pollLoop so bid/ask data flows to Chronicle for spread monitoring.
     *
     * These symbols are identity-tracked: maybeUpdateAtm() removes only currentAtmCe/currentAtmPe,
     * so position symbols (which also end in CE/PE) are never accidentally evicted by ATM shifts.
     */
    private void refreshPositionSymbols() {
        String sql = "SELECT w.instrument FROM weekly_leg w " +
                     "JOIN position t ON w.position_id = t.id " +
                     "WHERE t.status='LIVE' AND w.status='LIVE'";

        Set<String> fresh = new LinkedHashSet<>();
        try (Connection conn = DriverManager.getConnection(
                     "jdbc:sqlite:" + AccelPixConfig.SIGNALS_DB_PATH);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) fresh.add(rs.getString(1));
        } catch (Exception e) {
            log.warn("refreshPositionSymbols: query failed - {}", e.getMessage());
            return;  // keep existing set on error
        }

        if (fresh.equals(positionSymbols)) return;

        // Remove stale position symbols from the poll list
        positionSymbols.stream()
                .filter(s -> !fresh.contains(s))
                .forEach(liveSymbols::remove);

        // Add new position symbols to the poll list
        fresh.stream()
                .filter(s -> !positionSymbols.contains(s))
                .forEach(liveSymbols::add);

        positionSymbols.clear();
        positionSymbols.addAll(fresh);
        buildRequestBody();
        log.info("Position symbols updated: {}", positionSymbols);
    }

    private void buildRequestBody() {
        String json = liveSymbols.stream()
                .map(s -> "\"" + s + "\"")
                .reduce((a, b) -> a + "," + b)
                .map(s -> "[" + s + "]")
                .orElseThrow();
        requestBody = RequestBody.create(json, MediaType.get("application/json"));
    }

    private void writeToQueue(QuoteResponse q, long timestampNanos) {
        reusableTick.reset();
        reusableTick.timestampNanos = timestampNanos;
        reusableTick.symbol         = q.symbol;
        reusableTick.ltp            = q.ltp;
        reusableTick.open           = q.open;
        reusableTick.high           = q.high;
        reusableTick.low            = q.low;
        reusableTick.close          = q.close;
        reusableTick.bid            = q.bid;
        reusableTick.ask            = q.ask;
        reusableTick.volume         = q.volume;
        reusableTick.oi             = q.oi;

        try (DocumentContext dc = appender.writingDocument()) {
            dc.wire()
              .write("ts") .int64(reusableTick.timestampNanos)
              .write("sym").text(reusableTick.symbol)
              .write("ltp").float64(reusableTick.ltp)
              .write("op") .float64(reusableTick.open)
              .write("hp") .float64(reusableTick.high)
              .write("lp") .float64(reusableTick.low)
              .write("cp") .float64(reusableTick.close)
              .write("bid").float64(reusableTick.bid)
              .write("ask").float64(reusableTick.ask)
              .write("vol").int64(reusableTick.volume)
              .write("oi") .int64(reusableTick.oi);
        }
    }
}
