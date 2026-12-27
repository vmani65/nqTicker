package path.to._40c.nqTicker.monitor;

import static path.to._40c.nqTicker.NqCoreConstants.IST;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Tails both nqTicker and nqCore log files, extracts meaningful business
 * events, and serves a mobile-optimised live dashboard at http://localhost:9195
 *
 * Run as a standalone process (separate JVM). Reads the last 24h of events on
 * startup then polls both files every 250ms for new lines.
 *
 * Paths configured in application.properties:
 *   log.aggregator.nq.path  — nqTicker nqTicker-app.log
 *   log.aggregator.nv.path  — nqCore   nqCore-app.log
 */
public class LogAggregatorService implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LogAggregatorService.class);

    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final DateTimeFormatter HM_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    // Matches: "2026-04-16 14:08:28.676 [thread] LEVEL  com.foo.Bar - message"  (Java/Logback)
    private static final Pattern LINE_RE = Pattern.compile(
            "^(\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d{3}) \\[.+?\\] (\\w+)\\s+\\S+ - (.+)$");

    // Matches: "2026-04-16 14:08:28,123 [INFO] message"  (Python logging)
    private static final Pattern AB_LINE_RE = Pattern.compile(
            "^(\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}),\\d{3} \\[(INFO|WARNING|ERROR)\\] (.+)$");
    private static final DateTimeFormatter AB_TS_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // ── Storage ───────────────────────────────────────────────────────────────

    private final Object         lock      = new Object();
    private final Deque<Event>   events    = new ArrayDeque<>(512);
    private static final long    MAX_AGE   = 24L * 60 * 60 * 1000;
    private static final int     MAX_ITEMS = 600;

    // ── Active waiting states (shown as banners on dashboard) ─────────────────

    private String activeGate1    = null;   // non-null = Gate 1 open, monitoring liquidity
    private String activeBuffer   = null;   // non-null = open buffer armed, waiting
    private String activeRecenter = null;   // non-null = realize-profits in flight

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    private volatile boolean running = true;
    private final Thread     nqTailer;
    private final Thread     nvTailer;
    private final Thread     abTailer;
    private final HttpServer server;

    public LogAggregatorService() throws Exception {
        nqTailer = new Thread(
                () -> tail(AccelPixConfig.NQ_LOG_PATH, "nQ", NQ_PATTERNS), "log-tailer-nq");
        nvTailer = new Thread(
                () -> tail(AccelPixConfig.NV_LOG_PATH, "nv", NV_PATTERNS), "log-tailer-nv");
        abTailer = new Thread(
                () -> tailAb(AccelPixConfig.AB_LOG_DIR), "log-tailer-ab");
        nqTailer.setDaemon(true);
        nvTailer.setDaemon(true);
        abTailer.setDaemon(true);

        server = HttpServer.create(
                new InetSocketAddress(AccelPixConfig.LOG_AGGREGATOR_PORT), 0);
        server.createContext("/",            ex -> send(ex, "text/html",       HTML));
        server.createContext("/api/events",  this::handleEvents);
        server.createContext("/api/state",   this::handleState);
        server.createContext("/api/symbols", this::handleSymbols);
        server.setExecutor(Executors.newSingleThreadExecutor(
                r -> new Thread(r, "log-agg-http")));
    }

    public void start() {
        nqTailer.start();
        nvTailer.start();
        abTailer.start();
        server.start();
        log.info("LogAggregatorService started - http://localhost:{}", AccelPixConfig.LOG_AGGREGATOR_PORT);
    }

    @Override
    public void close() {
        running = false;
        nqTailer.interrupt();
        nvTailer.interrupt();
        abTailer.interrupt();
        server.stop(0);
    }

    // ── Log tailer ────────────────────────────────────────────────────────────

    private void tail(String path, String source, List<LogPattern> patterns) {
        long offset = 0;
        while (running) {
            File file = new File(path);
            if (!file.exists()) { sleep(2000); continue; }
            try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
                raf.seek(offset);
                while (running) {
                    long len = raf.length();
                    if (len < offset) { offset = 0; raf.seek(0); }   // rotation
                    String line;
                    while ((line = raf.readLine()) != null) {
                        offset = raf.getFilePointer();
                        parseLine(source, line, patterns);
                    }
                    sleep(250);
                }
            } catch (Exception e) {
                log.warn("[{}] tailer error: {}", source, e.getMessage());
                sleep(2000);
            }
        }
    }

    private void parseLine(String source, String raw, List<LogPattern> patterns) {
        Matcher lm = LINE_RE.matcher(raw);
        if (!lm.matches()) return;
        long tsMs;
        try {
            tsMs = LocalDateTime.parse(lm.group(1), TS_FMT).atZone(IST).toInstant().toEpochMilli();
        } catch (Exception e) { return; }
        if (System.currentTimeMillis() - tsMs > MAX_AGE) return;

        String level = lm.group(2);
        String msg   = lm.group(3);
        for (LogPattern p : patterns) {
            Matcher m = p.pattern.matcher(msg);
            if (m.find()) {
                store(new Event(tsMs, source, level, p.category, p.extractor.apply(m)));
                return;
            }
        }
    }

    // ── AmiBroker automator tailer (date-rotating filenames) ─────────────────

    private static final DateTimeFormatter AB_DATE_FMT = DateTimeFormatter.ofPattern("yyyyMMdd");

    private String resolveAbLogPath(String logDir) {
        return logDir + "/ab_auto_" + LocalDate.now(IST).format(AB_DATE_FMT) + ".log";
    }

    private void tailAb(String logDir) {
        long   offset      = 0;
        String currentPath = null;
        while (running) {
            String todayPath = resolveAbLogPath(logDir);
            if (!todayPath.equals(currentPath)) {
                offset      = 0;          // new day → read from top
                currentPath = todayPath;
            }
            File file = new File(currentPath);
            if (!file.exists()) { sleep(2000); continue; }
            try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
                raf.seek(offset);
                while (running) {
                    if (!resolveAbLogPath(logDir).equals(currentPath)) break; // midnight rollover
                    long len = raf.length();
                    if (len < offset) { offset = 0; raf.seek(0); }            // truncation
                    String line;
                    while ((line = raf.readLine()) != null) {
                        offset = raf.getFilePointer();
                        parseAbLine(line);
                    }
                    sleep(250);
                }
            } catch (Exception e) {
                log.warn("[ab] tailer error: {}", e.getMessage());
                sleep(2000);
            }
        }
    }

    private void parseAbLine(String raw) {
        Matcher lm = AB_LINE_RE.matcher(raw);
        if (!lm.matches()) return;
        long tsMs;
        try {
            tsMs = LocalDateTime.parse(lm.group(1), AB_TS_FMT).atZone(IST).toInstant().toEpochMilli();
        } catch (Exception e) { return; }
        if (System.currentTimeMillis() - tsMs > MAX_AGE) return;

        // Python uses "WARNING"; normalise to "WARN" for the level dot CSS
        String level = "WARNING".equals(lm.group(2)) ? "WARN" : lm.group(2);
        String msg   = lm.group(3);
        for (LogPattern p : AB_PATTERNS) {
            Matcher m = p.pattern.matcher(msg);
            if (m.find()) {
                store(new Event(tsMs, "ab", level, p.category, p.extractor.apply(m)));
                return;
            }
        }
    }

    private void store(Event e) {
        synchronized (lock) {
            events.addFirst(e);
            long cutoff = System.currentTimeMillis() - MAX_AGE;
            while (!events.isEmpty() && events.peekLast().tsMs < cutoff) events.pollLast();
            if (events.size() > MAX_ITEMS) events.pollLast();
            updateBanners(e);
        }
    }

    // ── Active banner state machine ───────────────────────────────────────────

    private void updateBanners(Event e) {
        String msg = e.message;
        String cat = e.category;

        if ("RECENTER".equals(cat)) {
            if (msg.startsWith("Gate 1 open"))                                             activeGate1    = msg;
            else if (msg.startsWith("Gate 1 closed") || msg.startsWith("Trade closed") ||
                     msg.startsWith("Fired —")        || msg.startsWith("Aborted"))        activeGate1    = null;

            if (msg.startsWith("Start —"))                                                 activeRecenter = msg;
            else if (msg.startsWith("Done —") || msg.startsWith("ABORTED"))               activeRecenter = null;
        }
        if ("BUFFER".equals(cat)) {
            if (msg.startsWith("Armed") || msg.contains("→ nQ buffer"))      activeBuffer   = msg;
            else if (msg.contains("HIT") || msg.contains("Deadline") ||
                     msg.contains("done"))                                    activeBuffer   = null;
        }
    }

    // ── HTTP handlers ─────────────────────────────────────────────────────────

    private void handleEvents(HttpExchange ex) throws IOException {
        String query = ex.getRequestURI().getQuery();
        String cat   = qparam(query, "cat");
        long   since = qlong(query, "since", 0L);

        List<Event> copy;
        synchronized (lock) { copy = new ArrayList<>(events); }

        // Sort chronologically (two tailer threads may interleave)
        copy.sort(Comparator.comparingLong((Event ev) -> ev.tsMs).reversed());

        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (Event e : copy) {
            if (e.tsMs <= since) continue;
            if (cat != null && !cat.isEmpty() && !"ALL".equals(cat) && !cat.equals(e.category)) continue;
            if (!first) sb.append(',');
            first = false;
            sb.append(e.toJson());
        }
        send(ex, "application/json", sb.append(']').toString());
    }

    private void handleState(HttpExchange ex) throws IOException {
        String json;
        synchronized (lock) {
            json = "{\"gate1\":"    + jstr(activeGate1)    + "," +
                    "\"buffer\":"   + jstr(activeBuffer)   + "," +
                    "\"recenter\":" + jstr(activeRecenter) + "}";
        }
        send(ex, "application/json", json);
    }

    private void handleSymbols(HttpExchange ex) throws IOException {
        String tw = "—", rv = "—", rd = "—";
        try (Connection c = DriverManager.getConnection(
                "jdbc:sqlite:" + AccelPixConfig.SIGNALS_DB_PATH);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT this_week_symbol, rollover_symbol, rollover_day FROM weekly_symbol WHERE id=1")) {
            if (rs.next()) {
                tw = safe(rs.getString(1));
                rv = safe(rs.getString(2));
                rd = formatRolloverDay(rs.getString(3));
            }
        } catch (Exception e) {
            log.warn("handleSymbols: query failed - {}", e.getMessage());
        }
        send(ex, "application/json",
                "{\"thisWeek\":\"" + tw + "\",\"rollover\":\"" + rv + "\",\"rolloverDay\":\"" + rd + "\"}");
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static void send(HttpExchange ex, String type, String body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(200, b.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(b); }
    }

    private static String qparam(String q, String name) {
        if (q == null) return null;
        for (String kv : q.split("&")) {
            String[] p = kv.split("=", 2);
            if (p.length == 2 && name.equals(p[0])) return p[1];
        }
        return null;
    }

    private static long qlong(String q, String name, long def) {
        String v = qparam(q, name);
        if (v == null) return def;
        try { return Long.parseLong(v); } catch (NumberFormatException e) { return def; }
    }

    private static String jstr(String s) {
        return s == null ? "null" : "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String safe(String s) { return s == null || s.isBlank() ? "—" : s.trim(); }

    private static String formatRolloverDay(String raw) {
        if (raw == null || raw.isBlank()) return "—";
        try {
            long epochMs = Long.parseLong(raw.trim());
            return Instant.ofEpochMilli(epochMs).atZone(IST).toLocalDate().toString();
        } catch (NumberFormatException e) {
            return raw.trim();  // already a string like "2026-03-27"
        }
    }

    private void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) {}
    }

    // ── Inner types ───────────────────────────────────────────────────────────

    private record Event(long tsMs, String source, String level, String category, String message) {
        String toJson() {
            String t = Instant.ofEpochMilli(tsMs).atZone(IST).format(HM_FMT);
            String m = message.replace("\\", "\\\\").replace("\"", "\\\"");
            return String.format(
                    "{\"ts\":%d,\"time\":\"%s\",\"src\":\"%s\",\"level\":\"%s\",\"cat\":\"%s\",\"msg\":\"%s\"}",
                    tsMs, t, source, level, category, m);
        }
    }

    private record LogPattern(Pattern pattern, String category, Function<Matcher, String> extractor) {}

    private static LogPattern p(String regex, String cat, Function<Matcher, String> fn) {
        return new LogPattern(Pattern.compile(regex), cat, fn);
    }

    // ── nQ-ticker patterns ────────────────────────────────────────────────────

    private static final List<LogPattern> NQ_PATTERNS = List.of(
        p("Gateway initialised\\. Queue: (.+)",
                "GATEWAY",   m -> "Initialised — queue: " + m.group(1)),
        p("^Symbols: (.+)",
                "GATEWAY",   m -> "Symbols: " + m.group(1)),
        p("Gateway started\\. Poll interval: (.+)",
                "GATEWAY",   m -> "Started — poll " + m.group(1)),
        p("Loaded (\\d+) NIFTY option records across (\\d+) expiries",
                "GATEWAY",   m -> "Option master: " + m.group(1) + " records across " + m.group(2) + " expiries"),
        p("Gateway stopped",
                "GATEWAY",   m -> "Stopped"),
        p("ATM updated: strike=(\\S+) CE=(\\S+) PE=(\\S+)",
                "GATEWAY",   m -> "ATM → " + m.group(1) + "  |  " + m.group(2) + " / " + m.group(3)),
        p("Live trade \\| direction=(\\S+) baseline=([\\d.]+) \\| symbols armed: (.+)",
                "RECENTER",  m -> "Live trade — " + m.group(1) + " @ " + m.group(2) + " | armed: " + m.group(3)),
        p("Position symbols updated: (.+) \\(replaced:",
                "RECENTER",  m -> "Symbols updated: " + m.group(1)),
        p("Trade closed - evicting position symbols: (.+)",
                "RECENTER",  m -> "Trade closed — evicted: " + m.group(1)),
        p("Gate 1 OPEN.*profit=([\\d.]+)pts",
                "RECENTER",  m -> "Gate 1 open — " + m.group(1) + "pts profit"),
        p("Gate 1 CLOSED.*profit=([\\d.]+)pts dropped",
                "RECENTER",  m -> "Gate 1 closed — profit dropped below threshold"),
        p("Gate 1 CLOSED",
                "RECENTER",  m -> "Gate 1 closed"),
        p("Recenter firing \\| direction=(\\S+).*niftyLtp=([\\d.]+)",
                "RECENTER",  m -> "Firing — " + m.group(1) + " @ " + m.group(2)),
        p("Recenter fired successfully.*baseline=([\\d.]+)",
                "RECENTER",  m -> "Fired — new baseline " + m.group(1)),
        p("Recenter aborted",
                "RECENTER",  m -> "Aborted — trade was closed before firing"),
        p("Recenter HTTP call failed",
                "RECENTER",  m -> "HTTP call to nqCore failed"),
        p("realize-profits response: HTTP (\\d+) - (.+)",
                "RECENTER",  m -> "realize-profits → HTTP " + m.group(1) + "  " + m.group(2).trim()),
        p("\\[LIQUIDITY\\] (\\S+) spread widening.*spreadPct=([\\d.]+)%",
                "LIQUIDITY", m -> m.group(1) + "  widening " + m.group(2) + "%  — timer started"),
        p("\\[LIQUIDITY\\] (\\S+) spread normalised",
                "LIQUIDITY", m -> m.group(1) + "  spread normalised"),
        p("Recenter triggered \\| reason: (\\S+) SPREAD_EXPLODING \\| direction=(\\S+).*profit=([\\d.]+)pts",
                "LIQUIDITY", m -> m.group(1) + "  SPREAD_EXPLODING — triggered | " + m.group(2) + " profit " + m.group(3) + "pts"),
        p("Recenter triggered \\| reason: (\\S+) SPREAD_WIDE confirmed \\((\\d+)s\\) \\| direction=(\\S+).*profit=([\\d.]+)pts",
                "LIQUIDITY", m -> m.group(1) + "  wide " + m.group(2) + "s — triggered | " + m.group(3) + " profit " + m.group(4) + "pts"),
        p("Recenter triggered \\| reason: (\\S+) LTP_STALE_NO_BOOK \\| direction=(\\S+).*profit=([\\d.]+)pts",
                "LIQUIDITY", m -> m.group(1) + "  no book — triggered | " + m.group(2) + " profit " + m.group(3) + "pts"),
        p("Open buffer ARMED: open915=([\\d.]+).*target=([\\d.]+)",
                "BUFFER",    m -> "Armed — open " + m.group(1) + "  target " + m.group(2)),
        p("Open buffer: target HIT.*niftyLtp=([\\d.]+)",
                "BUFFER",    m -> "Target HIT @ " + m.group(1)),
        p("Open buffer: deadline.*niftyLtp=([\\d.]+)",
                "BUFFER",    m -> "Deadline 09:28:59 reached @ " + m.group(1)),
        p("execute-close response: HTTP (\\d+) - (.+)",
                "BUFFER",    m -> "execute-close → HTTP " + m.group(1) + "  " + m.group(2).trim()),
        p("Rollover check scheduled for (.+)",
                "ROLLOVER",  m -> "Check scheduled " + m.group(1)),
        p("Rollover trigger fired.*ltp=([\\d.]+)",
                "ROLLOVER",  m -> "Trigger fired @ " + m.group(1)),
        // Heartbeat-derived pipeline health. Every consumer logs the transition; surface only
        // sqlite-writer's (always running) so one outage is one timeline event, not six.
        p("\\[sqlite-writer\\] Feed DOWN",
                "CRITICAL",  m -> "FEED DOWN — no fresh gateway heartbeat"),
        p("\\[sqlite-writer\\] Feed UP",
                "SYSTEM",    m -> "Feed up — gateway heartbeat restored"),
        p("Feed DOWN - Gate 2 suspended",
                "RECENTER",  m -> "Gate 2 suspended — feed down (silence is not illiquidity)"),
        p("Feed UP - re-basing staleness clocks",
                "RECENTER",  m -> "Feed up — staleness clocks re-based")
    );

    // ── nqCore patterns ──────────────────────────────────────────────────────

    private static final List<LogPattern> NV_PATTERNS = List.of(
        p("ACCEPTED \\| action=(\\S+) \\| strategyName=\\S+ \\| signalType=(\\S+) \\| time=\\S+ \\| currentPrice=([\\d.]+) \\| prev=NONE",
                "SIGNAL",    m -> m.group(1) + "  " + m.group(2) + " @ " + m.group(3) + "  (first signal)"),
        p("ACCEPTED \\| action=(\\S+) \\| strategyName=\\S+ \\| signalType=(\\S+) \\| time=\\S+ \\| currentPrice=([\\d.]+) \\| prev",
                "SIGNAL",    m -> m.group(1) + "  " + m.group(2) + " @ " + m.group(3)),
        p("INVALID SEQUENCE REJECTED.*action=(\\S+).*signalType=(\\S+).*reason=(.+)",
                "SIGNAL",    m -> "Rejected — " + m.group(1) + " " + m.group(2) + ":  " + m.group(3).trim()),
        p("DUPLICATE ignored.*key=(\\S+)",
                "SIGNAL",    m -> "Duplicate suppressed — " + m.group(1)),
        p("9:15 AM long exit delegated.*openPrice=([\\d.]+)",
                "BUFFER",    m -> "9:15 long exit → nQ buffer @ " + m.group(1)),
        p("nQ-ticker arm-buffer call failed",
                "BUFFER",    m -> "Buffer arm FAILED — falling back to immediate close"),
        p("arm-buffer returned HTTP (\\d+) — (.+)",
                "BUFFER",    m -> "Buffer arm → HTTP " + m.group(1) + "  " + m.group(2).trim()),
        p("execute-close received.*currentPrice=([\\d.]+)",
                "BUFFER",    m -> "execute-close received @ " + m.group(1)),
        p("execute-close completed in (\\d+)ms",
                "BUFFER",    m -> "execute-close done (" + m.group(1) + "ms)"),
        p("Live Trade Being Opened",
                "TRADE",     m -> "Opening trade"),
        p("Trade opening operation failed",
                "TRADE",     m -> "Open FAILED — not all orders succeeded"),
        p("No Live trades to close",
                "TRADE",     m -> "Close signal received — no live trade"),
        p("No Live trades to rollover",
                "TRADE",     m -> "Rollover signal received — no live trade"),
        p("Live Trade being closed",
                "TRADE",     m -> "Closing trade"),
        p("Trade closing completed",
                "TRADE",     m -> "Trade closed"),
        p("Trade closing failed",
                "TRADE",     m -> "Close FAILED — not all orders succeeded"),
        p("Direct order placed for (\\S+) \\((\\d+) qty.*orderId=([^)]+)\\)",
                "ORDER",     m -> m.group(1) + "  qty " + m.group(2) + "  → " + m.group(3).trim()),
        p("Auto-sliced order placed for (\\S+) \\((\\d+) qty.*(\\d+) slices\\)",
                "ORDER",     m -> m.group(1) + "  qty " + m.group(2) + "  (" + m.group(3) + " slices)"),
        p("Auto-slice.*order failed for (\\S+)",
                "ORDER",     m -> "FAILED: " + m.group(1)),
        p("Close order failed for (\\S+)",
                "ORDER",     m -> "Close FAILED: " + m.group(1)),
        p("realizeProfits start \\| tradeId=(\\S+) direction=(\\S+) baseline=([-\\d.]+) currentPrice=([\\d.]+) effectiveProfit=([-\\d.]+)pts",
                "RECENTER",  m -> "Start — " + m.group(2) + "  baseline " + m.group(3) + " → current " + m.group(4) + "  (" + m.group(5) + "pts)"),
        p("realizeProfits ABORTED — effectiveProfit ([-\\d.]+)pts < ([\\d.]+)pts floor",
                "RECENTER",  m -> "ABORTED — " + m.group(1) + "pts below " + m.group(2) + "pts floor (no orders placed)"),
        p("realizeProfits: segment=([-\\d.]+)pts bankedPoints=([-\\d.]+) newBaseline=([\\d.]+)",
                "RECENTER",  m -> m.group(1) + "pts banked  |  total " + m.group(2) + "pts  |  new baseline " + m.group(3)),
        p("realizeProfits complete \\| tradeId=\\S+ bankedPoints=([-\\d.]+) newBaseline=([\\d.]+)",
                "RECENTER",  m -> "Done — " + m.group(1) + "pts banked  |  new baseline " + m.group(2)),
        p("realizeProfits: not all legs closed",
                "RECENTER",  m -> "ABORTED — partial close, manual check needed"),
        p("manual intervention needed",
                "CRITICAL",  m -> "MANUAL INTERVENTION NEEDED"),
        p("LTP map is empty.*aborting",
                "CRITICAL",  m -> "LTP map empty — trade operation aborted"),
        p("RollOver trigger received.*currentPrice=([\\d.]+)",
                "ROLLOVER",  m -> "Trigger received @ " + m.group(1)),
        p("RollOver skipped.*today=(\\S+).*rollover day=(\\S+)",
                "ROLLOVER",  m -> "Skipped — today " + m.group(1) + " ≠ rollover " + m.group(2)),
        p("RollOver skipped — already completed",
                "ROLLOVER",  m -> "Already done today"),
        p("RollOver day matched.*date=(\\S+).*currentPrice=([\\d.]+)",
                "ROLLOVER",  m -> "Day matched " + m.group(1) + " @ " + m.group(2) + " — executing"),
        p("rollover re-strike \\| segment=([-\\d.]+)pts bankedPoints=([-\\d.]+) newBaseline=([\\d.]+)",
                "ROLLOVER",  m -> "Re-strike — " + m.group(1) + "pts banked  |  total " + m.group(2) + "pts  |  new baseline " + m.group(3)),
        p("RollOver completed",
                "ROLLOVER",  m -> "Completed — symbol promoted"),
        p("Promoting rollover symbol to this week \\| (\\S+) -> (\\S+)",
                "SYMBOL",    m -> m.group(1) + " → " + m.group(2) + "  (now active thisWeek)"),
        p("Rollover day — promoting rollover symbol \\| (\\S+) -> thisWeek",
                "SYMBOL",    m -> m.group(1) + " promoted to thisWeek"),
        p("Post-open calc completed for trade id=(\\S+)",
                "SYSTEM",    m -> "Post-open calc done — trade " + m.group(1)),
        p("Post-close calc completed for trade id=(\\S+)",
                "SYSTEM",    m -> "Post-close calc done — trade " + m.group(1)),
        p("Cache initialization complete: (\\d+) signals cached, (\\d+) strategies",
                "SYSTEM",    m -> "Cache ready — " + m.group(1) + " signals, " + m.group(2) + " strategies")
    );

    // ── amibroker-automator patterns ──────────────────────────────────────────
    //
    // Only milestone events are captured — procedural chatter (waits, retries,
    // "Password entered", "Polling Gmail…") is intentionally excluded.

    private static final List<LogPattern> AB_PATTERNS = List.of(

        // ── Boot sequence (STARTUP) ───────────────────────────────────────────
        p("AmiBroker Morning Automation",
                "STARTUP", m -> "Morning automation started"),
        p("Today is (\\S+) \\(IST\\) — skipping automation",
                "STARTUP", m -> "Weekend (" + m.group(1) + ") — markets closed"),
        p("AmiBroker is not running — launching now",
                "STARTUP", m -> "AmiBroker not running — launching"),
        p("AmiBroker launched successfully",
                "STARTUP", m -> "AmiBroker launched"),
        p("AmiBroker did not open within the timeout",
                "STARTUP", m -> "AmiBroker FAILED to open"),
        p("All popups cleared \\((\\d+) dismissal",
                "STARTUP", m -> "Popups cleared (" + m.group(1) + ")"),
        p("No popup appeared within the timeout",
                "STARTUP", m -> "No popup — continuing"),
        p("Velocity restart command issued successfully",
                "STARTUP", m -> "Velocity restarted"),
        p("Could not trigger Velocity restart",
                "STARTUP", m -> "Velocity restart FAILED"),
        p("Port 8080 is already in use",
                "STARTUP", m -> "Spring Boot already running — skipping launch"),
        p("Spring Boot started successfully",
                "STARTUP", m -> "Spring Boot started"),
        p("Spring Boot did not become ready",
                "STARTUP", m -> "Spring Boot FAILED to start"),
        p("Spring Boot path not found",
                "STARTUP", m -> "Spring Boot path invalid — check config"),
        p("DONE — all tasks complete",
                "STARTUP", m -> "All tasks complete"),
        p("INCOMPLETE — Velocity restart failed",
                "STARTUP", m -> "INCOMPLETE — Velocity restart failed"),

        // ── Kite authentication flow (AUTH) ───────────────────────────────────
        p("Kite token already valid for today",
                "AUTH", m -> "Kite token valid — login skipped"),
        p("Kite token invalid \\(status=([^)]+)\\)",
                "AUTH", m -> "Stale Kite token (" + m.group(1) + ") — re-authenticating"),
        p("Starting Kite login flow in Edge",
                "AUTH", m -> "Kite login starting"),
        p("Navigated to Kite login page",
                "AUTH", m -> "Kite login page loaded"),
        p("Clicked 'SMS / email OTP'",
                "AUTH", m -> "OTP sent to email"),
        p("OTP received: (\\d{6})",
                "AUTH", m -> "OTP received"),
        p("OTP auto-submitted",
                "AUTH", m -> "OTP submitted — form auto-redirected"),
        p("Clicked Continue — waiting for redirect",
                "AUTH", m -> "OTP submitted — waiting for redirect"),
        p("Login successful — request token received",
                "AUTH", m -> "Request token captured"),
        p("Kite auth token saved successfully",
                "AUTH", m -> "Auth token saved to Spring Boot"),
        p("Kite connection verified",
                "AUTH", m -> "Kite connection verified — OK"),
        p("Kite connection test failed",
                "AUTH", m -> "Kite connection FAILED"),
        p("Automation complete — (\\d+) Nifty instruments",
                "AUTH", m -> "Done — " + m.group(1) + " Nifty instruments loaded"),
        p("Could not read OTP from Gmail",
                "AUTH", m -> "Gmail OTP FAILED — login aborted"),
        p("Kite login automation error: (.+)",
                "AUTH", m -> "Login error: " + m.group(1).trim()),
        p("Failed to get Kite login URL",
                "AUTH", m -> "Spring Boot login URL fetch FAILED"),
        p("Could not start Edge WebDriver",
                "AUTH", m -> "Edge WebDriver not found — place msedgedriver.exe next to .exe")
    );

    // ── Entry point ───────────────────────────────────────────────────────────

    public static void main(String[] args) throws Exception {
        try (LogAggregatorService svc = new LogAggregatorService()) {
            svc.start();
            Runtime.getRuntime().addShutdownHook(new Thread(svc::close));
            Thread.currentThread().join();
        }
    }

    // ── Dashboard HTML ────────────────────────────────────────────────────────

    private static final String HTML = """
        <!DOCTYPE html>
        <html lang="en">
        <head>
            <meta charset="UTF-8">
            <meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, user-scalable=no">
            <title>nQ Live</title>
            <style>
                *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
                :root {
                    --bg:       #0d1117;
                    --surface:  #161b22;
                    --surface2: #1c2128;
                    --border:   #21262d;
                    --border2:  #30363d;
                    --text:     #e6edf3;
                    --muted:    #7d8590;
                    --green:    #3fb950;
                    --amber:    #d29922;
                    --red:      #f85149;
                    --blue:     #58a6ff;
                    --purple:   #bc8cff;
                    --orange:   #f0883e;
                    --cyan:     #79c0ff;
                }
                html, body { height: 100%; }
                body {
                    background: var(--bg);
                    color: var(--text);
                    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
                    font-size: 14px;
                    -webkit-font-smoothing: antialiased;
                    overscroll-behavior: none;
                }

                /* ── Header ── */
                .header {
                    position: sticky; top: 0; z-index: 50;
                    background: var(--bg);
                    border-bottom: 1px solid var(--border);
                    padding: 14px 16px 10px;
                }
                .header-top {
                    display: flex; align-items: center; justify-content: space-between;
                    margin-bottom: 10px;
                }
                .app-name {
                    font-size: 17px; font-weight: 700; letter-spacing: -0.3px;
                    display: flex; align-items: center; gap: 8px;
                }
                .live-ring {
                    width: 10px; height: 10px; border-radius: 50%;
                    background: var(--green);
                    box-shadow: 0 0 0 0 rgba(63,185,80,.6);
                    animation: ring-pulse 2s infinite;
                }
                @keyframes ring-pulse {
                    0%   { box-shadow: 0 0 0 0 rgba(63,185,80,.6); }
                    70%  { box-shadow: 0 0 0 7px rgba(63,185,80,0); }
                    100% { box-shadow: 0 0 0 0 rgba(63,185,80,0); }
                }
                .clock { font-size: 13px; color: var(--muted); font-variant-numeric: tabular-nums; }

                /* ── Symbol strip ── */
                .sym-strip {
                    display: flex; gap: 0;
                    background: var(--surface2);
                    border-radius: 8px;
                    overflow: hidden;
                    border: 1px solid var(--border);
                }
                .sym-cell {
                    flex: 1; padding: 8px 12px;
                    border-right: 1px solid var(--border);
                }
                .sym-cell:last-child { border-right: none; }
                .sym-label {
                    font-size: 9px; text-transform: uppercase;
                    letter-spacing: 0.6px; color: var(--muted); margin-bottom: 3px;
                }
                .sym-val {
                    font-size: 13px; font-weight: 700;
                    font-family: 'SF Mono', 'Consolas', 'Courier New', monospace;
                }
                .sym-val.tw  { color: var(--green); }
                .sym-val.rv  { color: var(--amber); }
                .sym-val.rd  { color: var(--muted); font-size: 11px; font-weight: 400; }

                /* ── Active state banners ── */
                .banners { padding: 10px 16px 0; display: flex; flex-direction: column; gap: 8px; }
                .banner {
                    display: none;
                    border-radius: 10px; padding: 11px 14px;
                    border: 1px solid;
                    display: flex; align-items: flex-start; gap: 10px;
                }
                .banner.gate1    { background: rgba(45,34,9,.7); border-color: #9e6a03; animation: glow-a 2.5s infinite; }
                .banner.buffer   { background: rgba(36,27,53,.7); border-color: #6e40c9; animation: glow-p 2.5s infinite; }
                .banner.recenter { background: rgba(45,34,9,.7); border-color: #9e6a03; animation: glow-a 2.5s infinite; }
                @keyframes glow-a {
                    0%,100% { box-shadow: 0 0 6px rgba(210,153,34,.2); }
                    50%     { box-shadow: 0 0 18px rgba(210,153,34,.5); }
                }
                @keyframes glow-p {
                    0%,100% { box-shadow: 0 0 6px rgba(188,140,255,.2); }
                    50%     { box-shadow: 0 0 18px rgba(188,140,255,.5); }
                }
                .banner-icon { font-size: 18px; line-height: 1; flex-shrink: 0; margin-top: 1px; }
                .banner-title { font-size: 13px; font-weight: 600; color: var(--text); line-height: 1.3; }
                .banner-detail { font-size: 11px; color: var(--muted); margin-top: 3px; font-family: 'SF Mono', 'Consolas', monospace; }

                /* ── Filter chips ── */
                .filters {
                    padding: 12px 16px 0;
                    display: flex; gap: 6px;
                    overflow-x: auto; scrollbar-width: none; -webkit-overflow-scrolling: touch;
                }
                .filters::-webkit-scrollbar { display: none; }
                .chip {
                    flex-shrink: 0;
                    font-size: 11px; font-weight: 600;
                    padding: 5px 13px; border-radius: 20px;
                    border: 1px solid var(--border2);
                    background: transparent; color: var(--muted);
                    cursor: pointer; text-transform: uppercase; letter-spacing: 0.4px;
                    transition: all .15s; white-space: nowrap; -webkit-tap-highlight-color: transparent;
                }
                .chip.on { background: var(--surface2); color: var(--text); border-color: #444c56; }

                /* ── Events list ── */
                .events { padding: 10px 16px 80px; display: flex; flex-direction: column; gap: 7px; }

                /* ── Event card ── */
                .card {
                    background: var(--surface);
                    border: 1px solid var(--border);
                    border-radius: 10px;
                    padding: 11px 13px;
                    transition: border-color .15s;
                }
                .card:hover, .card:active { border-color: var(--border2); }
                .card.crit { border-color: #8b1a1a; animation: glow-r 2s infinite; }
                @keyframes glow-r {
                    0%,100% { box-shadow: 0 0 6px rgba(248,81,73,.2); }
                    50%     { box-shadow: 0 0 16px rgba(248,81,73,.5); }
                }
                .card-meta {
                    display: flex; align-items: center; gap: 7px; margin-bottom: 7px;
                }
                .card-time {
                    font-size: 11px; color: var(--muted);
                    font-family: 'SF Mono', 'Consolas', monospace;
                    flex-shrink: 0; letter-spacing: 0.2px;
                }
                .src {
                    font-size: 10px; font-weight: 700; padding: 2px 7px; border-radius: 4px;
                    flex-shrink: 0; letter-spacing: 0.5px; text-transform: uppercase;
                }
                .src.nQ { background: #1a2d4a; color: #58a6ff; border: 1px solid #1f6feb; }
                .src.nv { background: #1a2f1a; color: #3fb950; border: 1px solid #2ea043; }
                .src.ab { background: #2d1e0a; color: #f0883e; border: 1px solid #bd561d; }
                .cat {
                    font-size: 10px; font-weight: 600; padding: 2px 8px; border-radius: 4px;
                    flex-shrink: 0; letter-spacing: 0.4px; text-transform: uppercase;
                }
                .lvl {
                    width: 6px; height: 6px; border-radius: 50%; flex-shrink: 0; margin-left: auto;
                }
                .lvl.INFO  { background: #3fb950; }
                .lvl.WARN  { background: #d29922; }
                .lvl.ERROR { background: #f85149; }
                .card-msg {
                    font-size: 13px; color: var(--text); line-height: 1.45; font-weight: 500;
                    font-variant-numeric: tabular-nums;
                }

                /* ── Empty ── */
                .empty {
                    text-align: center; padding: 60px 20px; color: var(--muted);
                    font-size: 13px; display: none;
                }
                .empty-icon { font-size: 36px; margin-bottom: 12px; opacity: .5; }
            </style>
        </head>
        <body>

        <div class="header">
            <div class="header-top">
                <div class="app-name"><div class="live-ring"></div>nQ Live</div>
                <div class="clock" id="clock">—</div>
            </div>
            <div class="sym-strip">
                <div class="sym-cell">
                    <div class="sym-label">This Week</div>
                    <div class="sym-val tw" id="sym-tw">—</div>
                </div>
                <div class="sym-cell">
                    <div class="sym-label">Rollover</div>
                    <div class="sym-val rv" id="sym-rv">—</div>
                </div>
                <div class="sym-cell">
                    <div class="sym-label">Rollover Day</div>
                    <div class="sym-val rd" id="sym-rd">—</div>
                </div>
            </div>
        </div>

        <div class="banners" id="banners">
            <div class="banner gate1" id="bn-gate1" style="display:none">
                <div class="banner-icon">⚡</div>
                <div>
                    <div class="banner-title">Gate 1 Open · Monitoring Liquidity</div>
                    <div class="banner-detail" id="bn-gate1-d"></div>
                </div>
            </div>
            <div class="banner buffer" id="bn-buffer" style="display:none">
                <div class="banner-icon">⏳</div>
                <div>
                    <div class="banner-title">Buffer Active · Waiting for Target or 09:28:59</div>
                    <div class="banner-detail" id="bn-buffer-d"></div>
                </div>
            </div>
            <div class="banner recenter" id="bn-recenter" style="display:none">
                <div class="banner-icon">↺</div>
                <div>
                    <div class="banner-title">Realizing Profits · In Progress</div>
                    <div class="banner-detail" id="bn-recenter-d"></div>
                </div>
            </div>
        </div>

        <div class="filters" id="filters">
            <button class="chip on"  data-cat="ALL">All</button>
            <button class="chip"     data-cat="STARTUP">Startup</button>
            <button class="chip"     data-cat="AUTH">Auth</button>
            <button class="chip"     data-cat="TRADE">Trade</button>
            <button class="chip"     data-cat="ORDER">Orders</button>
            <button class="chip"     data-cat="SIGNAL">Signals</button>
            <button class="chip"     data-cat="RECENTER">Recenter</button>
            <button class="chip"     data-cat="BUFFER">Buffer</button>
            <button class="chip"     data-cat="ROLLOVER">Rollover</button>
            <button class="chip"     data-cat="SYMBOL">Symbol</button>
            <button class="chip"     data-cat="LIQUIDITY">Liquidity</button>
            <button class="chip"     data-cat="GATEWAY">Gateway</button>
            <button class="chip"     data-cat="ERRORS">Errors</button>
        </div>

        <div class="events" id="events">
            <div class="empty" id="empty">
                <div class="empty-icon">📡</div>
                <div>Waiting for events…</div>
            </div>
        </div>

        <script>
            const CAT = {
                TRADE:    ['#1a2f1a','#3fb950','#2ea043'],
                ORDER:    ['#1a2440','#58a6ff','#1f6feb'],
                RECENTER: ['#2d2209','#d29922','#9e6a03'],
                BUFFER:   ['#241b35','#bc8cff','#6e40c9'],
                ROLLOVER: ['#2d1f09','#f0883e','#bd561d'],
                SIGNAL:   ['#112030','#79c0ff','#1158a6'],
                LIQUIDITY:['#2d0f0f','#f85149','#8b1a1a'],
                GATEWAY:  ['#1c2128','#8b949e','#30363d'],
                SYMBOL:   ['#0d2d1a','#39d353','#196c2e'],
                SYSTEM:   ['#1c2128','#7d8590','#30363d'],
                CRITICAL: ['#3d0000','#ff7b72','#8b0000'],
                STARTUP:  ['#0e2020','#56d364','#2ea043'],
                AUTH:     ['#1e1530','#b392f0','#553098'],
            };

            let activeFilter = 'ALL';
            let lastTs = 0;

            function catStyle(cat) {
                const c = CAT[cat] || CAT.SYSTEM;
                return 'background:' + c[0] + ';color:' + c[1] + ';border:1px solid ' + c[2];
            }

            function esc(s) {
                return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
            }

            function makeCard(e) {
                const isCrit = e.cat === 'CRITICAL';
                return '<div class="card' + (isCrit?' crit':'') + '" data-cat="' + e.cat + '" data-lvl="' + e.level + '">'
                    + '<div class="card-meta">'
                    + '<span class="card-time">' + e.time + '</span>'
                    + '<span class="src ' + e.src + '">' + e.src + '</span>'
                    + '<span class="cat" style="' + catStyle(e.cat) + '">' + e.cat + '</span>'
                    + '<span class="lvl ' + e.level + '"></span>'
                    + '</div>'
                    + '<div class="card-msg">' + esc(e.msg) + '</div>'
                    + '</div>';
            }

            function isVisible(card) {
                const cat = card.dataset.cat, lvl = card.dataset.lvl;
                if (activeFilter === 'ALL')    return true;
                if (activeFilter === 'ERRORS') return lvl === 'WARN' || lvl === 'ERROR';
                return activeFilter === cat;
            }

            function refilter() {
                let shown = 0;
                document.querySelectorAll('.card').forEach(c => {
                    const v = isVisible(c);
                    c.style.display = v ? '' : 'none';
                    if (v) shown++;
                });
                document.getElementById('empty').style.display = shown === 0 ? 'block' : 'none';
            }

            function tick() {
                const now = new Date();
                document.getElementById('clock').textContent =
                    now.toLocaleTimeString('en-IN', {hour12: false, timeZone: 'Asia/Kolkata'});
            }

            async function fetchSymbols() {
                try {
                    const s = await fetch('/api/symbols').then(r => r.json());
                    document.getElementById('sym-tw').textContent = s.thisWeek  || '—';
                    document.getElementById('sym-rv').textContent = s.rollover  || '—';
                    document.getElementById('sym-rd').textContent = s.rolloverDay || '—';
                } catch(_) {}
            }

            async function fetchState() {
                try {
                    const s = await fetch('/api/state').then(r => r.json());
                    toggle('bn-gate1',    'bn-gate1-d',    s.gate1);
                    toggle('bn-buffer',   'bn-buffer-d',   s.buffer);
                    toggle('bn-recenter', 'bn-recenter-d', s.recenter);
                } catch(_) {}
            }

            function toggle(id, detailId, val) {
                const el = document.getElementById(id);
                const dd = document.getElementById(detailId);
                if (val) { el.style.display = 'flex'; dd.textContent = val; }
                else      { el.style.display = 'none'; }
            }

            async function fetchEvents() {
                try {
                    const evs = await fetch('/api/events?since=' + lastTs).then(r => r.json());
                    if (!evs.length) return;

                    const container = document.getElementById('events');
                    const empty     = document.getElementById('empty');

                    evs.forEach(e => {
                        if (e.ts > lastTs) lastTs = e.ts;
                        const div = document.createElement('div');
                        div.innerHTML = makeCard(e);
                        const card = div.firstElementChild;
                        if (!isVisible(card)) card.style.display = 'none';
                        container.insertBefore(card, empty.nextSibling || container.firstChild);
                    });

                    const shown = [...container.querySelectorAll('.card')]
                        .filter(c => c.style.display !== 'none').length;
                    empty.style.display = shown === 0 ? 'block' : 'none';
                } catch(_) {}
            }

            // ── Filter chip clicks ──
            document.querySelectorAll('.chip').forEach(btn => {
                btn.addEventListener('click', () => {
                    document.querySelectorAll('.chip').forEach(b => b.classList.remove('on'));
                    btn.classList.add('on');
                    activeFilter = btn.dataset.cat;
                    refilter();
                });
            });

            // ── Boot ──
            tick();
            fetchSymbols();
            fetchState();
            fetchEvents();

            setInterval(tick,         1000);
            setInterval(fetchState,   2000);
            setInterval(fetchEvents,  2000);
            setInterval(fetchSymbols, 30000);
        </script>
        </body>
        </html>
        """;
}
