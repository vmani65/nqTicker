package path.to._40c.nqTicker.monitor;

import static path.to._40c.nqTicker.NqCoreConstants.IST;
import static path.to._40c.nqTicker.NqCoreConstants.NIFTY1;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Embedded HTTP monitoring dashboard at http://localhost:{@link AccelPixConfig#MONITOR_PORT}
 *
 * Three-column layout: NIFTY-1 | ATM CE | ATM PE — each with live price + own tick table.
 *
 * The LIVE/DISCONNECTED badge reports pipeline health as the host consumer sees it from the
 * gateway's heartbeats — NOT the age of the last data tick. On a change-only feed a quiet
 * market produces no ticks, and that must not read as "disconnected"; conversely a dead
 * gateway must read as down even while old ticks are still being replayed.
 */
public class MonitorServer implements AutoCloseable {

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    /** Feed-pipeline health, supplied by the hosting consumer (heartbeat-derived). */
    private final java.util.function.BooleanSupplier feedUp;

    // Written by SqliteTickWriter on every tick
    private volatile long   lastTickMs = 0;
    private volatile double lastLtp    = 0;
    private volatile String lastCeSym  = "";
    private volatile String lastPeSym  = "";

    // Row-count state, maintained incrementally from the live tick stream instead of by
    // re-querying SQLite every few seconds (a COUNT(*) over the multi-GB table was pinning a
    // whole CPU core). Seeded once from the DB at startup so restarts mid-session stay accurate,
    // then incremented per tick. All mutations happen on the single Chronicle consumer thread
    // (via onTick); the status scheduler only reads them.
    private volatile LocalDate counterDay      = null;
    private volatile long      niftyTodayCount = 0;
    private volatile long      totalTodayCount = 0;
    private volatile long      todayMinTs      = 0;   // first NIFTY-1 tick ts today (0 = none)
    private volatile long      todayMaxTs      = 0;   // last  NIFTY-1 tick ts today

    private record TickRow(long tsMs, double ltp, long vol, long oi) {}

    private final Object              niftyLock = new Object();
    private final Object              ceLock    = new Object();
    private final Object              peLock    = new Object();
    private final ArrayDeque<TickRow> niftyBuf  = new ArrayDeque<>(51);
    private final ArrayDeque<TickRow> ceBuf     = new ArrayDeque<>(51);
    private final ArrayDeque<TickRow> peBuf     = new ArrayDeque<>(51);

    private final HttpServer server;
    private final Connection db;

    private final AtomicReference<String> statusCache = new AtomicReference<>(
            "{\"streaming\":false,\"lastLtp\":0,\"lastTickTime\":\"\"," +
            "\"dbOk\":false,\"dbPartial\":false,\"dbDetail\":\"Initialising...\"," +
            "\"niftyCount\":0,\"totalCount\":0,\"atmCe\":\"\",\"atmPe\":\"\"}");
    private final ScheduledExecutorService statusScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "monitor-status");
                t.setDaemon(true);
                return t;
            });

    public MonitorServer(java.util.function.BooleanSupplier feedUp) throws Exception {
        this.feedUp = feedUp;
        db = DriverManager.getConnection("jdbc:sqlite:" + AccelPixConfig.SQLITE_DB_PATH);
        try (Statement st = db.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL");
        }

        server = HttpServer.create(new InetSocketAddress(AccelPixConfig.MONITOR_PORT), 0);
        server.createContext("/",           ex -> send(ex, "text/html",       HTML));
        server.createContext("/api/status", this::handleStatus);
        server.createContext("/api/ticks",  this::handleTicks);
        server.setExecutor(Executors.newSingleThreadExecutor());
        server.start();

        seedCountersFromDb();
        statusScheduler.scheduleAtFixedRate(this::refreshStatusCache, 0, 3, TimeUnit.SECONDS);
    }

    /**
     * One-time baseline of today's row counts from the DB, so a mid-session restart reports
     * true totals rather than only ticks seen since startup. Both queries are index-backed
     * (per-sym via idx_sym_ts, total via idx_ts) so this is cheap even on a large table.
     */
    private void seedCountersFromDb() {
        LocalDate today      = LocalDate.now(IST);
        long      todayStart = today.atStartOfDay(IST).toInstant().toEpochMilli();
        long      todayEnd   = today.plusDays(1).atStartOfDay(IST).toInstant().toEpochMilli();

        long nCount = 0, minTs = 0, maxTs = 0, tCount = 0;
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM nifty_ticks " +
                "WHERE sym=? AND ts_ms >= ? AND ts_ms < ?")) {
            ps.setString(1, NIFTY1);
            ps.setLong(2, todayStart);
            ps.setLong(3, todayEnd);
            ResultSet rs = ps.executeQuery();
            if (rs.next()) { nCount = rs.getLong(1); minTs = rs.getLong(2); maxTs = rs.getLong(3); }
        } catch (SQLException ignored) {}

        try (PreparedStatement ps = db.prepareStatement(
                "SELECT COUNT(*) FROM nifty_ticks WHERE ts_ms >= ? AND ts_ms < ?")) {
            ps.setLong(1, todayStart);
            ps.setLong(2, todayEnd);
            ResultSet rs = ps.executeQuery();
            if (rs.next()) tCount = rs.getLong(1);
        } catch (SQLException ignored) {}

        niftyTodayCount = nCount;
        totalTodayCount = tCount;
        todayMinTs      = minTs;
        todayMaxTs      = maxTs;
        counterDay      = today;
    }

    /** Called by SqliteTickWriter on every tick received from Chronicle. */
    public void onTick(long tsMs, String sym, double ltp, long vol, long oi) {
        rollCountersIfNewDay(tsMs);
        totalTodayCount++;                 // every tick stored by the writer also lands here

        TickRow row = new TickRow(tsMs, ltp, vol, oi);
        if (NIFTY1.equals(sym)) {
            lastTickMs = tsMs; lastLtp = ltp;
            niftyTodayCount++;
            if (todayMinTs == 0 || tsMs < todayMinTs) todayMinTs = tsMs;
            if (tsMs > todayMaxTs)                     todayMaxTs = tsMs;
            synchronized (niftyLock) { pushRow(niftyBuf, row); }
        } else if (sym.endsWith("CE")) {
            lastCeSym = sym;
            synchronized (ceLock) { pushRow(ceBuf, row); }
        } else if (sym.endsWith("PE")) {
            lastPeSym = sym;
            synchronized (peLock) { pushRow(peBuf, row); }
        }
    }

    private static void pushRow(ArrayDeque<TickRow> buf, TickRow row) {
        buf.addFirst(row);
        if (buf.size() > 50) buf.removeLast();
    }

    /** Reset today's counters when the first tick of a new IST day arrives. */
    private void rollCountersIfNewDay(long tsMs) {
        LocalDate day = Instant.ofEpochMilli(tsMs).atZone(IST).toLocalDate();
        if (!day.equals(counterDay)) {
            niftyTodayCount = 0;
            totalTodayCount = 0;
            todayMinTs      = 0;
            todayMaxTs      = 0;
            counterDay      = day;
        }
    }

    // ── Handlers ───────────────────────────────────────────────────────────────

    private void handleStatus(HttpExchange ex) throws IOException {
        send(ex, "application/json", statusCache.get());
    }

    private void refreshStatusCache() {
        try {
            LocalDate today      = LocalDate.now(IST);
            long      marketOpen = today.atTime(9, 15).atZone(IST).toInstant().toEpochMilli();
            long      mktClose   = today.atTime(15, 30).atZone(IST).toInstant().toEpochMilli();
            long      now        = System.currentTimeMillis();

            // Counts come from the in-memory tallies (seeded once, then incremented per tick) —
            // no per-refresh SQLite scan. If the latest counters are for a prior day (e.g. before
            // the first tick of a new session), report zero rather than yesterday's totals.
            boolean sameDay    = today.equals(counterDay);
            long    niftyCount = sameDay ? niftyTodayCount : 0;
            long    totalCount = sameDay ? totalTodayCount : 0;
            long    minTs      = sameDay ? todayMinTs      : 0;
            long    maxTs      = sameDay ? todayMaxTs      : 0;

            // Heartbeat-derived pipeline health — never inferred from data-tick age
            // (a quiet market is not a disconnect, and a replayed backlog is not "live").
            boolean streaming = feedUp.getAsBoolean();
            boolean dbOk, dbPartial;
            String  dbDetail;

            if (niftyCount == 0) {
                dbOk = false; dbPartial = false; dbDetail = "No records for today";
            } else {
                String firstIst = Instant.ofEpochMilli(minTs).atZone(IST).format(TIME_FMT);
                String lastIst  = Instant.ofEpochMilli(maxTs).atZone(IST).format(TIME_FMT);
                dbDetail = firstIst + " \u2192 " + lastIst;
                boolean hasOpen  = minTs <= marketOpen + 60_000;
                boolean hasClose = maxTs >= mktClose   - 60_000;
                dbOk      = hasOpen && (now > mktClose ? hasClose : true);
                dbPartial = !dbOk;
            }

            String lastTickTime = lastTickMs == 0 ? ""
                    : Instant.ofEpochMilli(lastTickMs).atZone(IST).format(TIME_FMT);

            statusCache.set(String.format(
                    "{\"streaming\":%b,\"lastLtp\":%.2f,\"lastTickTime\":\"%s\"," +
                    "\"dbOk\":%b,\"dbPartial\":%b,\"dbDetail\":\"%s\"," +
                    "\"niftyCount\":%d,\"totalCount\":%d," +
                    "\"atmCe\":\"%s\",\"atmPe\":\"%s\"}",
                    streaming, lastLtp, lastTickTime,
                    dbOk, dbPartial, dbDetail,
                    niftyCount, totalCount, lastCeSym, lastPeSym));
        } catch (Exception ignored) {}
    }

    private void handleTicks(HttpExchange ex) throws IOException {
        String json = "{\"nifty\":" + serializeBuf(niftyBuf, niftyLock) +
                      ",\"ce\":"    + serializeBuf(ceBuf, ceLock) +
                      ",\"pe\":"    + serializeBuf(peBuf, peLock) + "}";
        send(ex, "application/json", json);
    }

    private String serializeBuf(ArrayDeque<TickRow> buf, Object lock) {
        List<TickRow> snap;
        synchronized (lock) { snap = new ArrayList<>(buf); }
        if (snap.isEmpty()) return "[]";
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (TickRow r : snap) {
            if (!first) sb.append(',');
            first = false;
            String time = Instant.ofEpochMilli(r.tsMs()).atZone(IST).format(TIME_FMT);
            sb.append(String.format("{\"time\":\"%s\",\"ltp\":%.2f,\"vol\":%d,\"oi\":%d}",
                    time, r.ltp(), r.vol(), r.oi()));
        }
        return sb.append(']').toString();
    }

    private static void send(HttpExchange ex, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        ex.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(bytes); }
    }

    @Override
    public void close() {
        statusScheduler.shutdownNow();
        server.stop(0);
        try { db.close(); } catch (SQLException ignored) {}
    }

    // ── Dashboard HTML ─────────────────────────────────────────────────────────

    private static final String HTML = """
        <!DOCTYPE html>
        <html lang="en">
        <head>
            <meta charset="UTF-8">
            <title>nQ Monitor</title>
            <style>
                *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
                body {
                    background: #f0f2f5;
                    color: #1a202c;
                    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
                    font-size: 13px;
                    padding: 20px;
                    min-height: 100vh;
                }
                /* ── Header ── */
                .header {
                    display: flex;
                    align-items: center;
                    justify-content: space-between;
                    margin-bottom: 16px;
                    padding-bottom: 14px;
                    border-bottom: 1px solid #d8dde8;
                }
                .title { font-size: 15px; font-weight: 700; color: #1a202c; letter-spacing: 0.3px; }
                .header-right { display: flex; align-items: center; gap: 10px; }
                .updated { color: #8a94a6; font-size: 11px; }
                /* ── Badges ── */
                .badge {
                    display: inline-flex; align-items: center; gap: 5px;
                    font-size: 10px; font-weight: 700; padding: 3px 9px;
                    border-radius: 3px; text-transform: uppercase; letter-spacing: 0.5px;
                }
                .badge.live    { background: #e6f6f4; color: #0d8a7e; border: 1px solid #b2deda; }
                .badge.dead    { background: #fdecea; color: #c0392b; border: 1px solid #f5b7b1; }
                .badge.ok      { background: #e6f6f4; color: #0d8a7e; border: 1px solid #b2deda; }
                .badge.partial { background: #fef9e7; color: #b7770d; border: 1px solid #f9e4a0; }
                .badge.none    { background: #f4f5f7; color: #8a94a6; border: 1px solid #d8dde8; }
                .dot { width: 6px; height: 6px; border-radius: 50%; display: inline-block; }
                .dot.green  { background: #0d8a7e; box-shadow: 0 0 5px #0d8a7e; animation: pulse 1.5s infinite; }
                .dot.red    { background: #c0392b; }
                .dot.yellow { background: #b7770d; }
                .dot.gray   { background: #b0b8c8; }
                @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.35} }
                /* ── Status strip ── */
                .strip {
                    display: flex; gap: 8px; margin-bottom: 16px;
                    padding: 10px 16px;
                    background: #ffffff;
                    border: 1px solid #d8dde8;
                    border-radius: 6px;
                    box-shadow: 0 1px 3px rgba(0,0,0,.05);
                }
                .strip-item { display: flex; align-items: center; gap: 6px; }
                .strip-item + .strip-item { padding-left: 14px; border-left: 1px solid #e8ecf2; }
                .strip-label { color: #8a94a6; font-size: 10px; text-transform: uppercase; letter-spacing: 0.5px; }
                .strip-value { font-size: 12px; color: #3a4358; font-weight: 600; font-variant-numeric: tabular-nums; }
                .strip-spacer { flex: 1; }
                /* ── Columns ── */
                .columns { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 14px; }
                .col {
                    background: #ffffff;
                    border: 1px solid #d8dde8;
                    border-radius: 6px;
                    overflow: hidden;
                    display: flex; flex-direction: column;
                    box-shadow: 0 1px 4px rgba(0,0,0,.06);
                }
                .col-head {
                    display: flex; align-items: center; justify-content: space-between;
                    padding: 11px 16px;
                    background: #f7f9fc;
                    border-bottom: 1px solid #d8dde8;
                }
                .col-label {
                    font-size: 10px; font-weight: 700;
                    text-transform: uppercase; letter-spacing: 1px;
                }
                .col-label.nifty { color: #1a56db; }
                .col-label.ce    { color: #0d8a7e; }
                .col-label.pe    { color: #c0392b; }
                .col-sym { font-size: 10px; color: #8a94a6; font-family: monospace; }
                /* ── Price block ── */
                .price-block {
                    padding: 16px;
                    border-bottom: 1px solid #e8ecf2;
                    background: #ffffff;
                }
                .ltp {
                    font-size: 34px; font-weight: 700;
                    letter-spacing: -0.5px; line-height: 1;
                    color: #1a202c; margin-bottom: 5px;
                    transition: color .15s;
                    font-variant-numeric: tabular-nums;
                }
                .ltp.up   { color: #0d8a7e; }
                .ltp.down { color: #c0392b; }
                .price-time { font-size: 10px; color: #8a94a6; font-family: monospace; }
                /* ── Stats ── */
                .stats { display: grid; grid-template-columns: 1fr 1fr; border-bottom: 1px solid #e8ecf2; }
                .stat { padding: 10px 16px; background: #f7f9fc; }
                .stat:first-child { border-right: 1px solid #e8ecf2; }
                .stat-label {
                    font-size: 9px; color: #8a94a6;
                    text-transform: uppercase; letter-spacing: 0.5px; margin-bottom: 4px;
                }
                .stat-value {
                    font-size: 13px; font-weight: 600; color: #3a4358;
                    font-variant-numeric: tabular-nums;
                }
                /* ── Tick table ── */
                .scroll { flex: 1; overflow-y: auto; max-height: 340px;
                           scrollbar-width: thin; scrollbar-color: #d8dde8 transparent; }
                table { width: 100%; border-collapse: collapse; }
                thead th {
                    position: sticky; top: 0;
                    background: #f7f9fc;
                    color: #8a94a6; font-size: 9px;
                    text-transform: uppercase; letter-spacing: 0.5px;
                    padding: 7px 16px; text-align: left;
                    border-bottom: 1px solid #d8dde8;
                    font-weight: 600;
                }
                tbody td {
                    padding: 4px 16px;
                    font-size: 11px; font-family: monospace;
                    border-bottom: 1px solid #f0f2f5;
                    color: #3a4358;
                }
                tbody tr:hover td { background: #f7f9fc; }
                .up   { color: #0d8a7e !important; }
                .down { color: #c0392b !important; }
                .no-data { padding: 20px 16px; text-align: center; color: #8a94a6; font-size: 11px; }
            </style>
        </head>
        <body>

            <div class="header">
                <div class="title">nQ Ticker Monitor</div>
                <div class="header-right">
                    <span class="updated" id="updated">—</span>
                    <div id="stream-badge"><span class="badge dead"><span class="dot gray"></span>—</span></div>
                    <div id="db-badge"><span class="badge none"><span class="dot gray"></span>—</span></div>
                </div>
            </div>

            <div class="strip">
                <div class="strip-item">
                    <span class="strip-label">Coverage</span>
                    <span class="strip-value" id="db-detail">—</span>
                </div>
                <div class="strip-item">
                    <span class="strip-label">NIFTY-1</span>
                    <span class="strip-value" id="nifty-count">—</span>
                </div>
                <div class="strip-item">
                    <span class="strip-label">Options</span>
                    <span class="strip-value" id="opt-count">—</span>
                </div>
                <div class="strip-spacer"></div>
                <div class="strip-item">
                    <span class="strip-label">Total Today</span>
                    <span class="strip-value" id="total-count">—</span>
                </div>
            </div>

            <div class="columns">
                <!-- NIFTY-1 -->
                <div class="col">
                    <div class="col-head">
                        <span class="col-label nifty">NIFTY 50</span>
                        <span class="col-sym">NIFTY-1</span>
                    </div>
                    <div class="price-block">
                        <div class="ltp" id="n-ltp">—</div>
                        <div class="price-time" id="n-time">—</div>
                    </div>
                    <div class="stats">
                        <div class="stat">
                            <div class="stat-label">Volume</div>
                            <div class="stat-value" id="n-vol">—</div>
                        </div>
                        <div class="stat">
                            <div class="stat-label">Open Interest</div>
                            <div class="stat-value" id="n-oi">—</div>
                        </div>
                    </div>
                    <div class="scroll">
                        <table>
                            <thead><tr><th>Time (IST)</th><th>LTP</th><th>Volume</th></tr></thead>
                            <tbody id="n-rows"></tbody>
                        </table>
                    </div>
                </div>

                <!-- CE -->
                <div class="col">
                    <div class="col-head">
                        <span class="col-label ce">Call — CE</span>
                        <span class="col-sym" id="ce-sym">—</span>
                    </div>
                    <div class="price-block">
                        <div class="ltp" id="ce-ltp">—</div>
                        <div class="price-time" id="ce-time">—</div>
                    </div>
                    <div class="stats">
                        <div class="stat">
                            <div class="stat-label">Volume</div>
                            <div class="stat-value" id="ce-vol">—</div>
                        </div>
                        <div class="stat">
                            <div class="stat-label">Open Interest</div>
                            <div class="stat-value" id="ce-oi">—</div>
                        </div>
                    </div>
                    <div class="scroll">
                        <table>
                            <thead><tr><th>Time (IST)</th><th>LTP</th><th>Volume</th></tr></thead>
                            <tbody id="ce-rows"></tbody>
                        </table>
                    </div>
                </div>

                <!-- PE -->
                <div class="col">
                    <div class="col-head">
                        <span class="col-label pe">Put — PE</span>
                        <span class="col-sym" id="pe-sym">—</span>
                    </div>
                    <div class="price-block">
                        <div class="ltp" id="pe-ltp">—</div>
                        <div class="price-time" id="pe-time">—</div>
                    </div>
                    <div class="stats">
                        <div class="stat">
                            <div class="stat-label">Volume</div>
                            <div class="stat-value" id="pe-vol">—</div>
                        </div>
                        <div class="stat">
                            <div class="stat-label">Open Interest</div>
                            <div class="stat-value" id="pe-oi">—</div>
                        </div>
                    </div>
                    <div class="scroll">
                        <table>
                            <thead><tr><th>Time (IST)</th><th>LTP</th><th>Volume</th></tr></thead>
                            <tbody id="pe-rows"></tbody>
                        </table>
                    </div>
                </div>
            </div>

            <script>
                const fmtN = n => Number(n).toLocaleString('en-IN');
                const fmtV = n => {
                    if (n >= 10000000) return (n/10000000).toFixed(2) + ' Cr';
                    if (n >= 100000)   return (n/100000).toFixed(2) + ' L';
                    return fmtN(n);
                };

                function fillCol(prefix, rows) {
                    const tbody = document.getElementById(prefix + '-rows');
                    if (!rows || rows.length === 0) {
                        tbody.innerHTML = '<tr><td colspan="3" class="no-data">Waiting for data…</td></tr>';
                        return;
                    }
                    const latest = rows[0], prev = rows[1];
                    const cls = prev ? (latest.ltp > prev.ltp ? 'up' : latest.ltp < prev.ltp ? 'down' : '') : '';
                    document.getElementById(prefix + '-ltp').className   = 'ltp ' + cls;
                    document.getElementById(prefix + '-ltp').textContent  = latest.ltp.toFixed(2);
                    document.getElementById(prefix + '-time').textContent = latest.time;
                    document.getElementById(prefix + '-vol').textContent  = fmtV(latest.vol);
                    document.getElementById(prefix + '-oi').textContent   = fmtV(latest.oi);
                    tbody.innerHTML = rows.map((r, i) => {
                        const nx = rows[i + 1];
                        const c  = nx ? (r.ltp > nx.ltp ? 'up' : r.ltp < nx.ltp ? 'down' : '') : '';
                        return `<tr><td>${r.time}</td><td class="${c}">${r.ltp.toFixed(2)}</td><td>${fmtV(r.vol)}</td></tr>`;
                    }).join('');
                }

                async function refreshTicks() {
                    try {
                        const t = await fetch('/api/ticks').then(r => r.json());
                        document.getElementById('updated').textContent =
                            new Date().toLocaleTimeString('en-IN', {hour12:false, timeZone:'Asia/Kolkata'});
                        fillCol('n',  t.nifty);
                        fillCol('ce', t.ce);
                        fillCol('pe', t.pe);
                    } catch(e) {
                        document.getElementById('updated').textContent = 'Connection lost — retrying…';
                    }
                }

                async function refreshStatus() {
                    try {
                        const s = await fetch('/api/status').then(r => r.json());
                        const live = s.streaming;
                        document.getElementById('stream-badge').innerHTML =
                            `<span class="badge ${live ? 'live' : 'dead'}">
                                <span class="dot ${live ? 'green' : 'red'}"></span>
                                ${live ? 'LIVE' : 'DISCONNECTED'}
                             </span>`;
                        const dbCls  = s.dbOk ? 'ok' : (s.dbPartial ? 'partial' : 'none');
                        const dbDot  = s.dbOk ? 'green' : (s.dbPartial ? 'yellow' : 'gray');
                        const dbText = s.dbOk ? 'DB OK' : (s.dbPartial ? 'PARTIAL' : 'NO DATA');
                        document.getElementById('db-badge').innerHTML =
                            `<span class="badge ${dbCls}"><span class="dot ${dbDot}"></span>${dbText}</span>`;
                        document.getElementById('db-detail').textContent   = s.dbDetail   || '—';
                        document.getElementById('nifty-count').textContent = fmtN(s.niftyCount || 0) + ' rows';
                        document.getElementById('opt-count').textContent   = fmtN((s.totalCount||0) - (s.niftyCount||0)) + ' rows';
                        document.getElementById('total-count').textContent = fmtN(s.totalCount || 0) + ' rows';
                        document.getElementById('ce-sym').textContent = s.atmCe || '—';
                        document.getElementById('pe-sym').textContent = s.atmPe || '—';
                    } catch(e) {}
                }

                refreshTicks();
                refreshStatus();
                setInterval(refreshTicks,  250);
                setInterval(refreshStatus, 2000);
            </script>
        </body>
        </html>
        """;
}
