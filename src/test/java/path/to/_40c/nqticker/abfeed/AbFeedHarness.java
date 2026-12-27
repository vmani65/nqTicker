package path.to._40c.nqTicker.abfeed;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import path.to._40c.nqTicker.consumer.AmiBrokerFeedConsumer;
import path.to._40c.nqTicker.gateway.AccelPixConfig;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Stand-in for the gateway and SqliteTickWriter, for testing the AmiBroker feed consumer
 * without Accelpix, without the order service and without touching production data.
 * Not a unit test; run it by hand:
 *
 *   java [Launcher's --add-opens flags] -cp target/test-classes;target/nqTicker-&lt;version&gt;.jar \
 *        path.to._40c.nqTicker.abfeed.AbFeedHarness --queue &lt;scratch dir&gt; --db &lt;scratch file&gt; [options]
 *
 * It creates a test tick database with a few days of history, then appends ticks to a
 * scratch Chronicle queue in the gateway's wire format, four a second, and inserts each into
 * the test database a little later, the way SqliteTickWriter trails the queue.
 *
 *   --queue DIR        scratch queue directory (required)
 *   --db FILE          test database to create (required; must not exist)
 *   --ticklog FILE     every NIFTY-1 tick appended to the queue: phase,ms,ltp,cum,oi
 *   --clock-ist T      pretend the run starts at this IST time, e.g. 2026-12-19T10:30:00
 *                      (default: the real time). Only meaningful with --port.
 *   --port N           also run the consumer in this process on port N, on the pretend clock
 *                      (default: none; start the real consumer yourself with -Dqueue.path)
 *   --seed-days N      full days of history before today (default 2)
 *   --backlog N        ticks appended before anything else, which must never be sent as live
 *   --db-lag MS        how far the database trails the queue (default 1500)
 *   --duration S       seconds of live ticks (default 120)
 *
 * Refuses to run against anything under C:\novaquant.
 */
public final class AbFeedHarness {

    private static final ZoneId IST = ZoneId.of("Asia/Kolkata");
    private static final String SYM = "NIFTY-1";
    private static final String OTHER = "NIFTY26DEC26000CE";
    private static final int CLOSE_MIN = 15 * 60 + 30;

    // The simulated market: a random walk that trades only in session.
    private final Random rng = new Random(7);
    private double ltp = 25_800.00;
    private long cum = 6_250_000;      // yesterday's total, quoted until the open
    private long oi = 12_000_000;
    private long cumDay = Long.MIN_VALUE;

    private void step(long ms) {
        int minute = MinuteBarBuilder.istMinuteOfDay(ms);
        if (minute < MinuteBarBuilder.SESSION_START_MIN || minute >= CLOSE_MIN) return;   // stale quote
        long day = MinuteBarBuilder.istDay(ms);
        if (day != cumDay) {
            cum = 0;
            cumDay = day;
        }
        if (rng.nextInt(5) == 0) return;                      // nothing traded since the last poll
        ltp = Math.round((ltp + (rng.nextInt(41) - 20) * 0.05) * 100) / 100.0;
        cum += (1 + rng.nextInt(30)) * 25L;
        oi += (rng.nextInt(3) - 1) * 25L;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opt = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) opt.put(args[i], args[i + 1]);

        Path queueDir = scratch(opt.get("--queue"), "--queue");
        Path db = scratch(opt.get("--db"), "--db");
        if (Files.exists(db)) throw new IllegalArgumentException("--db already exists: " + db);
        System.setProperty("queue.path", queueDir.toString().replace('\\', '/'));
        if (!Path.of(AccelPixConfig.QUEUE_PATH).toAbsolutePath().normalize().equals(queueDir)) {
            throw new IllegalStateException("queue path is " + AccelPixConfig.QUEUE_PATH);
        }

        long realStart = System.currentTimeMillis();
        long simStart = opt.containsKey("--clock-ist")
                ? LocalDateTime.parse(opt.get("--clock-ist")).atZone(IST).toInstant().toEpochMilli()
                : realStart;
        LongSupplier clock = () -> simStart + (System.currentTimeMillis() - realStart);

        int port = Integer.parseInt(opt.getOrDefault("--port", "0"));
        int seedDays = Integer.parseInt(opt.getOrDefault("--seed-days", "2"));
        int backlog = Integer.parseInt(opt.getOrDefault("--backlog", "0"));
        long dbLagMs = Long.parseLong(opt.getOrDefault("--db-lag", "1500"));
        long durationMs = Long.parseLong(opt.getOrDefault("--duration", "120")) * 1000;
        Path tickLog = opt.containsKey("--ticklog") ? Path.of(opt.get("--ticklog")) : null;

        new AbFeedHarness().run(queueDir, db, tickLog, clock, simStart, port, seedDays, backlog, dbLagMs, durationMs);
        System.exit(0);
    }

    private static Path scratch(String value, String name) {
        if (value == null) throw new IllegalArgumentException(name + " is required");
        Path p = Path.of(value).toAbsolutePath().normalize();
        if (p.toString().toLowerCase(Locale.ROOT).replace('/', '\\').startsWith("c:\\novaquant")) {
            throw new IllegalArgumentException(name + " must not be under C:\\novaquant: " + p);
        }
        return p;
    }

    private void run(Path queueDir, Path db, Path tickLog, LongSupplier clock, long simStart, int port,
                     int seedDays, int backlog, long dbLagMs, long durationMs) throws Exception {
        ScheduledExecutorService dbWriter = Executors.newSingleThreadScheduledExecutor();
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             PrintWriter log = tickLog == null ? null : new PrintWriter(Files.newBufferedWriter(tickLog));
             ChronicleQueue queue = ChronicleQueue.singleBuilder(queueDir.toString())
                     .rollCycle(RollCycles.FAST_HOURLY).build();
             ExcerptAppender appender = queue.createAppender()) {

            try (Statement st = conn.createStatement()) {
                st.execute("PRAGMA journal_mode=WAL");
                st.execute("PRAGMA synchronous=NORMAL");
                st.execute("CREATE TABLE nifty_ticks (sym TEXT NOT NULL, ts_ms INTEGER NOT NULL, "
                        + "ltp REAL NOT NULL, vol INTEGER NOT NULL, oi INTEGER NOT NULL)");
                st.execute("CREATE INDEX idx_sym_ts ON nifty_ticks(sym, ts_ms)");
                st.execute("CREATE INDEX idx_ts ON nifty_ticks(ts_ms)");
            }
            conn.setAutoCommit(false);
            PreparedStatement insert = conn.prepareStatement(
                    "INSERT INTO nifty_ticks(sym,ts_ms,ltp,vol,oi) VALUES(?,?,?,?,?)");

            // History: one tick a second from the start of the first day until just before now.
            long rows = 0;
            long from = MinuteBarBuilder.istDayStart(simStart) - seedDays * MinuteBarBuilder.DAY_MS;
            for (long ms = from + 500; ms < simStart - 1000; ms += 1000) {
                step(ms);
                insert(insert, SYM, ms, ltp, cum, oi);
                if (++rows % 5000 == 0) insert.executeBatch();
            }
            insert.executeBatch();
            conn.commit();
            System.out.println("seeded " + rows + " history ticks into " + db);

            for (int i = 0; i < backlog; i++) {
                append(appender, SYM, clock.getAsLong(), 11111.0, i + 1, 1);
                if (log != null) log.println("backlog," + clock.getAsLong() + ",11111.0," + (i + 1) + ",1");
            }

            AmiBrokerFeedConsumer consumer = null;
            if (port > 0) {
                consumer = new AmiBrokerFeedConsumer(port, new TickStore(db.toString()), clock);
                consumer.start();
                Thread.sleep(1500);   // it skips to the end of the queue first
            }
            System.out.println("READY: appending live ticks to " + queueDir + " for " + durationMs / 1000 + " s");

            long end = System.currentTimeMillis() + durationMs;
            long optionCum = 1000;
            while (System.currentTimeMillis() < end) {
                long ms = clock.getAsLong();
                step(ms);
                append(appender, SYM, ms, ltp, cum, oi);
                append(appender, OTHER, ms, 142.35, optionCum += 75, 500_000);
                if (log != null) {
                    log.println("live," + ms + "," + ltp + "," + cum + "," + oi);
                    log.flush();
                }
                final double l = ltp;
                final long c = cum, o = oi;
                dbWriter.schedule(() -> {
                    try {
                        insert(insert, SYM, ms, l, c, o);
                        insert.executeBatch();
                        conn.commit();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }, dbLagMs, TimeUnit.MILLISECONDS);
                Thread.sleep(250);
            }
            dbWriter.shutdown();
            dbWriter.awaitTermination(dbLagMs + 5000, TimeUnit.MILLISECONDS);
            if (consumer != null) consumer.close();
            System.out.println("done");
        }
    }

    private static void insert(PreparedStatement insert, String sym, long ms, double ltp, long cum, long oi)
            throws Exception {
        insert.setString(1, sym);
        insert.setLong(2, ms);
        insert.setDouble(3, ltp);
        insert.setLong(4, cum);
        insert.setLong(5, oi);
        insert.addBatch();
    }

    /** One tick in the gateway's wire format (AccelPixGatewayService.writeToQueue). */
    private static void append(ExcerptAppender appender, String sym, long ms, double ltp, long cum, long oi) {
        try (DocumentContext dc = appender.writingDocument()) {
            dc.wire()
              .write("ts") .int64(System.nanoTime())
              .write("sym").text(sym)
              .write("ltp").float64(ltp)
              .write("op") .float64(ltp)
              .write("hp") .float64(ltp)
              .write("lp") .float64(ltp)
              .write("cp") .float64(ltp)
              .write("bid").float64(ltp - 0.05)
              .write("ask").float64(ltp + 0.05)
              .write("vol").int64(cum)
              .write("oi") .int64(oi)
              .write("tsm").int64(ms);
        }
    }
}
