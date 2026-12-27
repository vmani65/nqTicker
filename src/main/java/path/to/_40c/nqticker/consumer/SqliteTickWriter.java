package path.to._40c.nqTicker.consumer;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import path.to._40c.nqTicker.model.TickData;
import path.to._40c.nqTicker.monitor.MonitorServer;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Writes ticks to SQLite at {@link AccelPixConfig#SQLITE_DB_PATH}.
 * Captures: NIFTY-1 (spot/futures) + the ATM CE + ATM PE (added dynamically by gateway).
 * Also runs the monitoring dashboard at http://localhost:{@link AccelPixConfig#MONITOR_PORT}
 *
 * onTick() is kept to two cheap operations: update the in-memory monitor buffer and
 * enqueue a snapshot. All SQLite I/O runs on a dedicated background thread so the
 * Chronicle hot path never blocks on disk.
 *
 * Schema:
 *   sym   TEXT     — symbol (NIFTY-1, NIFTY26413xxxCE, etc.)
 *   ts_ms INTEGER  — UTC epoch-ms, stamped by the gateway at poll time (tsm field);
 *                    query as IST: datetime(ts_ms/1000,'unixepoch','+05:30')
 *   ltp   REAL
 *   vol   INTEGER
 *   oi    INTEGER
 */
public class SqliteTickWriter extends AbstractTickConsumer {

    private static final int BATCH_SIZE = 20;

    private record TickSnapshot(String symbol, long tsMs, double ltp, long volume, long oi) {}

    private final Connection                       conn;
    private final PreparedStatement                insert;
    private final MonitorServer                    monitor;
    private final ArrayBlockingQueue<TickSnapshot> writeQueue  = new ArrayBlockingQueue<>(2000);
    private final ExecutorService                  sqlWriter   =
            Executors.newSingleThreadExecutor(r -> new Thread(r, "sqlite-bg-writer"));
    private volatile boolean                       writerRunning = true;

    public SqliteTickWriter() throws Exception {
        conn = DriverManager.getConnection("jdbc:sqlite:" + AccelPixConfig.SQLITE_DB_PATH);

        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL");
            st.execute("PRAGMA synchronous=NORMAL");
            st.execute("PRAGMA cache_size=-8000");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS nifty_ticks (
                        sym   TEXT    NOT NULL,
                        ts_ms INTEGER NOT NULL,
                        ltp   REAL    NOT NULL,
                        vol   INTEGER NOT NULL,
                        oi    INTEGER NOT NULL
                    )""");
            try { st.execute("ALTER TABLE nifty_ticks ADD COLUMN sym TEXT NOT NULL DEFAULT 'NIFTY-1'"); }
            catch (SQLException ignored) {}
            st.execute("CREATE INDEX IF NOT EXISTS idx_sym_ts ON nifty_ticks(sym, ts_ms)");
            // ts_ms-only index: the monitor seeds a total-rows count with a WHERE ts_ms range
            // and no sym filter. Without this index that query full-scans the whole table
            // (idx_sym_ts is unusable because sym is its leading column).
            st.execute("CREATE INDEX IF NOT EXISTS idx_ts ON nifty_ticks(ts_ms)");
        }

        conn.setAutoCommit(false);
        insert = conn.prepareStatement(
                "INSERT INTO nifty_ticks(sym,ts_ms,ltp,vol,oi) VALUES(?,?,?,?,?)");

        // The dashboard's LIVE badge reports heartbeat-derived pipeline health, not tick age.
        monitor = new MonitorServer(this::isFeedUp);
        sqlWriter.submit(this::writeLoop);
    }

    @Override protected String consumerId() { return "sqlite-writer"; }
    @Override protected long   pauseNanos() { return PAUSE_1MS; }

    @Override
    protected void onTick(TickData tick) {
        // Gateway poll-time wall clock (Phase 1 tsm field); the base class falls back to
        // consume time for records written before the field existed. Using the gateway's
        // stamp keeps DB rows correct even when a backlog is consumed late.
        long tsMs = tick.timestampMs;
        monitor.onTick(tsMs, tick.symbol, tick.ltp, tick.volume, tick.oi);
        writeQueue.offer(new TickSnapshot(tick.symbol, tsMs, tick.ltp, tick.volume, tick.oi));
    }

    private void writeLoop() {
        List<TickSnapshot> batch = new ArrayList<>(BATCH_SIZE);
        try {
            while (writerRunning || !writeQueue.isEmpty()) {
                TickSnapshot head = writeQueue.poll(200, TimeUnit.MILLISECONDS);
                if (head == null) continue;
                batch.clear();
                batch.add(head);
                writeQueue.drainTo(batch, BATCH_SIZE - 1);
                for (TickSnapshot s : batch) {
                    insert.setString(1, s.symbol());
                    insert.setLong  (2, s.tsMs());
                    insert.setDouble(3, s.ltp());
                    insert.setLong  (4, s.volume());
                    insert.setLong  (5, s.oi());
                    insert.addBatch();
                }
                insert.executeBatch();
                conn.commit();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (SQLException e) {
            throw new RuntimeException("SQLite write loop failed", e);
        }
    }

    @Override
    public void close() {
        super.close();                // stop Chronicle consumer — no more offer() calls
        writerRunning = false;        // signal writeLoop to drain and exit
        sqlWriter.shutdown();
        try { sqlWriter.awaitTermination(3, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
        try { insert.close(); } catch (SQLException ignored) {}
        try { conn.close();   } catch (SQLException ignored) {}
        monitor.close();
    }

    public static void main(String[] args) throws Exception {
        try (SqliteTickWriter writer = new SqliteTickWriter()) {
            writer.start();
            Runtime.getRuntime().addShutdownHook(new Thread(writer::stop));
            Thread.currentThread().join();
        }
    }
}
