package com.novaquant.consumer;

import com.novaquant.gateway.AccelPixConfig;
import com.novaquant.model.TickData;
import com.novaquant.monitor.MonitorServer;

import java.sql.*;

/**
 * Writes ticks to SQLite at {@link AccelPixConfig#SQLITE_DB_PATH}.
 * Captures: NIFTY-1 (spot/futures) + the ATM CE + ATM PE (added dynamically by gateway).
 * Also runs the monitoring dashboard at http://localhost:{@link AccelPixConfig#MONITOR_PORT}
 *
 * Schema:
 *   sym   TEXT     — symbol (NIFTY-1, NIFTY26413xxxCE, etc.)
 *   ts_ms INTEGER  — UTC epoch-ms; query as IST: datetime(ts_ms/1000,'unixepoch','+05:30')
 *   ltp   REAL
 *   vol   INTEGER
 *   oi    INTEGER
 *
 * Batches 20 inserts per transaction (~5 s at 250 ms poll × 3 symbols).
 */
public class SqliteTickWriter extends AbstractTickConsumer {

    private static final int BATCH_SIZE = 20;

    private final Connection        conn;
    private final PreparedStatement insert;
    private final MonitorServer     monitor;
    private       int               pending = 0;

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
            // Migrate: add sym column if upgrading from the old single-symbol schema
            try { st.execute("ALTER TABLE nifty_ticks ADD COLUMN sym TEXT NOT NULL DEFAULT 'NIFTY-1'"); }
            catch (SQLException ignored) {} // column already exists — safe to ignore
            st.execute("CREATE INDEX IF NOT EXISTS idx_sym_ts ON nifty_ticks(sym, ts_ms)");
        }

        conn.setAutoCommit(false);
        insert = conn.prepareStatement(
                "INSERT INTO nifty_ticks(sym,ts_ms,ltp,vol,oi) VALUES(?,?,?,?,?)");

        monitor = new MonitorServer();
    }

    @Override protected String consumerId() { return "sqlite-writer"; }
    @Override protected long   pauseNanos() { return PAUSE_1MS; }

    @Override
    protected void onTick(TickData tick) {
        try {
            long tsMs = System.currentTimeMillis();
            insert.setString(1, tick.symbol);
            insert.setLong  (2, tsMs);
            insert.setDouble(3, tick.ltp);
            insert.setLong  (4, tick.volume);
            insert.setLong  (5, tick.oi);
            insert.addBatch();

            monitor.onTick(tsMs, tick.symbol, tick.ltp);

            if (++pending >= BATCH_SIZE) flush();
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void flush() throws SQLException {
        insert.executeBatch();
        conn.commit();
        pending = 0;
    }

    @Override
    public void close() {
        super.close();
        try { Thread.sleep(100); } catch (InterruptedException ignored) {}
        try { if (pending > 0) flush(); } catch (SQLException ignored) {}
        try { insert.close(); }          catch (SQLException ignored) {}
        try { conn.close();   }          catch (SQLException ignored) {}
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
