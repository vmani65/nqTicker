package path.to._40c.nqTicker.consumer;

import static path.to._40c.nqTicker.NqCoreConstants.IST;

import path.to._40c.nqTicker.gateway.AccelPixConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Fires a rollover trigger to the novaquant service on rollover day.
 *
 * Reads rollover_day from the weekly_symbol table in signals.db once per day at 14:47 IST.
 * If today == rollover_day, fetches the latest NIFTY-1 LTP from nifty_ticks.db
 * and calls GET /api/rollover-trigger?currentPrice=<ltp>.
 *
 * No per-tick logic — this is a scheduled, once-a-day check.
 */
public class RolloverTriggerConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RolloverTriggerConsumer.class);

    private static final LocalTime FIRE_TIME = LocalTime.of(14, 47);

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "rollover-scheduler");
                t.setDaemon(false);
                return t;
            });

    private final HttpClient httpClient = HttpClient.newHttpClient();

    public void start() {
        scheduleNext();
    }

    private void scheduleNext() {
        ZonedDateTime now    = ZonedDateTime.now(IST);
        ZonedDateTime fireAt = now.toLocalDate().atTime(FIRE_TIME).atZone(IST);
        if (!now.isBefore(fireAt)) {
            fireAt = fireAt.plusDays(1);
        }
        long delayMs = Duration.between(now, fireAt).toMillis();
        scheduler.schedule(this::checkAndFire, delayMs, TimeUnit.MILLISECONDS);
        log.info("Rollover check scheduled for {} IST", fireAt.toLocalDateTime());
    }

    private void checkAndFire() {
        try {
            LocalDate today      = LocalDate.now(IST);
            LocalDate rolloverDay = readRolloverDay();

            if (rolloverDay == null) {
                log.info("rollover_day not configured in signals.db — skipping.");
            } else if (!today.equals(rolloverDay)) {
                log.info("Today ({}) is not rollover day ({}) — skipping.", today, rolloverDay);
            } else {
                double ltp = readLatestNiftyLtp();
                if (ltp <= 0) {
                    log.warn("No NIFTY-1 LTP available in nifty_ticks.db — cannot fire trigger.");
                } else {
                    fireRollover(ltp);
                }
            }
        } catch (Exception e) {
            log.error("Error during rollover check: {}", e.getMessage(), e);
        } finally {
            scheduleNext();   // always reschedule for tomorrow
        }
    }

    private LocalDate readRolloverDay() {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + AccelPixConfig.SIGNALS_DB_PATH);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT rollover_day FROM weekly_symbol WHERE id=1")) {

            if (rs.next()) {
                String val = rs.getString("rollover_day");
                if (val != null && !val.isBlank()) {
                    // Hibernate stores LocalDate as epoch-ms integer in SQLite
                    try {
                        long epochMs = Long.parseLong(val.trim());
                        return Instant.ofEpochMilli(epochMs).atZone(IST).toLocalDate();
                    } catch (NumberFormatException ignored) {
                        // fall through: stored as ISO string (e.g. "2026-04-26")
                    }
                    return LocalDate.parse(val.trim(), DateTimeFormatter.ISO_LOCAL_DATE);
                }
            }
        } catch (Exception e) {
            log.warn("Could not read rollover_day from signals.db: {}", e.getMessage());
        }
        return null;
    }

    private double readLatestNiftyLtp() {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + AccelPixConfig.SQLITE_DB_PATH);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT ltp FROM nifty_ticks WHERE sym='NIFTY-1' ORDER BY ts_ms DESC LIMIT 1")) {

            if (rs.next()) return rs.getDouble("ltp");
        } catch (Exception e) {
            log.warn("Could not read latest NIFTY-1 LTP from nifty_ticks.db: {}", e.getMessage());
        }
        return -1;
    }

    private void fireRollover(double ltp) {
        String url = AccelPixConfig.NQCORE_URL + "/api/rollover-trigger?currentPrice=" + ltp;
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .GET()
                    .build();
            HttpResponse<String> response =
                    httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            log.info("Rollover trigger fired | ltp={} HTTP {} | {}", ltp, response.statusCode(), response.body());
        } catch (Exception e) {
            log.error("Failed to fire rollover trigger to {}: {}", url, e.getMessage());
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    public static void main(String[] args) throws InterruptedException {
        try (RolloverTriggerConsumer c = new RolloverTriggerConsumer()) {
            c.start();
            Runtime.getRuntime().addShutdownHook(new Thread(c::close));
            Thread.currentThread().join();
        }
    }
}
