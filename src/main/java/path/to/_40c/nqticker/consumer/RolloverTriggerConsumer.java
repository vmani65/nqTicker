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
 * Fires BOTH rollover triggers to the novaquant service once per trading day at
 * 14:47 IST, with the latest NIFTY-1 LTP: GET /api/rollover-weekly and
 * GET /api/rollover-monthly.
 *
 * This consumer holds NO roll-date logic at all - it is a dumb daily heartbeat.
 * nqCore owns every "should anything happen today" decision, and each endpoint is
 * idempotent there: the weekly symbol promotion is gated on its stored roll date,
 * the monthly contract choice follows the DTE rule from the NFO dump, and both
 * position rolls are protected by a no-churn guard (legs already on the current
 * contract), a no-position no-op, and the book toggle. So the EFFECTIVE cadence is
 * weekly rolls ~4x a month and the monthly roll once a month - but firing the check
 * daily makes both self-healing: a day lost to an outage or restart is retried the
 * next day. Never gate a fire on a date read from the DB - a stale date field is
 * exactly how the weekly roll silently died in Aug 2026.
 *
 * Weekends and NSE holidays (NSE_HOLIDAYS table in signals.db) are skipped; a failed
 * holiday lookup fails OPEN (fires anyway - a holiday fire is a harmless no-op, a
 * missed fire is not). If the process starts inside the 14:47-15:25 window, the check
 * runs immediately so a restart cannot swallow the day's fire.
 */
public class RolloverTriggerConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RolloverTriggerConsumer.class);

    private static final LocalTime FIRE_TIME = LocalTime.of(14, 47);
    private static final LocalTime CATCHUP_UNTIL = LocalTime.of(15, 25);

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "rollover-scheduler");
                t.setDaemon(false);
                return t;
            });

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public void start() {
        LocalTime now = LocalTime.now(IST);
        if (!now.isBefore(FIRE_TIME) && now.isBefore(CATCHUP_UNTIL)) {
            log.info("Started inside the {}-{} window - running the missed rollover check now", FIRE_TIME, CATCHUP_UNTIL);
            scheduler.execute(this::checkAndFire);
        } else {
            scheduleNext();
        }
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
            LocalDate today = LocalDate.now(IST);
            if (isNonTradingDay(today)) {
                log.info("Today ({}) is a weekend or NSE holiday - skipping rollover checks.", today);
                return;
            }
            double ltp = readLatestNiftyLtp();
            if (ltp <= 0) {
                log.warn("No NIFTY-1 LTP available in nifty_ticks.db - cannot fire rollover triggers.");
                return;
            }
            fire("/api/rollover-weekly", ltp, "Weekly");
            fire("/api/rollover-monthly", ltp, "Monthly");
        } catch (Exception e) {
            log.error("Error during rollover check: {}", e.getMessage(), e);
        } finally {
            scheduleNext();   // always reschedule for tomorrow
        }
    }

    /** Saturday, Sunday, or a date listed in signals.db NSE_HOLIDAYS. Lookup failures fail open. */
    private boolean isNonTradingDay(LocalDate day) {
        DayOfWeek dow = day.getDayOfWeek();
        if (dow == DayOfWeek.SATURDAY || dow == DayOfWeek.SUNDAY) {
            return true;
        }
        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + AccelPixConfig.SIGNALS_DB_PATH);
             PreparedStatement st = conn.prepareStatement(
                     "SELECT 1 FROM NSE_HOLIDAYS WHERE holiday_date = ?")) {
            st.setString(1, day.format(DateTimeFormatter.ISO_LOCAL_DATE));
            try (ResultSet rs = st.executeQuery()) {
                return rs.next();
            }
        } catch (Exception e) {
            log.warn("Could not read NSE_HOLIDAYS from signals.db - assuming trading day: {}", e.getMessage());
            return false;
        }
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

    private void fire(String path, double ltp, String label) {
        String url = AccelPixConfig.NQCORE_URL + path + "?currentPrice=" + ltp;
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build();
            HttpResponse<String> response =
                    httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            log.info("{} rollover trigger fired | ltp={} HTTP {} | {}", label, ltp, response.statusCode(), response.body());
        } catch (Exception e) {
            log.error("Failed to fire {} rollover trigger to {}: {}", label, url, e.getMessage());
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
