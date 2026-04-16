package com.novaquant.gateway;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * Central config — loaded from application.properties on the classpath.
 * Edit src/main/resources/application.properties; recompile to pick up changes.
 */
public final class AccelPixConfig {

    private static final Properties PROPS = load();

    private static Properties load() {
        Properties p = new Properties();
        // Load bundled defaults from jar
        try (InputStream is = AccelPixConfig.class.getClassLoader()
                .getResourceAsStream("application.properties")) {
            if (is == null) throw new RuntimeException("application.properties not found on classpath");
            p.load(is);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load application.properties", e);
        }
        // Override with external application.properties next to the jar, if present
        File external = new File("application.properties");
        if (external.exists()) {
            try (InputStream is = new FileInputStream(external)) {
                p.load(is);
            } catch (IOException e) {
                throw new RuntimeException("Failed to load external application.properties", e);
            }
        }
        return p;
    }

    // ── AccelPix credentials ──────────────────────────────────────────────────
    public static final String API_BASE_URL = PROPS.getProperty("accelpix.api.base.url");
    public static final String API_KEY      = PROPS.getProperty("accelpix.api.key");

    // ── Symbols to track ──────────────────────────────────────────────────────
    public static final List<String> SYMBOLS = Arrays.stream(
                    PROPS.getProperty("accelpix.symbols").split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toList());

    // ── Polling ───────────────────────────────────────────────────────────────
    public static final long POLL_INTERVAL_MS =
            Long.parseLong(PROPS.getProperty("accelpix.poll.interval.ms", "250"));

    public static final long HTTP_TIMEOUT_MS =
            Long.parseLong(PROPS.getProperty("accelpix.http.timeout.ms", "2000"));

    // ── SQLite output ─────────────────────────────────────────────────────────
    public static final String SQLITE_DB_PATH =
            PROPS.getProperty("sqlite.db.path", "D:/Softwares/sqlite/nifty_ticks.db");

    // ── Monitor dashboard ─────────────────────────────────────────────────────
    public static final int MONITOR_PORT =
            Integer.parseInt(PROPS.getProperty("monitor.port", "9191"));

    // ── Open buffer consumer HTTP port ─────────────────────────────────────────
    public static final int OPEN_BUFFER_PORT =
            Integer.parseInt(PROPS.getProperty("open.buffer.port", "9192"));

    // ── novaquant integration ─────────────────────────────────────────────────
    public static final String NOVAQUANT_URL =
            PROPS.getProperty("novaquant.url", "http://localhost:8080");

    public static final String SIGNALS_DB_PATH =
            PROPS.getProperty("signals.db.path", "D:/Softwares/sqlite/signals.db");

    // ── Log aggregator ────────────────────────────────────────────────────────
    public static final int    LOG_AGGREGATOR_PORT =
            Integer.parseInt(PROPS.getProperty("log.aggregator.port", "9195"));

    public static final String NQ_LOG_PATH =
            PROPS.getProperty("log.aggregator.nq.path", "D:/projects/nQ-ticker/logs/gateway.log");

    public static final String NV_LOG_PATH =
            PROPS.getProperty("log.aggregator.nv.path", "D:/projects/novaquant/logs/novaquant-app.log");

    public static final String AB_LOG_DIR =
            PROPS.getProperty("log.aggregator.ab.log.dir",
                    "C:/novaquant/amibroker-automator/logs");

    // ── Chronicle Queue ───────────────────────────────────────────────────────
    // Linux production: /dev/shm/novaquant/ticks  (RAM-backed tmpfs)
    // Windows dev:      D:/novaquant/ticks         (D drive has space)
    public static final String QUEUE_PATH =
            System.getProperty("os.name").toLowerCase().contains("win")
                    ? "C:/novaquant/data/ticks"
                    : "/dev/shm/novaquant/ticks";

    private AccelPixConfig() {}
}
