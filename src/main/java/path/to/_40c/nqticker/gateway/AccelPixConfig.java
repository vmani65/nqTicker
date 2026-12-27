package path.to._40c.nqTicker.gateway;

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
        // Load bundled defaults from jar. application.properties is gitignored, so a fresh
        // checkout (CI, tests) only has the committed template — fall back to it; its values
        // are safe defaults and the API key placeholder only matters to the gateway process.
        try (InputStream is = openBundled()) {
            p.load(is);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load bundled application.properties", e);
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

    private static InputStream openBundled() {
        ClassLoader cl = AccelPixConfig.class.getClassLoader();
        InputStream is = cl.getResourceAsStream("application.properties");
        if (is == null) is = cl.getResourceAsStream("application.properties.template");
        if (is == null) throw new RuntimeException(
                "neither application.properties nor application.properties.template found on classpath");
        return is;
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

    /**
     * Change-only publishing: when true the gateway writes a tick to Chronicle only when its
     * payload differs from the last published one for that symbol (heartbeats keep flowing).
     * This is the push-feed dress rehearsal — consumers must be cadence-agnostic (they are,
     * since Phases 1-5). Default false: every poll result is written, as always.
     * Push mode dedups always, regardless of this flag.
     */
    public static final boolean GATEWAY_DEDUP_ENABLED =
            Boolean.parseBoolean(PROPS.getProperty("gateway.dedup.enabled", "false"));

    /**
     * Feed transport: "poll" (REST /quote every poll-interval, the default) or "push"
     * (AccelPix SignalR stream — trades, best bid/ask and refs arrive as events; the REST
     * client is still used for option master data). Consumers see the same queue either way.
     */
    public static final String FEED_MODE =
            PROPS.getProperty("gateway.feed.mode", "poll").trim().toLowerCase();

    public static final boolean PUSH_MODE = FEED_MODE.equals("push");

    // ── SQLite output ─────────────────────────────────────────────────────────
    public static final String SQLITE_DB_PATH =
            PROPS.getProperty("sqlite.db.path", "C:/novaquant/data/sqlite/nifty_ticks.db");

    // ── Monitor dashboard ─────────────────────────────────────────────────────
    public static final int MONITOR_PORT =
            Integer.parseInt(PROPS.getProperty("monitor.port", "9191"));

    // ── Open buffer consumer HTTP port ─────────────────────────────────────────
    public static final int OPEN_BUFFER_PORT =
            Integer.parseInt(PROPS.getProperty("open.buffer.port", "9192"));

    // ── AmiBroker feed consumer TCP port (127.0.0.1 only) ──────────────────────
    public static final int AB_FEED_PORT =
            Integer.parseInt(PROPS.getProperty("ab.feed.port", "9193"));

    // ── nqCore integration ────────────────────────────────────────────────────
    public static final String NQCORE_URL =
            PROPS.getProperty("nqcore.url", "http://localhost:8080");

    public static final String SIGNALS_DB_PATH =
            PROPS.getProperty("signals.db.path", "C:/novaquant/data/sqlite/signals.db");

    // ── Log aggregator ────────────────────────────────────────────────────────
    public static final int    LOG_AGGREGATOR_PORT =
            Integer.parseInt(PROPS.getProperty("log.aggregator.port", "9195"));

    public static final String NQ_LOG_PATH =
            PROPS.getProperty("log.aggregator.nq.path", "C:/novaquant/nqTicker/logs/nqTicker-app.log");

    public static final String NV_LOG_PATH =
            PROPS.getProperty("log.aggregator.nv.path", "C:/novaquant/nqCore/logs/nqCore-app.log");

    public static final String AB_LOG_DIR =
            PROPS.getProperty("log.aggregator.ab.log.dir",
                    "C:/novaquant/amibroker-automator/logs");

    // ── Chronicle Queue ───────────────────────────────────────────────────────
    public static final String QUEUE_PATH = resolveQueuePath();

    /**
     * Resolves the Chronicle queue path. Override order: -Dqueue.path > queue.path property > OS
     * default (Linux /dev/shm/nqcore/ticks RAM-backed tmpfs, Windows C:/novaquant/data/ticks). The
     * override lets an isolated test run point at its own queue without touching the production tick
     * stream; prod sets nothing and keeps the OS default.
     */
    private static String resolveQueuePath() {
        String osDefault = System.getProperty("os.name").toLowerCase().contains("win")
                ? "C:/novaquant/data/ticks"
                : "/dev/shm/nqcore/ticks";
        String sysProp = System.getProperty("queue.path");
        if (sysProp != null && !sysProp.isBlank()) return sysProp;
        return PROPS.getProperty("queue.path", osDefault);
    }

    private AccelPixConfig() {}
}
