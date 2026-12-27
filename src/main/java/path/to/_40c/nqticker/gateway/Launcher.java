package path.to._40c.nqTicker.gateway;

import path.to._40c.nqTicker.consumer.AmiBrokerFeedConsumer;
import path.to._40c.nqTicker.consumer.OpenBufferConsumer;
import path.to._40c.nqTicker.consumer.ProfitRecenterConsumer;
import path.to._40c.nqTicker.consumer.RolloverTriggerConsumer;
import path.to._40c.nqTicker.consumer.SqliteTickWriter;
import path.to._40c.nqTicker.monitor.LogAggregatorService;

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Self-relaunch trampoline — embeds JVM flags so a plain "java -jar" works.
 *
 * The app is always started as a plain {@code java -jar}, which lands on JVM defaults
 * (-Xms128m/-Xmx2g, no periodic GC). So the first thing this does is re-launch itself
 * once with the same lean heap/GC flags the children get (see {@link #addBaseFlags}),
 * then the original bootstrap JVM exits — leaving the long-lived supervisor tuned too,
 * not just the consumers. (JVM heap flags can only be set at launch, hence the re-exec.)
 *
 * The tuned supervisor then launches seven child processes in parallel:
 *   gateway        — AccelPix poller + Chronicle writer    (GatewayMain)
 *   sqlite         — Chronicle reader + SQLite writer       (SqliteTickWriter)
 *   rollover       — Daily 14:47 rollover trigger           (RolloverTriggerConsumer)
 *   recenter       — Profit recenter liquidity sentinel     (ProfitRecenterConsumer)
 *   log-aggregator — Tails both log files, mobile dashboard (LogAggregatorService)
 *   open-buffer    — 9:15 AM buffered long-exit             (OpenBufferConsumer)
 *   ab-feed        — AmiBroker data plugin feed, TCP 9193   (AmiBrokerFeedConsumer)
 *
 * When the gateway exits, all consumers are stopped and this process exits.
 */
public class Launcher {

    private static final String LAUNCHED_FLAG = "nqticker.launched";
    private static final String MODE_PROP     = "nqticker.mode";
    private static final String PARENT_TUNED  = "nqticker.parent.tuned";

    public static void main(String[] args) throws Exception {
        if (System.getProperty(LAUNCHED_FLAG) != null) {
            // Inside a correctly configured child JVM — route to the right main
            switch (System.getProperty(MODE_PROP, "gateway")) {
                case "sqlite"        -> SqliteTickWriter.main(args);
                case "rollover"      -> RolloverTriggerConsumer.main(args);
                case "recenter"      -> ProfitRecenterConsumer.main(args);
                case "log-aggregator" -> LogAggregatorService.main(args);
                case "open-buffer"   -> OpenBufferConsumer.main(args);
                case "ab-feed"       -> AmiBrokerFeedConsumer.main(args);
                default              -> GatewayMain.main(args);
            }
            return;
        }

        String jarPath = resolveJarPath();
        String javaExe = ProcessHandle.current().info().command().orElse("java");

        // Bootstrap on JVM defaults → re-launch the supervisor with lean flags, then exit.
        // The re-exec carries PARENT_TUNED so the new supervisor skips this branch.
        if (System.getProperty(PARENT_TUNED) == null) {
            List<String> cmd = new ArrayList<>();
            cmd.add(javaExe);
            addBaseFlags(cmd, 64);              // supervisor only waits on children — keep it tiny
            cmd.add("-D" + PARENT_TUNED + "=true");
            cmd.add("-jar");
            cmd.add(jarPath);
            cmd.addAll(Arrays.asList(args));
            new ProcessBuilder(cmd).inheritIO().start();
            return;                            // hand off to the tuned supervisor; bootstrap exits
        }

        Process gateway      = launch(javaExe, jarPath, "gateway",       args);
        Process sqlite       = launch(javaExe, jarPath, "sqlite",        args);
        Process rollover     = launch(javaExe, jarPath, "rollover",      args);
        Process recenter     = launch(javaExe, jarPath, "recenter",      args);
        Process logAggregator = launch(javaExe, jarPath, "log-aggregator", args);
        Process openBuffer   = launch(javaExe, jarPath, "open-buffer",   args);
        // The AmiBroker feed is not part of trading: failing to start it must not stop the rest.
        Process abFeed = null;
        try {
            abFeed = launch(javaExe, jarPath, "ab-feed", args);
        } catch (IOException e) {
            System.err.println("ab-feed could not be started: " + e);
        }

        // Block until gateway exits; then bring down all consumers
        int exitCode = gateway.waitFor();
        sqlite.destroyForcibly();
        rollover.destroyForcibly();
        recenter.destroyForcibly();
        logAggregator.destroyForcibly();
        openBuffer.destroyForcibly();
        if (abFeed != null) abFeed.destroyForcibly();
        sqlite.waitFor();
        rollover.waitFor();
        recenter.waitFor();
        logAggregator.waitFor();
        openBuffer.waitFor();
        if (abFeed != null) abFeed.waitFor();

        System.exit(exitCode);
    }

    private static Process launch(String javaExe, String jarPath, String mode, String[] args)
            throws IOException {
        List<String> cmd = new ArrayList<>();
        cmd.add(javaExe);
        addBaseFlags(cmd, maxHeapMb(mode));
        cmd.add("-D" + LAUNCHED_FLAG + "=true");
        cmd.add("-D" + MODE_PROP + "=" + mode);
        cmd.add("-jar");
        cmd.add(jarPath);
        cmd.addAll(Arrays.asList(args));
        return new ProcessBuilder(cmd).inheritIO().start();
    }

    /**
     * JVM flags shared by the supervisor and every child: Chronicle's module opens, the JDK 25
     * Unsafe/native-access allowances (JEP 498/472 — require JDK 24+), and heap/GC tuning that
     * lets G1 uncommit idle heap every 5 min so the fleet shrinks off-hours.
     */
    private static void addBaseFlags(List<String> cmd, int maxHeapMb) {
        cmd.add("--add-opens"); cmd.add("java.base/java.lang.reflect=ALL-UNNAMED");
        cmd.add("--add-opens"); cmd.add("java.base/java.nio=ALL-UNNAMED");
        cmd.add("--add-opens"); cmd.add("java.base/sun.nio.ch=ALL-UNNAMED");
        cmd.add("--add-exports"); cmd.add("java.base/jdk.internal.ref=ALL-UNNAMED");
        cmd.add("--sun-misc-unsafe-memory-access=allow");
        cmd.add("--enable-native-access=ALL-UNNAMED");
        cmd.add("-XX:+UseG1GC");
        cmd.add("-XX:G1PeriodicGCInterval=300000");
        cmd.add("-Xms16m");
        cmd.add("-Xmx" + maxHeapMb + "m");
        cmd.add("-Duser.timezone=Asia/Kolkata");
    }

    /**
     * Per-role heap ceiling. Idle/event-driven roles stay tiny; the gateway needs 256m for the
     * one-time full-master Jackson readTree spike (128m OOMs on JDK 25, taking the only writer down).
     */
    private static int maxHeapMb(String mode) {
        return switch (mode) {
            case "rollover", "open-buffer" -> 64;
            case "gateway"                 -> 256;
            case "ab-feed"                 -> 128;   // a 10-day replay is read a day at a time
            default                        -> 128;
        };
    }

    private static String resolveJarPath() throws URISyntaxException {
        File jar = new File(
                Launcher.class.getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .toURI());
        return jar.getAbsolutePath();
    }
}
