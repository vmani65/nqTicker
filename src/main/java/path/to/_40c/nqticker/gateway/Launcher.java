package path.to._40c.nqTicker.gateway;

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
 * Self-relaunch trampoline — embeds JVM flags so plain "java -jar" works.
 *
 * Launches five child processes in parallel:
 *   gateway        — AccelPix poller + Chronicle writer   (GatewayMain)
 *   sqlite         — Chronicle reader + SQLite writer     (SqliteTickWriter)
 *   rollover       — Daily 14:47 rollover trigger          (RolloverTriggerConsumer)
 *   recenter       — Profit recenter liquidity sentinel    (ProfitRecenterConsumer)
 *   log-aggregator — Tails both log files, mobile dashboard (LogAggregatorService)
 *
 * NOTE: OpenBufferConsumer is NOT launched here — it has its own main() and must
 * be started separately if the 9:15 AM buffered-exit flow is needed.
 *
 * When the gateway exits, all consumers are stopped and this process exits.
 */
public class Launcher {

    private static final String LAUNCHED_FLAG = "nqticker.launched";
    private static final String MODE_PROP     = "nqticker.mode";

    public static void main(String[] args) throws Exception {
        if (System.getProperty(LAUNCHED_FLAG) != null) {
            // Inside a correctly configured child JVM — route to the right main
            switch (System.getProperty(MODE_PROP, "gateway")) {
                case "sqlite"        -> SqliteTickWriter.main(args);
                case "rollover"      -> RolloverTriggerConsumer.main(args);
                case "recenter"      -> ProfitRecenterConsumer.main(args);
                case "log-aggregator" -> LogAggregatorService.main(args);
                case "open-buffer"   -> OpenBufferConsumer.main(args);
                default              -> GatewayMain.main(args);
            }
            return;
        }

        String jarPath = resolveJarPath();
        String javaExe = ProcessHandle.current().info().command().orElse("java");

        Process gateway      = launch(javaExe, jarPath, "gateway",       args);
        Process sqlite       = launch(javaExe, jarPath, "sqlite",        args);
        Process rollover     = launch(javaExe, jarPath, "rollover",      args);
        Process recenter     = launch(javaExe, jarPath, "recenter",      args);
        Process logAggregator = launch(javaExe, jarPath, "log-aggregator", args);
        Process openBuffer   = launch(javaExe, jarPath, "open-buffer",   args);

        // Block until gateway exits; then bring down all consumers
        int exitCode = gateway.waitFor();
        sqlite.destroyForcibly();
        rollover.destroyForcibly();
        recenter.destroyForcibly();
        logAggregator.destroyForcibly();
        openBuffer.destroyForcibly();
        sqlite.waitFor();
        rollover.waitFor();
        recenter.waitFor();
        logAggregator.waitFor();
        openBuffer.waitFor();

        System.exit(exitCode);
    }

    private static Process launch(String javaExe, String jarPath, String mode, String[] args)
            throws IOException {
        List<String> cmd = new ArrayList<>();
        cmd.add(javaExe);
        cmd.add("--add-opens"); cmd.add("java.base/java.lang.reflect=ALL-UNNAMED");
        cmd.add("--add-opens"); cmd.add("java.base/java.nio=ALL-UNNAMED");
        cmd.add("--add-opens"); cmd.add("java.base/sun.nio.ch=ALL-UNNAMED");
        cmd.add("--add-exports"); cmd.add("java.base/jdk.internal.ref=ALL-UNNAMED");
        // Heap tuning: these are low-allocation helper JVMs. Left on defaults each one
        // floors at -Xms128m committed and is allowed up to -Xmx2g, and once idle (e.g.
        // after market close) nothing triggers a GC, so G1 never hands the committed heap
        // back. Across 7 JVMs on an 8 GB box that is ~900 MB of mostly-dead heap pinned
        // overnight. Drop the floor, cap the ceiling per role, and let G1 uncommit idle
        // heap every 5 min so the fleet shrinks outside market hours.
        cmd.add("-XX:+UseG1GC");
        cmd.add("-XX:G1PeriodicGCInterval=300000");
        cmd.add("-Xms16m");
        cmd.add("-Xmx" + maxHeapMb(mode) + "m");
        cmd.add("-Duser.timezone=Asia/Kolkata");
        cmd.add("-D" + LAUNCHED_FLAG + "=true");
        cmd.add("-D" + MODE_PROP + "=" + mode);
        cmd.add("-jar");
        cmd.add(jarPath);
        cmd.addAll(Arrays.asList(args));
        return new ProcessBuilder(cmd).inheritIO().start();
    }

    /** Per-role heap ceiling. Active consumers get headroom; idle/event-driven ones stay tiny. */
    private static int maxHeapMb(String mode) {
        return switch (mode) {
            case "rollover", "open-buffer" -> 64;   // mostly idle: daily check / waits for arm signal
            default                        -> 128;  // gateway, sqlite, recenter, log-aggregator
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
