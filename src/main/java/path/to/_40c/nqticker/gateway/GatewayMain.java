package path.to._40c.nqTicker.gateway;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point for the Gateway Service.
 *
 * This is the ONLY writer process. Start it before any consumer.
 *
 * Linux production startup:
 *   taskset -c 0 java -XX:+UseZGC -Xmx512m \
 *       -jar novaquant-ticker.jar
 *
 * JVM flags explained:
 *   -XX:+UseZGC           sub-millisecond GC pauses
 *   -Xmx512m              gateway is lean; Chronicle uses OS page cache, not heap
 *   taskset -c 0          pin to CPU core 0 — eliminates scheduler context switches
 */
public class GatewayMain {

    private static final Logger log = LoggerFactory.getLogger(GatewayMain.class);

    public static void main(String[] args) throws InterruptedException {
        log.info("Starting AccelPix Gateway...");
        log.info("Queue path: {}", AccelPixConfig.QUEUE_PATH);

        // Construct with retry. The daily restart is a forced Windows reboot (shutdown /r /f),
        // so for a short window after boot the AccelPix feed and the Chronicle queue can be
        // not-ready (stale single-writer lock from the hard-killed prior instance, network not
        // up yet). If construction throws and we let it propagate, this gateway JVM exits — and
        // because the Launcher stops the WHOLE consumer fleet when the gateway exits, one
        // transient hiccup takes down the entire fleet (and the ProfitRecenter liquidity
        // sentinel) for the day. Retrying here keeps a temporary startup failure contained.
        try (AccelPixGatewayService gateway = newGatewayWithRetry()) {

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutdown signal received. Stopping gateway...");
                gateway.stop();
            }));

            gateway.start();

            // Block main thread — poller runs on its own thread
            Thread.currentThread().join();
        }
    }

    /**
     * Builds the gateway, retrying transient startup failures with capped exponential backoff
     * instead of letting the JVM exit. Persistent by design: the gateway must come up even if
     * the feed/queue is briefly unavailable after the morning reboot — giving up would just
     * re-trigger the fleet teardown this is meant to prevent. A genuine misconfiguration shows
     * as repeated identical failures in the log (and is caught by the automation health check).
     */
    private static AccelPixGatewayService newGatewayWithRetry() throws InterruptedException {
        final long BASE_BACKOFF_MS = 2_000L;
        final long MAX_BACKOFF_MS  = 30_000L;
        long backoff = BASE_BACKOFF_MS;
        for (int attempt = 1; ; attempt++) {
            try {
                AccelPixGatewayService gateway = new AccelPixGatewayService();
                if (attempt > 1) log.info("Gateway construction succeeded on attempt {}.", attempt);
                return gateway;
            } catch (Throwable e) {
                // Catch Throwable, not just Exception: the post-reboot Chronicle stale-write-lock
                // failure surfaces as an Error/lock-timeout that a plain catch(Exception) misses —
                // which previously let it escape and exit the JVM (taking the fleet down). We must
                // retry on ANY construction failure so the gateway self-heals once the lock is
                // reclaimable and the feed is ready.
                log.error("Gateway construction attempt {} failed - retrying in {}s: {}",
                        attempt, backoff / 1000, e.toString());
                Thread.sleep(backoff);
                backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
            }
        }
    }
}
