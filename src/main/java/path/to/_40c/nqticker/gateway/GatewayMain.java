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

        try (AccelPixGatewayService gateway = new AccelPixGatewayService()) {

            // Warm up Jackson + OkHttp before market open
            log.info("Warming up HTTP client and JSON parser...");

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutdown signal received. Stopping gateway...");
                gateway.stop();
            }));

            gateway.start();

            // Block main thread — poller runs on its own thread
            Thread.currentThread().join();
        }
    }
}
