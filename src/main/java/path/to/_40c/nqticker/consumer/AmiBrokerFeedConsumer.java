package path.to._40c.nqTicker.consumer;

import path.to._40c.nqTicker.abfeed.BarSource;
import path.to._40c.nqTicker.abfeed.FeedServer;
import path.to._40c.nqTicker.abfeed.FeedTick;
import path.to._40c.nqTicker.abfeed.TickStore;
import path.to._40c.nqTicker.gateway.AccelPixConfig;
import path.to._40c.nqTicker.model.TickData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.function.LongSupplier;

/**
 * Serves the AmiBroker data plugin (accelpix-ab-bridge) on 127.0.0.1:{@link AccelPixConfig#AB_FEED_PORT}.
 *
 * Live ticks come from the Chronicle queue; replayed 1-minute bars come from the tick
 * database written by SqliteTickWriter, opened read-only. See {@link FeedServer} for the
 * protocol and {@link TickStore} for the replay.
 *
 * Two things differ from the other consumers:
 *   - Live ticks carry the gateway's poll-time wall clock (the queue's tsm field, surfaced
 *     as TickData.timestampMs); on records written before that field existed the base class
 *     falls back to this consumer's clock at consume time. Using the gateway's stamp keeps
 *     the plugin's live bars and the database replay bars on the same timeline.
 *   - It starts from the end of the queue. Resuming from the saved cursor would send old
 *     prices as live ticks. What was missed while this process was down is replayed from
 *     the database instead.
 */
public class AmiBrokerFeedConsumer extends AbstractTickConsumer {

    private static final Logger log = LoggerFactory.getLogger(AmiBrokerFeedConsumer.class);

    private final FeedServer server;

    public AmiBrokerFeedConsumer() throws IOException {
        this(AccelPixConfig.AB_FEED_PORT, new TickStore(AccelPixConfig.SQLITE_DB_PATH),
                System::currentTimeMillis);
    }

    /** For tests: any port, any bar source, any clock. */
    public AmiBrokerFeedConsumer(int port, BarSource bars, LongSupplier clock) throws IOException {
        super(clock);   // the same clock drives old-format timestamp fallbacks in the base class
        this.server = new FeedServer(port, bars, clock);
        try {
            server.start();
        } catch (IOException | RuntimeException e) {
            super.close();   // do not leave the queue open when the port cannot be bound
            throw e;
        }
    }

    @Override protected String  consumerId()   { return "ab-feed"; }
    @Override protected long    pauseNanos()   { return PAUSE_1MS; }
    @Override protected boolean startFromEnd() { return true; }

    @Override
    protected void onTick(TickData tick) {
        // Copy out of the reused TickData; the server queues it and returns without blocking.
        server.publish(new FeedTick(tick.symbol, tick.timestampMs, tick.ltp, tick.volume, tick.oi));
    }

    @Override
    public void close() {
        super.close();
        server.close();
    }

    public static void main(String[] args) throws Exception {
        AmiBrokerFeedConsumer consumer;
        try {
            consumer = new AmiBrokerFeedConsumer();
        } catch (Exception e) {
            // Typically the port is taken. Only this process ends; the rest of nqTicker
            // does not depend on it.
            log.error("[ab-feed] Could not start on port {}: {}", AccelPixConfig.AB_FEED_PORT, e.toString());
            System.exit(1);
            return;
        }
        try (consumer) {
            consumer.start();
            Runtime.getRuntime().addShutdownHook(new Thread(consumer::stop));
            Thread.currentThread().join();
        }
    }
}
