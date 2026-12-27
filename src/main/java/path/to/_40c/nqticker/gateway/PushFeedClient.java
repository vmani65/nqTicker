package path.to._40c.nqTicker.gateway;

import com.microsoft.signalr.HubConnection;
import com.microsoft.signalr.HubConnectionBuilder;
import com.microsoft.signalr.HubConnectionState;
import com.microsoft.signalr.TransportEnum;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The AccelPix push feed: SignalR over websocket at
 * wss://{host}/api/fda/apidata/stream?api_token=... (protocol confirmed from the vendor's
 * pix-apidata client). Subscriptions via SubscribeAll/UnsubscribeAll; the server answers a
 * new subscription with snapshots (_t, _b, _r) and then streams t / b / f events.
 *
 * Responsibilities here are transport-only:
 *   - connect, and reconnect forever with capped backoff (2s..30s) until closed
 *   - resubscribe the full desired symbol set after every (re)connect — the fresh snapshots
 *     that triggers re-prime the merger downstream
 *   - hand every parsed event object (PixEvents.*) to the listener ON THE SIGNALR THREAD:
 *     the listener must only enqueue
 *   - report connection state changes, which the gateway turns into heartbeat upstream state
 *
 * One-writer rule untouched: this class never touches Chronicle.
 */
final class PushFeedClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PushFeedClient.class);

    private static final long RECONNECT_BASE_MS = 2_000L;
    private static final long RECONNECT_MAX_MS  = 30_000L;
    private static final long START_TIMEOUT_S   = 15L;

    private final String url;
    private final Consumer<Object>  eventSink;      // called on the SignalR thread
    private final Consumer<Boolean> stateSink;      // connection up/down transitions

    private final ScheduledExecutorService reconnector =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "pix-push-reconnect");
                t.setDaemon(true);
                return t;
            });

    private final Set<String> desiredSymbols = new LinkedHashSet<>();  // guarded by this
    private HubConnection hub;                                          // guarded by this
    private volatile boolean connected = false;
    private volatile boolean closed    = false;
    private long backoffMs = RECONNECT_BASE_MS;

    PushFeedClient(String url, Consumer<Object> eventSink, Consumer<Boolean> stateSink) {
        this.url       = url;
        this.eventSink = eventSink;
        this.stateSink = stateSink;
    }

    /** Begins connecting on the reconnect thread; returns immediately. */
    void start() {
        reconnector.execute(this::connectOnce);
    }

    boolean isConnected() {
        return connected;
    }

    /**
     * Declares the full set of symbols that should be streaming. Diffs against the previous
     * set: removed symbols are unsubscribed, added ones subscribed (the server answers each
     * new subscription with snapshots). Safe to call from the gateway's writer thread.
     */
    synchronized void setSymbols(Collection<String> symbols) {
        Set<String> fresh   = new LinkedHashSet<>(symbols);
        Set<String> added   = new LinkedHashSet<>(fresh);
        added.removeAll(desiredSymbols);
        Set<String> removed = new LinkedHashSet<>(desiredSymbols);
        removed.removeAll(fresh);

        desiredSymbols.clear();
        desiredSymbols.addAll(fresh);

        if (!connected || hub == null) return;   // the next (re)connect subscribes everything
        try {
            if (!removed.isEmpty()) hub.send("UnsubscribeAll", new ArrayList<>(removed));
            if (!added.isEmpty())   hub.send("SubscribeAll",   new ArrayList<>(added));
            if (!added.isEmpty() || !removed.isEmpty()) {
                log.info("Push subscriptions updated: +{} -{}", added, removed);
            }
        } catch (Exception e) {
            log.warn("Push subscription update failed (will be retried on reconnect): {}", e.toString());
        }
    }

    // ── Connection lifecycle (reconnect thread) ────────────────────────────────

    private void connectOnce() {
        if (closed) return;
        HubConnection h = buildHub();
        try {
            h.start().blockingAwait(START_TIMEOUT_S, TimeUnit.SECONDS);
            if (h.getConnectionState() != HubConnectionState.CONNECTED) {
                throw new IllegalStateException("connection state " + h.getConnectionState());
            }
        } catch (Exception e) {
            log.warn("Push feed connect failed - retrying in {}s: {}", backoffMs / 1000, e.toString());
            try { h.stop(); } catch (Exception ignored) {}
            scheduleReconnect();
            return;
        }

        synchronized (this) {
            hub = h;
        }
        backoffMs = RECONNECT_BASE_MS;
        connected = true;
        log.info("Push feed connected");
        stateSink.accept(true);
        resubscribeAll();
    }

    private synchronized void resubscribeAll() {
        if (hub == null || desiredSymbols.isEmpty()) return;
        try {
            hub.send("SubscribeAll", new ArrayList<>(desiredSymbols));
            log.info("Push subscribed: {}", desiredSymbols);
        } catch (Exception e) {
            log.warn("Push subscribe failed: {}", e.toString());
        }
    }

    private HubConnection buildHub() {
        HubConnection h = HubConnectionBuilder.create(url)
                .shouldSkipNegotiate(true)                      // the vendor client connects wss directly
                .withTransport(TransportEnum.WEBSOCKETS)
                .setHttpClientBuilderCallback(b -> b
                        // AccelPix serves a cert outside the default JDK trust store,
                        // same as the REST poller's OkHttp client.
                        .sslSocketFactory(AccelPixGatewayService.trustAllSslContext().getSocketFactory(),
                                AccelPixGatewayService.TRUST_ALL)
                        .hostnameVerifier((host, session) -> true))
                .build();

        // Snapshot and stream variants carry the same shapes; the merger treats them alike.
        h.on("_t", arr -> forward(arr), PixEvents.Trade[].class);
        h.on("t",  arr -> forward(arr), PixEvents.Trade[].class);
        h.on("_b", arr -> forward(arr), PixEvents.Best[].class);
        h.on("b",  arr -> forward(arr), PixEvents.Best[].class);
        h.on("_r", arr -> forward(arr), PixEvents.RefsSnapshot[].class);
        h.on("f",  arr -> forward(arr), PixEvents.Ref[].class);

        h.onClosed(e -> {
            connected = false;
            if (closed) return;
            log.warn("Push feed connection closed{} - reconnecting",
                    e == null ? "" : " (" + e.getMessage() + ")");
            stateSink.accept(false);
            scheduleReconnect();
        });
        return h;
    }

    private void forward(Object[] events) {
        if (events == null) return;
        for (Object e : events) {
            if (e != null) eventSink.accept(e);
        }
    }

    private void scheduleReconnect() {
        if (closed) return;
        reconnector.schedule(this::connectOnce, backoffMs, TimeUnit.MILLISECONDS);
        backoffMs = Math.min(backoffMs * 2, RECONNECT_MAX_MS);
    }

    @Override
    public void close() {
        closed = true;
        connected = false;
        reconnector.shutdownNow();
        HubConnection h;
        synchronized (this) {
            h = hub;
            hub = null;
        }
        if (h != null) {
            try { h.stop().blockingAwait(5, TimeUnit.SECONDS); } catch (Exception ignored) {}
        }
    }
}
