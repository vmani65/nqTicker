package path.to._40c.nqTicker.gateway;

import path.to._40c.nqTicker.model.QuoteResponse;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * Change-only filter for the gateway's poll results: a quote is published only when any
 * field of its queue payload differs from the last published payload for that symbol.
 *
 * This makes the REST-polling gateway emit exactly the shape a push feed would — every
 * change, no repeats — which the consumers must already tolerate (Phases 1-5): time-based
 * logic runs on onTimer(), liveness comes from heartbeats, never from tick cadence.
 *
 * Contract bits that matter:
 *   - A symbol seen for the first time is ALWAYS published (there is no previous payload),
 *     so every newly polled symbol gets one snapshot. ProfitRecenterConsumer depends on
 *     this: an armed leg with no observation at all classifies as LIQUID forever.
 *   - {@link #retainSymbols} must be called when the poll set changes, so a symbol that is
 *     dropped (ATM shift away) and later re-added gets a fresh snapshot instead of being
 *     judged against a stale payload.
 *
 * Used only on the gateway's poller thread — not thread-safe.
 */
final class TickDeduper {

    private record Payload(double ltp, double open, double high, double low, double close,
                           double bid, double ask, long volume, long oi) {}

    private final Map<String, Payload> lastPublished = new HashMap<>();

    /** True when this quote differs from the last published payload for its symbol. */
    boolean shouldPublish(QuoteResponse q) {
        Payload now = new Payload(q.ltp, q.open, q.high, q.low, q.close,
                q.bid, q.ask, q.volume, q.oi);
        Payload prev = lastPublished.put(q.symbol, now);
        return !now.equals(prev);
    }

    /** Drop state for symbols no longer polled, so a re-added symbol snapshots afresh. */
    void retainSymbols(Collection<String> symbols) {
        lastPublished.keySet().retainAll(symbols);
    }
}
