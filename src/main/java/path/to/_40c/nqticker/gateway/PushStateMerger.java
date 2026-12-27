package path.to._40c.nqTicker.gateway;

import path.to._40c.nqTicker.model.QuoteResponse;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * Folds AccelPix push events — each carrying only part of a symbol's state — into one full
 * per-symbol snapshot, so the queue keeps its flat TickData contract and the consumers never
 * know the transport changed.
 *
 *   trade (t/_t)  → ltp, cumulative volume, oi     — publish
 *   best  (b/_b)  → bid, ask                        — publish (spread monitoring needs these)
 *   refs  (_r)    → open, high, low, prev close, oi — enrich only, no publish
 *   ref   (f)     → one OHLC field by kind           — enrich only, no publish
 *
 * apply() returns the merged snapshot to publish, or null when the event only enriched
 * state. The returned object is the internal mutable state: read it before the next apply.
 * Single-threaded (the gateway's writer thread), like TickDeduper.
 */
final class PushStateMerger {

    private final Map<String, QuoteResponse> state = new HashMap<>();

    /** Merges one event; returns the full snapshot to publish, or null for enrich-only. */
    QuoteResponse apply(Object event) {
        if (event instanceof PixEvents.Trade t) {
            if (t.ticker == null) return null;
            QuoteResponse q = stateFor(t.ticker);
            q.ltp    = t.price;
            q.volume = t.volume;
            q.oi     = t.oi;
            return q;
        }
        if (event instanceof PixEvents.Best b) {
            if (b.ticker == null) return null;
            QuoteResponse q = stateFor(b.ticker);
            q.bid = b.bidPrice;
            q.ask = b.askPrice;
            return q;
        }
        if (event instanceof PixEvents.RefsSnapshot r) {
            if (r.ticker == null) return null;
            QuoteResponse q = stateFor(r.ticker);
            q.open  = r.open;
            q.high  = r.high;
            q.low   = r.low;
            q.close = r.close;
            if (r.oi > 0) q.oi = r.oi;
            return null;
        }
        if (event instanceof PixEvents.Ref f) {
            if (f.ticker == null || f.kind == null) return null;
            QuoteResponse q = stateFor(f.ticker);
            switch (f.kind.toUpperCase()) {
                case "O" -> q.open  = f.price;
                case "H" -> q.high  = f.price;
                case "L" -> q.low   = f.price;
                case "C" -> q.close = f.price;
                default  -> { /* avg, bands... — nothing in the queue payload wants these */ }
            }
            return null;
        }
        return null;
    }

    /** Drop state for symbols no longer subscribed, so a re-added one starts clean. */
    void retainSymbols(Collection<String> symbols) {
        state.keySet().retainAll(symbols);
    }

    private QuoteResponse stateFor(String ticker) {
        return state.computeIfAbsent(ticker, sym -> {
            QuoteResponse q = new QuoteResponse();
            q.symbol = sym;
            return q;
        });
    }
}
