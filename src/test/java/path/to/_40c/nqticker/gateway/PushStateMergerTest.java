package path.to._40c.nqTicker.gateway;

import org.junit.jupiter.api.Test;
import path.to._40c.nqTicker.model.QuoteResponse;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Partial push events folding into full queue snapshots. */
class PushStateMergerTest {

    private static PixEvents.Trade trade(String sym, double price, long vol, long oi) {
        PixEvents.Trade t = new PixEvents.Trade();
        t.ticker = sym; t.price = price; t.volume = vol; t.oi = oi;
        return t;
    }

    private static PixEvents.Best best(String sym, double bid, double ask) {
        PixEvents.Best b = new PixEvents.Best();
        b.ticker = sym; b.bidPrice = bid; b.askPrice = ask;
        return b;
    }

    @Test
    void tradePublishes_bestMergesOntoIt() {
        PushStateMerger m = new PushStateMerger();

        QuoteResponse q = m.apply(trade("NIFTY-1", 25000.0, 1000, 500));
        assertNotNull(q, "a trade publishes");
        assertEquals("NIFTY-1", q.symbol);
        assertEquals(25000.0, q.ltp);
        assertEquals(1000, q.volume);

        q = m.apply(best("NIFTY-1", 24999.5, 25000.5));
        assertNotNull(q, "a best update publishes (spread monitoring)");
        assertEquals(25000.0, q.ltp, "best must not clobber the trade price");
        assertEquals(24999.5, q.bid);
        assertEquals(25000.5, q.ask);

        q = m.apply(trade("NIFTY-1", 25001.0, 1025, 500));
        assertEquals(24999.5, q.bid, "trade must not clobber the book");
    }

    @Test
    void refsEnrichWithoutPublishing() {
        PushStateMerger m = new PushStateMerger();
        m.apply(trade("CE", 100.0, 10, 5));

        PixEvents.RefsSnapshot r = new PixEvents.RefsSnapshot();
        r.ticker = "CE"; r.open = 95; r.high = 101; r.low = 94; r.close = 96; r.oi = 7;
        assertNull(m.apply(r), "refs snapshot enriches only");

        PixEvents.Ref f = new PixEvents.Ref();
        f.ticker = "CE"; f.kind = "H"; f.price = 102.5;
        assertNull(m.apply(f), "single ref update enriches only");

        QuoteResponse q = m.apply(trade("CE", 100.5, 20, 5));
        assertEquals(95.0,  q.open,  "refs snapshot landed");
        assertEquals(102.5, q.high,  "ref kind=H landed");
        assertEquals(96.0,  q.close);
    }

    @Test
    void bestBeforeAnyTradeStillCarriesTheBook() {
        PushStateMerger m = new PushStateMerger();
        QuoteResponse q = m.apply(best("PE", 10.0, 12.0));
        assertNotNull(q);
        assertEquals(0.0, q.ltp, "no trade yet - the gateway holds publishing until ltp > 0");

        q = m.apply(trade("PE", 11.0, 5, 1));
        assertEquals(10.0, q.bid, "earlier book survives the first trade");
    }

    @Test
    void retainSymbolsDropsState() {
        PushStateMerger m = new PushStateMerger();
        m.apply(trade("OLD", 100, 1, 1));
        m.retainSymbols(List.of("NIFTY-1"));

        QuoteResponse q = m.apply(best("OLD", 99, 101));
        assertEquals(0.0, q.ltp, "state for a dropped symbol starts clean when it returns");
    }

    @Test
    void malformedEventsAreIgnored() {
        PushStateMerger m = new PushStateMerger();
        assertNull(m.apply(trade(null, 1, 1, 1)), "null ticker");
        assertNull(m.apply(new Object()), "unknown event type");
        PixEvents.Ref f = new PixEvents.Ref();
        f.ticker = "X"; f.kind = null;
        assertNull(m.apply(f), "null ref kind");
    }
}
