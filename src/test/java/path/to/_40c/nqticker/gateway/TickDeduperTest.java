package path.to._40c.nqTicker.gateway;

import org.junit.jupiter.api.Test;
import path.to._40c.nqTicker.model.QuoteResponse;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The change-only publishing contract of the Phase-6 gateway. */
class TickDeduperTest {

    private static QuoteResponse quote(String sym, double ltp, double bid, double ask, long vol, long oi) {
        QuoteResponse q = new QuoteResponse();
        q.symbol = sym;
        q.ltp = ltp;  q.open = 100; q.high = 110; q.low = 95; q.close = 99;
        q.bid = bid;  q.ask = ask;  q.volume = vol; q.oi = oi;
        return q;
    }

    @Test
    void firstSightAlwaysPublishes_identicalRepeatDoesNot() {
        TickDeduper d = new TickDeduper();
        assertTrue(d.shouldPublish(quote("NIFTY-1", 25000, 24999, 25001, 1000, 500)),
                "a symbol's first quote is its snapshot — always published");
        assertFalse(d.shouldPublish(quote("NIFTY-1", 25000, 24999, 25001, 1000, 500)),
                "identical payload must be suppressed");
        assertFalse(d.shouldPublish(quote("NIFTY-1", 25000, 24999, 25001, 1000, 500)));
    }

    @Test
    void anySingleFieldChangePublishes() {
        TickDeduper d = new TickDeduper();
        d.shouldPublish(quote("CE", 100, 99.5, 100.5, 1000, 500));

        assertTrue(d.shouldPublish(quote("CE", 100.05, 99.5, 100.5, 1000, 500)), "ltp change");
        assertTrue(d.shouldPublish(quote("CE", 100.05, 99.45, 100.5, 1000, 500)), "bid change");
        assertTrue(d.shouldPublish(quote("CE", 100.05, 99.45, 100.55, 1000, 500)), "ask change");
        assertTrue(d.shouldPublish(quote("CE", 100.05, 99.45, 100.55, 1025, 500)), "volume change");
        assertTrue(d.shouldPublish(quote("CE", 100.05, 99.45, 100.55, 1025, 525)), "oi change");
        assertFalse(d.shouldPublish(quote("CE", 100.05, 99.45, 100.55, 1025, 525)), "then stable");
    }

    @Test
    void symbolsAreIndependent() {
        TickDeduper d = new TickDeduper();
        assertTrue(d.shouldPublish(quote("CE", 100, 99, 101, 1, 1)));
        assertTrue(d.shouldPublish(quote("PE", 100, 99, 101, 1, 1)),
                "same payload under a different symbol is that symbol's first sight");
        assertFalse(d.shouldPublish(quote("CE", 100, 99, 101, 1, 1)));
    }

    @Test
    void droppedSymbolSnapshotsAfreshWhenReAdded() {
        TickDeduper d = new TickDeduper();
        d.shouldPublish(quote("OLD_ATM_CE", 100, 99, 101, 1, 1));

        // ATM shifts away: OLD_ATM_CE leaves the poll set.
        d.retainSymbols(List.of("NIFTY-1", "NEW_ATM_CE"));

        // ATM shifts back: the unchanged payload must still publish as a fresh snapshot.
        assertTrue(d.shouldPublish(quote("OLD_ATM_CE", 100, 99, 101, 1, 1)),
                "re-added symbol must snapshot even with an unchanged payload");
    }

    @Test
    void retainKeepsSurvivorsSuppressed() {
        TickDeduper d = new TickDeduper();
        d.shouldPublish(quote("NIFTY-1", 25000, 24999, 25001, 1000, 500));
        d.retainSymbols(List.of("NIFTY-1"));
        assertFalse(d.shouldPublish(quote("NIFTY-1", 25000, 24999, 25001, 1000, 500)),
                "a symbol that stayed in the poll set keeps its dedup state");
    }
}
