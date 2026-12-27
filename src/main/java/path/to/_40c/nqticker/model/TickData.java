package path.to._40c.nqTicker.model;

/**
 * Flat tick struct — primitive fields only, zero boxing, zero GC on hot path.
 * One instance is allocated at startup and reused for every tick write/read.
 */
public final class TickData {

    public long   timestampNanos; // System.nanoTime() at poll time — interval math only, not wall clock
    public long   timestampMs;    // wall clock (epoch-ms) at poll time, stamped by the gateway;
                                  // on records written before this field existed, the consumer's
                                  // own clock at read time
    public String symbol;         // e.g. "NIFTY-1"
    public double ltp;            // last traded price
    public double open;
    public double high;
    public double low;
    public double close;          // previous close (cp in AccelPix)
    public double bid;
    public double ask;
    public long   volume;
    public long   oi;             // open interest

    public void reset() {
        timestampNanos = 0;
        timestampMs = 0;
        symbol = null;
        ltp = 0; open = 0; high = 0; low = 0; close = 0;
        bid = 0; ask = 0;
        volume = 0; oi = 0;
    }

    @Override
    public String toString() {
        return String.format("[%s] ltp=%.2f bid=%.2f ask=%.2f vol=%d oi=%d",
                symbol, ltp, bid, ask, volume, oi);
    }
}
