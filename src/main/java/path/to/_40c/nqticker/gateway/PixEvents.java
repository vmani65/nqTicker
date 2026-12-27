package path.to._40c.nqTicker.gateway;

/**
 * AccelPix SignalR stream payloads, deserialized by the SignalR client's gson.
 * Shapes confirmed from the vendor's own client (pix-apidata, apidata_models.py).
 *
 * Every event arrives as a JSON array of these objects under one hub target:
 *   _t / t — trade snapshot / trade   → {@link Trade}
 *   _b / b — best snapshot / best     → {@link Best}
 *   _r     — refs snapshot            → {@link RefsSnapshot}
 *   f      — single ref update        → {@link Ref} (kind says which field)
 *
 * The feed's own "time" field counts seconds since 1980-01-01 with no zone; the gateway
 * stamps arrival wall-clock time instead, exactly as the REST poller stamped poll time.
 */
final class PixEvents {

    static final class Trade {
        public String ticker;
        public String kind;
        public double price;
        public long   qty;
        public long   volume;   // day's cumulative volume, as the REST vol field
        public long   oi;
        public double time;
    }

    static final class Best {
        public String ticker;
        public String kind;
        public double bidPrice;
        public long   bidQty;
        public double askPrice;
        public long   askQty;
        public double time;
    }

    static final class RefsSnapshot {
        public String ticker;
        public String kind;
        public double open;
        public double close;    // previous close, as the REST cp field
        public double high;
        public double low;
        public double avg;
        public long   oi;
    }

    static final class Ref {
        public String ticker;
        public String kind;     // which field this price updates: O/H/L/C/A...
        public double price;
    }

    private PixEvents() {}
}
