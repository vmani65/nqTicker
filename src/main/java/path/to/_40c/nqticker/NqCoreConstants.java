package path.to._40c.nqTicker;

import java.time.ZoneId;

public final class NqCoreConstants {
    private NqCoreConstants() {}

    public static final ZoneId IST    = ZoneId.of("Asia/Kolkata");
    public static final String NIFTY1 = "NIFTY-1";

    /**
     * Symbol of the gateway's heartbeat records in the Chronicle queue. Written about once a
     * second whether or not market data changed; ltp carries the upstream state (1 = the last
     * AccelPix poll succeeded, 0 = it failed). AbstractTickConsumer consumes these to drive
     * onFeedStatus() and never passes them to onTick().
     */
    public static final String HEARTBEAT_SYMBOL = "__HB__";
}
