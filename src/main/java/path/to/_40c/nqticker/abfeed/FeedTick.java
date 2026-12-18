package path.to._40c.nqTicker.abfeed;

/**
 * One tick as the AmiBroker feed sends it: an immutable copy of the fields taken from the
 * reused TickData, stamped with the wall clock at the moment it was consumed.
 */
public record FeedTick(String symbol, long ms, double ltp, long cumVolume, long oi) {}
