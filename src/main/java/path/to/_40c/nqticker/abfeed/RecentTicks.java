package path.to._40c.nqTicker.abfeed;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The last few seconds of ticks per symbol, kept in memory.
 *
 * A replay is read from the tick database, which SqliteTickWriter fills from another process
 * a moment after each tick arrives. The ticks it has not committed yet are in here, so they
 * can be sent after the replay and no tick falls between replay and live.
 *
 * Bounded by age and by count per symbol. The locks are held only for in-memory work.
 */
public final class RecentTicks {

    private final long windowMs;
    private final int  maxPerSymbol;
    private final ConcurrentHashMap<String, ArrayDeque<FeedTick>> bySymbol = new ConcurrentHashMap<>();

    public RecentTicks(long windowMs, int maxPerSymbol) {
        this.windowMs = windowMs;
        this.maxPerSymbol = maxPerSymbol;
    }

    public void add(FeedTick tick) {
        ArrayDeque<FeedTick> ticks = bySymbol.computeIfAbsent(tick.symbol(), s -> new ArrayDeque<>());
        synchronized (ticks) {
            ticks.addLast(tick);
            long oldest = tick.ms() - windowMs;
            while (ticks.size() > maxPerSymbol || ticks.peekFirst().ms() < oldest) ticks.pollFirst();
        }
    }

    /** The buffered ticks of a symbol no older than the window, oldest first. */
    public List<FeedTick> snapshot(String symbol, long nowMs) {
        ArrayDeque<FeedTick> ticks = bySymbol.get(symbol);
        if (ticks == null) return List.of();
        long oldest = nowMs - windowMs;
        List<FeedTick> out = new ArrayList<>();
        synchronized (ticks) {
            for (FeedTick t : ticks) {
                if (t.ms() >= oldest) out.add(t);
            }
        }
        return out;
    }
}
