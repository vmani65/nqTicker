package path.to._40c.nqTicker.abfeed;

import java.io.IOException;

/** Where replayed 1-minute bars come from. The real one is {@link TickStore}. */
public interface BarSource {

    interface Sink {
        void bar(MinuteBarBuilder.Bar bar) throws IOException;

        /** Called now and then during a long read, bars or not, so the link can be kept alive. */
        default void progress() throws IOException {}
    }

    /**
     * Sends every stored 1-minute bar of the symbol, from the minute containing sinceMs
     * (inclusive) up to the newest stored tick, to the sink in ascending order.
     *
     * @return the number of bars sent
     * @throws Exception when the bars could not be read; the replay is then incomplete and
     *                   must not be reported to the client as finished
     */
    int replay(String symbol, long sinceMs, long nowMs, Sink sink) throws Exception;
}
