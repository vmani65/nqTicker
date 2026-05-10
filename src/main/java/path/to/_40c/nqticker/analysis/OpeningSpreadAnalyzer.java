package path.to._40c.nqTicker.analysis;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.WireIn;

/**
 * Reads Chronicle Queue tick data and extracts the opening window (first 120 seconds per day).
 *
 * Market open detection: the gateway writes pre-market stale prices to Chronicle long before
 * 9:15 IST. We detect the actual market open as the first tick where NIFTY-1 ltp changes
 * from its pre-market stale value. That change marks T_open; we then output all ticks
 * (any symbol) within 120 seconds of T_open.
 *
 * timestampNanos is System.nanoTime() (JVM-relative), so we use delta-time only.
 *
 * Output CSV: cycle,symbol,offset_ms,ltp,bid,ask,spread,spreadPct
 * Run via: mvn exec:java -Dexec.mainClass=path.to._40c.nqTicker.analysis.OpeningSpreadAnalyzer
 */
public class OpeningSpreadAnalyzer {

    private static final String QUEUE_PATH   = "C:/novaquant/data/ticks";
    private static final long   WINDOW_NANOS = 120_000_000_000L; // 2 minutes
    private static final String NIFTY_FUT    = "NIFTY-1";

    public static void main(String[] args) throws Exception {
        System.out.println("cycle,symbol,offset_ms,ltp,bid,ask,spread,spreadPct");

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(QUEUE_PATH)
                .readOnly(true)
                .build()) {

            ExcerptTailer tailer = queue.createTailer("osa2-" + System.currentTimeMillis());
            tailer.toStart();

            int    lastCycle        = -1;
            long   marketOpenNanos  = 0;    // nanoTime of first live NIFTY-1 tick
            double premarketNiftyLtp = 0;   // stale NIFTY-1 ltp before open
            boolean marketOpen      = false;

            while (true) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    if (!dc.isPresent()) break;

                    WireIn wire = dc.wire();
                    long   ts   = wire.read("ts").int64();
                    String sym  = wire.read("sym").text();
                    double ltp  = wire.read("ltp").float64();
                    wire.read("op").float64();
                    wire.read("hp").float64();
                    wire.read("lp").float64();
                    wire.read("cp").float64();
                    double bid  = wire.read("bid").float64();
                    double ask  = wire.read("ask").float64();
                    wire.read("vol").int64();
                    wire.read("oi").int64();

                    // Day boundary
                    int cycle = queue.rollCycle().toCycle(tailer.index());
                    if (cycle != lastCycle) {
                        lastCycle        = cycle;
                        marketOpen       = false;
                        marketOpenNanos  = 0;
                        premarketNiftyLtp = 0;
                        System.err.println("--- Day cycle: " + cycle + " ---");
                    }

                    // Market-open detection: watch NIFTY-1 ltp for first real change
                    if (NIFTY_FUT.equals(sym) && ltp > 0) {
                        if (!marketOpen) {
                            if (premarketNiftyLtp == 0) {
                                premarketNiftyLtp = ltp; // first stale price
                            } else if (ltp != premarketNiftyLtp) {
                                // First live NIFTY-1 tick — market opened
                                marketOpen      = true;
                                marketOpenNanos = ts;
                                System.err.printf("  [cycle %d] market open detected: NIFTY-1 %.2f→%.2f%n",
                                        cycle, premarketNiftyLtp, ltp);
                            }
                        }
                    }

                    if (!marketOpen) continue;

                    long offsetNanos = ts - marketOpenNanos;
                    if (offsetNanos < 0 || offsetNanos > WINDOW_NANOS) continue;

                    if (bid <= 0 || ask <= 0) continue;

                    double spread    = ask - bid;
                    double refPrice  = (ltp > 0) ? ltp : (bid + ask) / 2.0;
                    double spreadPct = spread / refPrice * 100.0;

                    System.out.printf("%d,%s,%.0f,%.2f,%.2f,%.2f,%.2f,%.4f%n",
                            cycle, sym,
                            offsetNanos / 1_000_000.0,
                            ltp, bid, ask, spread, spreadPct);
                }
            }
        }
    }
}
