package path.to._40c.nqTicker.analysis;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.WireIn;

/**
 * Dumps all ticks from the target Chronicle cycle to CSV stdout.
 * Scope: from first NIFTY-1 LTP change (market open) through end of file.
 * Columns: ts_nanos,sym,ltp,bid,ask
 *
 * Usage: -Dcycle=20579  (omit for latest cycle)
 */
public class DayTickDumper {

    private static final String QUEUE_PATH = "C:/novaquant/data/ticks";
    private static final String NIFTY      = "NIFTY-1";

    public static void main(String[] args) throws Exception {
        int targetCycle = Integer.getInteger("cycle", -1);

        System.out.println("ts_nanos,sym,ltp,bid,ask");

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(QUEUE_PATH)
                .readOnly(true).build()) {

            ExcerptTailer tailer = queue.createTailer("dtd-" + System.currentTimeMillis());
            tailer.toStart();

            int    lastCycle      = -1;
            boolean inTarget      = false;
            double premarketNifty = 0;
            boolean marketOpen    = false;

            while (true) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    if (!dc.isPresent()) break;

                    int cycle = queue.rollCycle().toCycle(tailer.index());

                    if (cycle != lastCycle) {
                        if (inTarget) break; // done with our day
                        lastCycle = cycle;
                        if (targetCycle < 0 || cycle == targetCycle) {
                            inTarget = true;
                            premarketNifty = 0;
                            marketOpen     = false;
                            if (targetCycle < 0) targetCycle = cycle;
                            System.err.printf("Reading cycle %d%n", cycle);
                        }
                    }

                    WireIn w = dc.wire();
                    long   ts  = w.read("ts").int64();
                    String sym = w.read("sym").text();
                    double ltp = w.read("ltp").float64();
                    w.read("op").float64(); w.read("hp").float64();
                    w.read("lp").float64(); w.read("cp").float64();
                    double bid = w.read("bid").float64();
                    double ask = w.read("ask").float64();
                    w.read("vol").int64(); w.read("oi").int64();

                    if (!inTarget) continue;

                    // Market open detection
                    if (!marketOpen && NIFTY.equals(sym) && ltp > 0) {
                        if (premarketNifty == 0) premarketNifty = ltp;
                        else if (ltp != premarketNifty) {
                            marketOpen = true;
                            System.err.printf("Market open: NIFTY %.2f->%.2f%n", premarketNifty, ltp);
                        }
                    }

                    if (!marketOpen) continue;
                    if (ltp <= 0 || bid <= 0 || ask <= 0) continue;

                    System.out.printf("%d,%s,%.2f,%.2f,%.2f%n", ts, sym, ltp, bid, ask);
                }
            }
        }
    }
}
