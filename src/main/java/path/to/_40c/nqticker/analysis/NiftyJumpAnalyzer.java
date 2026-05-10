package path.to._40c.nqTicker.analysis;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.WireIn;

import java.util.*;

/**
 * Finds the top-N largest single-tick NIFTY-1 price jumps in a trading day,
 * then reports what ATM CE and PE did at each jump moment.
 *
 * A "jump" is the absolute LTP delta between two consecutive NIFTY-1 ticks
 * (i.e. within one 250ms poll interval, NIFTY moved X points directly).
 *
 * Usage: run against a specific Chronicle cycle (days since epoch).
 *   mvn exec:java -Dexec.mainClass=...NiftyJumpAnalyzer [-Dcycle=20579] [-Dtopn=10]
 */
public class NiftyJumpAnalyzer {

    private static final String QUEUE_PATH = "C:/novaquant/data/ticks";
    private static final String NIFTY      = "NIFTY-1";
    private static final int    TOP_N      = Integer.getInteger("topn", 10);

    // One raw tick record
    static class Tick {
        long   ts;
        String sym;
        double ltp, bid, ask;
        Tick(long ts, String sym, double ltp, double bid, double ask) {
            this.ts = ts; this.sym = sym; this.ltp = ltp; this.bid = bid; this.ask = ask;
        }
        double mid()    { return (bid + ask) / 2.0; }
        double spread() { return ask - bid; }
        double spreadPct() { return ltp > 0 ? (ask - bid) / ltp * 100.0 : 0; }
    }

    // One jump event: the NIFTY tick that moved, plus surrounding option data
    static class JumpEvent {
        Tick   prev;       // NIFTY tick before the jump
        Tick   curr;       // NIFTY tick that showed the jump
        double delta;      // curr.ltp - prev.ltp
        Tick   ce;         // nearest CE tick at or after curr.ts
        Tick   pe;         // nearest PE tick at or after curr.ts
        Tick   cePrev;     // CE tick just before the jump (for delta calc)
        Tick   pePrev;     // PE tick just before the jump
    }

    public static void main(String[] args) throws Exception {
        // Determine which cycle to analyse (default: most recent)
        int targetCycle = Integer.getInteger("cycle", -1);

        // ── Pass 1: load every tick for the target cycle into memory ──────────
        System.err.println("Loading ticks from Chronicle...");
        List<Tick> allTicks = new ArrayList<>(200_000);

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(QUEUE_PATH)
                .readOnly(true).build()) {

            ExcerptTailer tailer = queue.createTailer("nja-" + System.currentTimeMillis());
            tailer.toStart();

            int lastCycle = -1;
            boolean inTarget = false;

            while (true) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    if (!dc.isPresent()) break;

                    int cycle = queue.rollCycle().toCycle(tailer.index());

                    if (cycle != lastCycle) {
                        if (inTarget) break; // done with our day
                        lastCycle = cycle;
                        if (targetCycle < 0 || cycle == targetCycle) {
                            inTarget = true;
                            System.err.printf("Reading cycle %d...%n", cycle);
                            if (targetCycle < 0) targetCycle = cycle;
                        }
                    }

                    if (!inTarget) {
                        dc.wire(); // must consume
                        WireIn w = dc.wire();
                        // skip fields
                        w.read("ts").int64(); w.read("sym").text();
                        w.read("ltp").float64(); w.read("op").float64();
                        w.read("hp").float64(); w.read("lp").float64();
                        w.read("cp").float64(); w.read("bid").float64();
                        w.read("ask").float64(); w.read("vol").int64();
                        w.read("oi").int64();
                        continue;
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

                    if (ltp > 0 && bid > 0 && ask > 0)
                        allTicks.add(new Tick(ts, sym, ltp, bid, ask));
                }
            }
        }

        System.err.printf("Loaded %,d ticks for cycle %d%n", allTicks.size(), targetCycle);

        // ── Detect market open: first NIFTY-1 LTP change ─────────────────────
        double premarketNifty = 0;
        long   marketOpenTs   = 0;
        for (Tick t : allTicks) {
            if (NIFTY.equals(t.sym)) {
                if (premarketNifty == 0) { premarketNifty = t.ltp; }
                else if (t.ltp != premarketNifty) {
                    marketOpenTs = t.ts;
                    System.err.printf("Market open: NIFTY %.2f → %.2f%n", premarketNifty, t.ltp);
                    break;
                }
            }
        }
        if (marketOpenTs == 0) {
            System.err.println("Could not detect market open — analysing all NIFTY ticks.");
        }

        // ── Pass 2: extract NIFTY-1 ticks in market-hours order ──────────────
        // Filter to ticks at/after market open
        long cutoff = marketOpenTs;
        List<Tick> niftyTicks = new ArrayList<>();
        for (Tick t : allTicks)
            if (NIFTY.equals(t.sym) && t.ts >= cutoff) niftyTicks.add(t);
        niftyTicks.sort(Comparator.comparingLong(t -> t.ts));

        // ── Pass 3: compute consecutive jumps, keep top-N ────────────────────
        // Max gap between consecutive NIFTY-1 ticks in a clean session = ~2 seconds
        // Larger gaps = JVM restart artifact (nanoTime resets) → skip
        final long MAX_TICK_GAP_NS = 2_000_000_000L; // 2 seconds
        // Also reject impossible single-poll LTP moves (circuit breaker = 10% = ~2400 pts)
        final double MAX_LTP_DELTA = 200.0;

        PriorityQueue<JumpEvent> heap = new PriorityQueue<>(
                Comparator.comparingDouble(e -> Math.abs(e.delta)));

        for (int i = 1; i < niftyTicks.size(); i++) {
            Tick prev = niftyTicks.get(i - 1);
            Tick curr = niftyTicks.get(i);

            // Skip across JVM-restart boundaries (ts gap > 2s or ts went backwards)
            long tsDiff = curr.ts - prev.ts;
            if (tsDiff < 0 || tsDiff > MAX_TICK_GAP_NS) continue;

            double delta = curr.ltp - prev.ltp;
            if (delta == 0) continue;
            if (Math.abs(delta) > MAX_LTP_DELTA) continue; // reject artifact

            JumpEvent ev = new JumpEvent();
            ev.prev  = prev;
            ev.curr  = curr;
            ev.delta = delta;

            heap.add(ev);
            if (heap.size() > TOP_N) heap.poll(); // remove smallest
        }

        // Sort final list by ts (chronological)
        List<JumpEvent> events = new ArrayList<>(heap);
        events.sort(Comparator.comparingLong(e -> e.curr.ts));

        // ── Pass 4: for each jump, find closest CE/PE ticks ──────────────────
        // Build sorted lists per symbol for binary search
        Map<String, List<Tick>> bySym = new LinkedHashMap<>();
        for (Tick t : allTicks) bySym.computeIfAbsent(t.sym, k -> new ArrayList<>()).add(t);
        bySym.values().forEach(list -> list.sort(Comparator.comparingLong(t -> t.ts)));

        for (JumpEvent ev : events) {
            // Find ATM CE and PE based on NIFTY LTP at the jump tick
            double niftyAtJump = ev.curr.ltp;
            ev.ce     = findAtmOption(bySym, niftyAtJump, "CE", ev.curr.ts, false);
            ev.pe     = findAtmOption(bySym, niftyAtJump, "PE", ev.curr.ts, false);
            ev.cePrev = findAtmOption(bySym, niftyAtJump, "CE", ev.prev.ts, true);
            ev.pePrev = findAtmOption(bySym, niftyAtJump, "PE", ev.prev.ts, true);
        }

        // ── Output ────────────────────────────────────────────────────────────
        long t0 = marketOpenTs > 0 ? marketOpenTs : (allTicks.isEmpty() ? 0 : allTicks.get(0).ts);

        System.out.printf("%n%-5s %-10s %-8s %-20s %-8s %-8s %-8s %-20s %-8s %-8s %-8s%n",
                "#", "T+ms", "NF jump", "CE sym", "CE prev", "CE now", "CE Δ",
                "PE sym", "PE prev", "PE now", "PE Δ");
        System.out.println("-".repeat(110));

        int rank = events.size();
        for (int i = events.size() - 1; i >= 0; i--) {
            JumpEvent ev = events.get(i);
            long offsetMs = (ev.curr.ts - t0) / 1_000_000L;
            String dir = ev.delta > 0 ? "↑" : "↓";

            String ceSym   = ev.ce     != null ? ev.ce.sym     : "--";
            String peSym   = ev.pe     != null ? ev.pe.sym     : "--";
            double cePrevL = ev.cePrev != null ? ev.cePrev.ltp : Double.NaN;
            double pePreL  = ev.pePrev != null ? ev.pePrev.ltp : Double.NaN;
            double ceNow   = ev.ce     != null ? ev.ce.ltp     : Double.NaN;
            double peNow   = ev.pe     != null ? ev.pe.ltp     : Double.NaN;
            double ceD     = (!Double.isNaN(cePrevL) && !Double.isNaN(ceNow)) ? ceNow - cePrevL : Double.NaN;
            double peD     = (!Double.isNaN(pePreL)  && !Double.isNaN(peNow)) ? peNow - pePreL  : Double.NaN;

            System.out.printf("%-5d %-10s %s%+7.2f  %-20s %-8.2f %-8.2f %-8s %-20s %-8.2f %-8.2f %-8s%n",
                    rank--,
                    fmtMs(offsetMs),
                    dir, ev.delta,
                    shorten(ceSym), cePrevL, ceNow, fmtDelta(ceD),
                    shorten(peSym), pePreL, peNow, fmtDelta(peD));
        }

        // ── Edge summary ──────────────────────────────────────────────────────
        System.out.println();
        System.out.println("EDGE ANALYSIS:");
        System.out.println("  NF UP jump → CE should rise, PE should fall");
        System.out.println("  NF DOWN jump → CE should fall, PE should rise");
        System.out.println();

        int ceFollows = 0, peFollows = 0, ceLags = 0, peLags = 0;
        for (JumpEvent ev : events) {
            if (ev.ce != null && ev.cePrev != null) {
                double ceD = ev.ce.ltp - ev.cePrev.ltp;
                boolean ceExpected = ev.delta > 0 ? ceD > 0 : ceD < 0;
                boolean ceLagged   = ceD == 0;
                if (ceLagged) ceLags++; else if (ceExpected) ceFollows++; else ceFollows--;
            }
            if (ev.pe != null && ev.pePrev != null) {
                double peD = ev.pe.ltp - ev.pePrev.ltp;
                boolean peExpected = ev.delta > 0 ? peD < 0 : peD > 0;
                boolean peLagged   = peD == 0;
                if (peLagged) peLags++; else if (peExpected) peFollows++; else peFollows--;
            }
        }
        System.out.printf("  CE followed expected direction: %d/%d (lagged/no-change: %d)%n",
                ceFollows, events.size(), ceLags);
        System.out.printf("  PE followed expected direction: %d/%d (lagged/no-change: %d)%n",
                peFollows, events.size(), peLags);
    }

    // Find the CE or PE option whose strike is closest to niftyLtp,
    // searching for the nearest tick to targetTs
    private static Tick findAtmOption(Map<String, List<Tick>> bySym,
                                      double niftyLtp, String type,
                                      long targetTs, boolean before) {
        int atmStrike = (int)(Math.round(niftyLtp / 50.0) * 50);

        // Try ATM ± a few strikes to find whichever is tracked
        for (int band : new int[]{0, 50, -50, 100, -100, 150, -150}) {
            int strike = atmStrike + band;
            String suffix = strike + type; // e.g. "24250CE"

            for (Map.Entry<String, List<Tick>> e : bySym.entrySet()) {
                String sym = e.getKey();
                if (!sym.endsWith(suffix)) continue;
                Tick found = findNearest(e.getValue(), targetTs, before);
                if (found != null) return found;
            }
        }
        return null;
    }

    private static Tick findNearest(List<Tick> sorted, long targetTs, boolean before) {
        int lo = 0, hi = sorted.size() - 1, best = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (sorted.get(mid).ts <= targetTs) { best = mid; lo = mid + 1; }
            else hi = mid - 1;
        }
        if (before) return best >= 0 ? sorted.get(best) : null;
        // "at or after"
        int idx = best + 1 < sorted.size() ? best + 1 : best;
        return idx >= 0 && idx < sorted.size() ? sorted.get(idx) : null;
    }

    private static String fmtMs(long ms) {
        long h = ms / 3_600_000, m = (ms % 3_600_000) / 60_000,
             s = (ms % 60_000) / 1_000, r = ms % 1_000;
        return String.format("%02d:%02d:%02d.%03d", h, m, s, r);
    }

    private static String shorten(String sym) {
        // Keep just strike+type suffix for readability
        if (sym.length() <= 20) return sym;
        return "..." + sym.substring(sym.length() - 10);
    }

    private static String fmtDelta(double d) {
        if (Double.isNaN(d)) return "--";
        return String.format("%+.2f", d);
    }
}
