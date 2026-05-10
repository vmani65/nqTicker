"""
Multi-day NIFTY jump / CE-lag edge analysis.
For each trading day CSV (day_ticks_CYCLE.csv), finds all NIFTY-1 jumps
>= JUMP_THRESHOLD_PCT of current price, then checks ATM CE and PE response
in the immediately following tick.

Edge thesis: after a large NIFTY jump, ATM CE is frozen (unchanged) for at
least one full 250ms poll cycle. That window is exploitable.

Output: per-day table + aggregate summary.
"""

import csv, math, glob, os, re
from collections import defaultdict

# ── Config ─────────────────────────────────────────────────────────────────────
DATA_DIR          = r"C:\Users\autotrading\Documents\nqTicker"
JUMP_THRESHOLD_PCT = 0.06     # % of NIFTY price — below this, not worth trading after costs
MAX_GAP_NS         = 2_000_000_000  # 2s — JVM restart boundary
MAX_LTP_DELTA      = 200.0          # pts — impossible in one real poll, reject artifact

# ── Strike / symbol helpers ────────────────────────────────────────────────────
def parse_option_syms(by_sym):
    """Return {strike: sym} for CE and PE separately."""
    ce_map, pe_map = {}, {}
    for sym in by_sym:
        for suffix, d in (("CE", ce_map), ("PE", pe_map)):
            if sym.endswith(suffix):
                core = sym[:-len(suffix)]
                if len(core) >= 5 and core[-5:].isdigit():
                    d[int(core[-5:])] = sym
    return ce_map, pe_map

def atm_sym(nifty_ltp, ce_map, pe_map, opt):
    atm = round(nifty_ltp / 50) * 50
    m = ce_map if opt == "CE" else pe_map
    if not m:
        return None
    return m[min(m, key=lambda k: abs(k - atm))]

# ── Binary search ───────────────────────────────────────────────────────────────
def find_before(ticks, ts):
    lo, hi, best = 0, len(ticks) - 1, -1
    while lo <= hi:
        mid = (lo + hi) >> 1
        if ticks[mid][0] <= ts:
            best = mid; lo = mid + 1
        else:
            hi = mid - 1
    return ticks[best] if best >= 0 else None

def find_after(ticks, ts):
    lo, hi, best = 0, len(ticks) - 1, -1
    while lo <= hi:
        mid = (lo + hi) >> 1
        if ticks[mid][0] > ts:
            best = mid; hi = mid - 1
        else:
            lo = mid + 1
    return ticks[best] if best >= 0 else None

# ── Per-day analysis ───────────────────────────────────────────────────────────
def analyse_day(csv_path):
    cycle = int(re.search(r"(\d+)\.csv$", csv_path).group(1))

    by_sym = defaultdict(list)
    with open(csv_path, newline="", encoding="latin-1") as f:
        reader = csv.DictReader(f)
        for row in reader:
            ts_raw = row.get("ts_nanos", "").strip()
            if not ts_raw.isdigit():
                continue
            ts  = int(ts_raw)
            sym = row["sym"]
            try:
                ltp = float(row["ltp"])
                bid = float(row["bid"])
                ask = float(row["ask"])
            except ValueError:
                continue
            by_sym[sym].append((ts, ltp, bid, ask))

    if not by_sym.get("NIFTY-1"):
        return cycle, None   # no data / holiday

    for sym in by_sym:
        by_sym[sym].sort(key=lambda x: x[0])

    # Split NIFTY into JVM sessions, pick longest
    nifty_all = by_sym["NIFTY-1"]
    sessions, cur = [], [nifty_all[0]]
    for i in range(1, len(nifty_all)):
        gap = nifty_all[i][0] - nifty_all[i-1][0]
        if gap < 0 or gap > MAX_GAP_NS:
            sessions.append(cur); cur = [nifty_all[i]]
        else:
            cur.append(nifty_all[i])
    sessions.append(cur)
    trading = max(sessions, key=len)

    ce_map, pe_map = parse_option_syms(by_sym)
    if not ce_map and not pe_map:
        return cycle, None   # no options in this day's data

    # Find all qualifying jumps
    results = []
    for i in range(1, len(trading)):
        prev, curr = trading[i-1], trading[i]
        gap = curr[0] - prev[0]
        if gap < 0 or gap > MAX_GAP_NS:
            continue
        delta = curr[1] - prev[1]
        if delta == 0:
            continue
        if abs(delta) > MAX_LTP_DELTA:
            continue
        threshold = prev[1] * JUMP_THRESHOLD_PCT / 100.0
        if abs(delta) < threshold:
            continue
        # Reject oscillation: if the very next tick reverses > 50% of the move, skip
        if i + 1 < len(trading):
            nxt = trading[i + 1]
            nxt_gap = nxt[0] - curr[0]
            if 0 < nxt_gap < MAX_GAP_NS:
                nxt_delta = nxt[1] - curr[1]
                if nxt_delta * delta < 0 and abs(nxt_delta) >= 0.5 * abs(delta):
                    continue

        # For each CE/PE, check response
        evt = {
            "ts": curr[0],
            "nf_prev": prev[1],
            "nf_curr": curr[1],
            "delta": delta,
            "pct": delta / prev[1] * 100.0,
            "gap_ms": gap / 1e6,
        }
        for opt in ("CE", "PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym:
                evt[opt] = None
                continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if before and after:
                opt_delta = after[1] - before[1]
                lag_ms    = (after[0] - curr[0]) / 1e6
                frozen    = (opt_delta == 0)
                direction = prev[1]  # placeholder — evaluated below
            else:
                opt_delta = float("nan")
                lag_ms    = float("nan")
                frozen    = None
            evt[opt] = {
                "sym":      sym,
                "before":   before[1] if before else None,
                "after":    after[1]  if after  else None,
                "delta":    opt_delta,
                "lag_ms":   lag_ms,
                "frozen":   frozen,
            }
        results.append(evt)

    return cycle, results

# ── Main ───────────────────────────────────────────────────────────────────────
from datetime import date, timedelta
EPOCH = date(1970, 1, 1)

csv_files = sorted(glob.glob(os.path.join(DATA_DIR, "day_ticks_2*.csv")))
print(f"Found {len(csv_files)} day CSV files\n")

all_jumps   = []
day_summary = []

for path in csv_files:
    cycle, evts = analyse_day(path)
    d = EPOCH + timedelta(days=cycle)

    if evts is None:
        print(f"  {d} (cycle {cycle}): no trading data")
        continue

    n_jumps = len(evts)
    ce_frozen = sum(1 for e in evts if e.get("CE") and e["CE"]["frozen"])
    pe_frozen = sum(1 for e in evts if e.get("PE") and e["PE"]["frozen"])
    ce_total  = sum(1 for e in evts if e.get("CE") and e["CE"]["frozen"] is not None)
    pe_total  = sum(1 for e in evts if e.get("PE") and e["PE"]["frozen"] is not None)

    ce_pct = ce_frozen / ce_total * 100 if ce_total else 0
    pe_pct = pe_frozen / pe_total * 100 if pe_total else 0

    day_summary.append((d, cycle, n_jumps, ce_frozen, ce_total, ce_pct, pe_frozen, pe_total, pe_pct))
    all_jumps.extend(evts)

    # Print per-day jump table
    print(f"{'='*100}")
    print(f"  {d} (cycle {cycle})  |  qualifying jumps >= {JUMP_THRESHOLD_PCT}%: {n_jumps}")
    print(f"  CE frozen (no move after jump): {ce_frozen}/{ce_total} = {ce_pct:.0f}%   "
          f"PE frozen: {pe_frozen}/{pe_total} = {pe_pct:.0f}%")
    print()
    print(f"  {'#':<3} {'T(offset)':>12} {'NF d':>8} {'%':>6} {'gapms':>7}  "
          f"{'CE before':>9} {'CE after':>9} {'CE d':>7} {'frozen?':>7}  "
          f"{'PE before':>9} {'PE after':>9} {'PE d':>7} {'frozen?':>7}")
    print(f"  {'-'*112}")

    t0 = evts[0]["ts"] if evts else 0
    for i, e in enumerate(evts, 1):
        offset_ms = (e["ts"] - t0) // 1_000_000
        h, r = divmod(offset_ms, 3_600_000)
        m, r = divmod(r, 60_000)
        s, ms = divmod(r, 1_000)
        tstr = f"{h:02d}:{m:02d}:{s:02d}.{ms:03d}"

        ce = e.get("CE")
        pe = e.get("PE")

        def fmt_opt(o):
            if o is None:
                return f"{'--':>9} {'--':>9} {'--':>7} {'--':>7}"
            bef = f"{o['before']:.2f}" if o['before'] is not None else "--"
            aft = f"{o['after']:.2f}"  if o['after']  is not None else "--"
            d   = f"{o['delta']:+.2f}" if not math.isnan(o['delta']) else "--"
            frz = "FROZEN" if o['frozen'] else ("moved" if o['frozen'] is False else "--")
            return f"{bef:>9} {aft:>9} {d:>7} {frz:>7}"

        print(f"  {i:<3} {tstr:>12} {e['delta']:>+8.2f} {e['pct']:>6.3f} {e['gap_ms']:>7.0f}  "
              f"{fmt_opt(ce)}  {fmt_opt(pe)}")
    print()

# ── Aggregate summary ──────────────────────────────────────────────────────────
print()
print("=" * 100)
print(f"AGGREGATE SUMMARY  (threshold >= {JUMP_THRESHOLD_PCT}% NIFTY move per 250ms tick)")
print("=" * 100)
print(f"\n{'Date':<12} {'Cycle':>6} {'Jumps':>6} {'CE frz':>8} {'CE%':>5} {'PE frz':>8} {'PE%':>5}")
print("-" * 60)
for row in day_summary:
    d, cyc, nj, cef, cet, cep, pef, pet, pep = row
    print(f"{str(d):<12} {cyc:>6} {nj:>6} {cef:>5}/{cet:<2} {cep:>5.0f}% {pef:>5}/{pet:<2} {pep:>5.0f}%")

if day_summary:
    total_jumps  = sum(r[2] for r in day_summary)
    total_ce_frz = sum(r[3] for r in day_summary)
    total_ce_tot = sum(r[4] for r in day_summary)
    total_pe_frz = sum(r[6] for r in day_summary)
    total_pe_tot = sum(r[7] for r in day_summary)
    days         = len(day_summary)

    print("-" * 60)
    print(f"\nTotal trading days analysed : {days}")
    print(f"Total qualifying jumps      : {total_jumps}  ({total_jumps/days:.1f}/day avg)")
    print(f"CE frozen after jump        : {total_ce_frz}/{total_ce_tot} = "
          f"{total_ce_frz/total_ce_tot*100:.0f}%" if total_ce_tot else "")
    print(f"PE frozen after jump        : {total_pe_frz}/{total_pe_tot} = "
          f"{total_pe_frz/total_pe_tot*100:.0f}%" if total_pe_tot else "")
    print()
    print(f"Tradeable CE opportunities (CE frozen): {total_ce_frz}  "
          f"({total_ce_frz/days:.1f}/day)")
    print(f"Tradeable PE opportunities (PE frozen): {total_pe_frz}  "
          f"({total_pe_frz/days:.1f}/day)")
    print(f"Total possible trades       : {total_ce_frz + total_pe_frz}  "
          f"({(total_ce_frz+total_pe_frz)/days:.1f}/day)")

    # Jump size distribution
    deltas = [abs(e["delta"]) for e in all_jumps]
    if deltas:
        deltas.sort()
        print(f"\nJump size distribution (abs pts):")
        print(f"  min={min(deltas):.2f}  median={deltas[len(deltas)//2]:.2f}  "
              f"max={max(deltas):.2f}  avg={sum(deltas)/len(deltas):.2f}")
