"""
Opening spread edge analysis — real market-open window.
Input: ticks_opening2.csv (market open detected via NIFTY-1 first price change)
Columns: cycle,symbol,offset_ms,ltp,bid,ask,spread,spreadPct
"""

import csv
from collections import defaultdict
from datetime import date, timedelta

CSV_FILE = r"C:\Users\autotrading\Documents\nqTicker\ticks_opening2.csv"
EPOCH    = date(1970, 1, 1)
NORM_PCT = 0.80   # spread below this = normalised
SPIKE_PCT = 1.50  # spread above this = spike (opening edge)

def cycle_to_date(c):
    return EPOCH + timedelta(days=c)

def mid(bid, ask):
    return (bid + ask) / 2.0

# ── Load ───────────────────────────────────────────────────────────────────────
rows_by_cycle = defaultdict(list)

with open(CSV_FILE, newline="") as f:
    reader = csv.DictReader(f)
    for row in reader:
        raw = row.get("cycle", "").strip()
        if not raw.isdigit():
            continue
        cycle = int(raw)
        rows_by_cycle[cycle].append({
            "sym":       row["symbol"],
            "ms":        float(row["offset_ms"]),
            "ltp":       float(row["ltp"]),
            "bid":       float(row["bid"]),
            "ask":       float(row["ask"]),
            "spread":    float(row["spread"]),
            "pct":       float(row["spreadPct"]),
        })

# ── Per-day per-symbol analysis ────────────────────────────────────────────────
print(f"{'Date':<12} {'Sym':<20} {'1stPct':>6} {'PeakPct':>8} {'Peak@ms':>8} {'Norm@ms':>8} {'Mid@peak':>9} {'Mid@norm':>9} {'DeltaRs':>8}")
print("-" * 100)

all_days = []

for cycle in sorted(rows_by_cycle):
    d    = cycle_to_date(cycle)
    rows = rows_by_cycle[cycle]

    by_sym = defaultdict(list)
    for r in rows:
        by_sym[r["sym"]].append(r)

    day_ce = None
    day_pe = None

    for sym in sorted(by_sym):
        ticks = sorted(by_sym[sym], key=lambda x: x["ms"])
        if not ticks:
            continue

        first = ticks[0]
        peak  = max(ticks, key=lambda x: x["pct"])

        # Find normalisation: first tick after peak where pct < NORM_PCT
        norm = None
        for t in ticks:
            if t["ms"] > peak["ms"] and t["pct"] < NORM_PCT:
                norm = t
                break

        delta = (mid(peak["bid"], peak["ask"]) - mid(norm["bid"], norm["ask"])) if norm else None

        tag = "CE" if "CE" in sym else ("PE" if "PE" in sym else "IDX")

        print(f"{str(d):<12} {sym:<20} {first['pct']:6.2f} {peak['pct']:8.2f} {peak['ms']:8.0f} "
              f"{norm['ms']:8.0f}ms " if norm else f"{'--':>8}ms ",
              end="")
        print(f"{mid(peak['bid'],peak['ask']):9.2f} "
              f"{mid(norm['bid'],norm['ask']):9.2f} " if norm else f"{'--':>9} {'--':>9} ",
              end="")
        print(f"{delta:8.2f}" if delta is not None else f"{'--':>8}")

        if tag in ("CE", "PE") and peak["pct"] > SPIKE_PCT:
            entry = {
                "date":       str(d),
                "cycle":      cycle,
                "sym":        sym,
                "tag":        tag,
                "peak_pct":   peak["pct"],
                "peak_ms":    peak["ms"],
                "norm_ms":    norm["ms"] if norm else None,
                "mid_peak":   mid(peak["bid"], peak["ask"]),
                "mid_norm":   mid(norm["bid"], norm["ask"]) if norm else None,
                "delta":      delta,
                "first_pct":  first["pct"],
            }
            if tag == "CE":
                day_ce = entry
            else:
                day_pe = entry

        if tag in ("CE", "PE") and peak["pct"] > SPIKE_PCT and (day_ce or day_pe):
            all_days.append((str(d), cycle, day_ce, day_pe))

# ── Straddle summary ───────────────────────────────────────────────────────────
print()
print("=" * 100)
print("STRADDLE COMPRESSION SUMMARY (only days where at least one leg spread > 1.5%)")
print()
print(f"{'Date':<12} {'CE peak%':>8} {'PE peak%':>8} {'Norm@ms CE':>10} {'Norm@ms PE':>10} "
      f"{'CE delta':>9} {'PE delta':>9} {'Straddle Rs':>12} {'Lot Rs(75)':>10}")
print("-" * 98)

qualifying = []
for d, cycle, ce, pe in all_days:
    ce_pct  = ce["peak_pct"] if ce else 0
    pe_pct  = pe["peak_pct"] if pe else 0
    ce_nm   = ce["norm_ms"]  if ce else None
    pe_nm   = pe["norm_ms"]  if pe else None
    ce_d    = ce["delta"]    if ce else None
    pe_d    = pe["delta"]    if pe else None
    straddle = (ce_d + pe_d) if ce_d is not None and pe_d is not None else None

    ce_str  = f"{ce_pct:8.2f}" if ce else "      --"
    pe_str  = f"{pe_pct:8.2f}" if pe else "      --"
    cenm    = f"{ce_nm:10.0f}" if ce_nm else "        --"
    penm    = f"{pe_nm:10.0f}" if pe_nm else "        --"
    ced_s   = f"{ce_d:9.2f}"   if ce_d is not None else "       --"
    ped_s   = f"{pe_d:9.2f}"   if pe_d is not None else "       --"
    st_s    = f"{straddle:12.2f}" if straddle else "          --"
    lot_s   = f"{straddle*75:10.0f}" if straddle else "        --"

    print(f"{d:<12} {ce_str} {pe_str} {cenm} {penm} {ced_s} {ped_s} {st_s} {lot_s}")
    if straddle:
        qualifying.append(straddle)

print()
if qualifying:
    n = len(qualifying)
    wins = sum(1 for x in qualifying if x > 0)
    print(f"Days qualifying (both legs > 1.5% spike): {n}")
    print(f"Straddle compression positive (seller wins): {wins}/{n} = {wins/n*100:.0f}%")
    print(f"Avg compression: {sum(qualifying)/n:.2f} Rs/unit  |  "
          f"Median: {sorted(qualifying)[n//2]:.2f} Rs/unit")
    print(f"Avg lot (75): {sum(qualifying)/n*75:.0f} Rs  |  "
          f"Min: {min(qualifying)*75:.0f}  Max: {max(qualifying)*75:.0f}")
else:
    print("No days found with both CE and PE spread > 1.5% at open.")

# ── Raw opening tick detail for each day ───────────────────────────────────────
print()
print("=" * 100)
print("RAW FIRST 10 TICKS AT MARKET OPEN — NIFTY-1 and options")
print()
for cycle in sorted(rows_by_cycle):
    d = cycle_to_date(cycle)
    rows = rows_by_cycle[cycle]
    early = [r for r in rows if r["ms"] < 5000]
    early.sort(key=lambda x: (x["ms"], x["sym"]))
    if not early:
        continue
    print(f"  {d} (cycle {cycle}):")
    for r in early[:15]:
        print(f"    {r['ms']:6.0f}ms  {r['sym']:<22} ltp={r['ltp']:8.2f}  "
              f"bid={r['bid']:8.2f}  ask={r['ask']:8.2f}  spread={r['pct']:.2f}%")
    print()
