"""
Nifty jump analysis — May 6 2026 (cycle 20579)
Find top-N single-tick NIFTY jumps, then check CE/PE lag/response.
"""

import csv, math
from collections import defaultdict

CSV_FILE = r"C:\Users\autotrading\Documents\nqTicker\day_ticks_20579.csv"
TOP_N    = 10
MAX_GAP_NS = 2_000_000_000     # 2s — filter JVM-restart artifacts

# -- Load ----------------------------------------------------------------------
by_sym = defaultdict(list)   # sym -> list of (ts, ltp, bid, ask)

with open(CSV_FILE, newline="") as f:
    reader = csv.DictReader(f)
    for row in reader:
        ts_raw = row.get("ts_nanos", "").strip()
        if not ts_raw.isdigit():
            continue
        ts   = int(ts_raw)
        sym  = row["sym"]
        ltp  = float(row["ltp"])
        bid  = float(row["bid"])
        ask  = float(row["ask"])
        by_sym[sym].append((ts, ltp, bid, ask))

# Sort by ts within each symbol (should already be ordered but ensure)
for sym in by_sym:
    by_sym[sym].sort(key=lambda x: x[0])

print(f"Symbols loaded: {sorted(by_sym.keys())}")
for sym in sorted(by_sym.keys()):
    print(f"  {sym}: {len(by_sym[sym]):,} ticks")

# -- Detect JVM restart gaps in NIFTY-1 ----------------------------------------
nifty = by_sym.get("NIFTY-1", [])
session_groups = []   # list of clean sessions (no restart gap)
current = [nifty[0]]
for i in range(1, len(nifty)):
    gap = nifty[i][0] - nifty[i-1][0]
    if gap < 0 or gap > MAX_GAP_NS:
        session_groups.append(current)
        current = [nifty[i]]
    else:
        current.append(nifty[i])
session_groups.append(current)

print(f"\nNIFTY-1 JVM sessions detected: {len(session_groups)}")
for i, sg in enumerate(session_groups):
    dur_s = (sg[-1][0] - sg[0][0]) / 1e9
    print(f"  Session {i+1}: {len(sg):,} ticks, {dur_s/3600:.2f}h")

# Use longest session (the actual trading session)
trading = max(session_groups, key=len)
t0 = trading[0][0]   # nanoTime of first tick in trading session
print(f"\nTrading session: {len(trading):,} NIFTY ticks, "
      f"duration {(trading[-1][0]-t0)/1e9/3600:.2f}h")

# -- Find top-N NIFTY jumps ----------------------------------------------------
jumps = []
for i in range(1, len(trading)):
    prev = trading[i-1]
    curr = trading[i]
    gap  = curr[0] - prev[0]
    if gap < 0 or gap > MAX_GAP_NS:
        continue
    delta = curr[1] - prev[1]   # ltp delta
    if delta == 0:
        continue
    jumps.append((abs(delta), delta, prev, curr))

jumps.sort(reverse=True)
top_jumps = jumps[:TOP_N]

# -- ATM strike logic ----------------------------------------------------------
# Available CE/PE strikes in the data
def strikes_in_data(option_type):
    result = []
    for sym in by_sym:
        if not sym.endswith(option_type):
            continue
        # Symbol format: NIFTY + YY + M + DD + STRIKE(5 digits) + type
        # Strike is always the last 5 digits before the type suffix
        core = sym[:-len(option_type)]  # e.g. "NIFTY2651224250"
        if len(core) >= 5 and core[-5:].isdigit():
            strike = int(core[-5:])
            result.append((strike, sym))
    return sorted(result)

ce_strikes = strikes_in_data("CE")
pe_strikes = strikes_in_data("PE")
print(f"\nCE strikes available: {[s for s,_ in ce_strikes]}")
print(f"PE strikes available: {[s for s,_ in pe_strikes]}")

def atm_sym(nifty_ltp, option_type):
    """Pick the CE or PE symbol with strike closest to NIFTY ATM."""
    atm = round(nifty_ltp / 50) * 50
    strikes = ce_strikes if option_type == "CE" else pe_strikes
    if not strikes:
        return None
    best = min(strikes, key=lambda x: abs(x[0] - atm))
    return best[1]   # symbol name

# -- Binary search helpers -----------------------------------------------------
def find_before(ticks, ts):
    """Last tick with ts <= target ts."""
    lo, hi, best = 0, len(ticks)-1, -1
    while lo <= hi:
        mid = (lo + hi) >> 1
        if ticks[mid][0] <= ts:
            best = mid; lo = mid + 1
        else:
            hi = mid - 1
    return ticks[best] if best >= 0 else None

def find_after(ticks, ts):
    """First tick with ts > target ts."""
    lo, hi, best = 0, len(ticks)-1, -1
    while lo <= hi:
        mid = (lo + hi) >> 1
        if ticks[mid][0] > ts:
            best = mid; hi = mid - 1
        else:
            lo = mid + 1
    return ticks[best] if best >= 0 else None

# -- Format helpers ------------------------------------------------------------
def t_str(ts_nanos):
    """Offset from trading session T0, formatted as HH:MM:SS.mmm"""
    ms = (ts_nanos - t0) // 1_000_000
    h, ms = divmod(ms, 3_600_000)
    m, ms = divmod(ms, 60_000)
    s, ms = divmod(ms, 1_000)
    return f"{h:02d}:{m:02d}:{s:02d}.{ms:03d}"

# -- Print results -------------------------------------------------------------
print()
print("=" * 120)
print(f"TOP {TOP_N} NIFTY-1 SINGLE-TICK JUMPS — MAY 6 2026")
print("=" * 120)

lag_data = []

for rank, (absd, delta, prev, curr) in enumerate(top_jumps, 1):
    nf_prev_ts, nf_prev_ltp = prev[0], prev[1]
    nf_curr_ts, nf_curr_ltp = curr[0], curr[1]

    dir_ch = "^" if delta > 0 else "v"
    print(f"\n{'-'*120}")
    print(f"RANK #{rank}  |  T={t_str(nf_curr_ts)}  |  NIFTY {nf_prev_ltp:.2f} -> {nf_curr_ltp:.2f}  "
          f"({dir_ch}{abs(delta):.2f} pts)  |  tick-gap {(nf_curr_ts-nf_prev_ts)/1e6:.0f}ms")

    for opt in ("CE", "PE"):
        sym = atm_sym(nf_curr_ltp, opt)
        if not sym:
            print(f"  {opt}: no symbol found")
            continue

        ticks = by_sym.get(sym, [])
        before = find_before(ticks, nf_prev_ts)   # before the jump
        after  = find_after(ticks, nf_curr_ts)    # after the jump

        bstr = f"{before[1]:.2f} (bid={before[2]:.2f} ask={before[3]:.2f})" if before else "N/A"
        astr = f"{after[1]:.2f}  (bid={after[2]:.2f} ask={after[3]:.2f})" if after else "N/A"

        lag_ms = (after[0] - nf_curr_ts) / 1e6 if after else float("nan")
        delta_opt = (after[1] - before[1]) if (before and after) else float("nan")

        direction_ok = None
        if before and after and before[1] != after[1]:
            if opt == "CE":
                direction_ok = (delta > 0 and delta_opt > 0) or (delta < 0 and delta_opt < 0)
            else:
                direction_ok = (delta > 0 and delta_opt < 0) or (delta < 0 and delta_opt > 0)

        lag_label = f"{lag_ms:.0f}ms lag" if not math.isnan(lag_ms) else "N/A"
        dir_label = ("OK correct" if direction_ok else ("XX wrong" if direction_ok is False else "-> no move"))

        print(f"  {opt} [{sym}]")
        print(f"      before jump:  ltp={bstr}")
        print(f"      after  jump:  ltp={astr}   d={delta_opt:+.2f}   lag={lag_label}   {dir_label}")

        if before and after:
            lag_data.append({
                "opt":    opt,
                "nf_d":   delta,
                "opt_d":  delta_opt,
                "lag_ms": lag_ms,
                "ok":     direction_ok,
                "sym":    sym,
            })

# -- Aggregate edge summary ----------------------------------------------------
print()
print("=" * 120)
print("EDGE SUMMARY")
print("=" * 120)
if lag_data:
    valid = [d for d in lag_data if d["opt_d"] != 0]
    lags  = [d["lag_ms"] for d in lag_data if not math.isnan(d["lag_ms"])]
    wins  = sum(1 for d in lag_data if d["ok"])
    no_mv = sum(1 for d in lag_data if d["opt_d"] == 0)
    print(f"  Total option observations  : {len(lag_data)}")
    print(f"  No movement (lag candidate): {no_mv}")
    print(f"  Moved correct direction    : {wins}/{len(lag_data)}")
    if lags:
        print(f"  Avg lag to next opt tick   : {sum(lags)/len(lags):.0f}ms  "
              f"min={min(lags):.0f}ms  max={max(lags):.0f}ms")
    print()
    print("  Per-event detail:")
    print(f"  {'#':<3} {'OPT':<4} {'NF d':>7} {'OPT d':>7} {'lag ms':>8} {'ok?':<10} sym")
    for i, d in enumerate(lag_data, 1):
        print(f"  {i:<3} {d['opt']:<4} {d['nf_d']:>+7.2f} {d['opt_d']:>+7.2f} {d['lag_ms']:>8.0f} "
              f"{'OK' if d['ok'] else ('XX' if d['ok'] is False else '->'):<10} {d['sym']}")
else:
    print("  No data.")
