"""
Put-Call Parity Deviation backtest.

Signal: (CE_mid - PE_mid) - (NIFTY_mid - strike) deviates > N sigma from rolling mean.
  z < -threshold  →  CE cheap / PE bid up  →  DN signal  →  BUY PE at ask
  z > +threshold  →  CE bid up / PE cheap  →  UP signal  →  BUY CE at ask

Exit: same smart exit as frozen-option strategy (STOP at r1 if adverse, hold to r2 if r1 >= 1.5pt).
Max hold: 12 ticks (~3 seconds) if no r1 found.

Tests multiple threshold + window combinations.
"""

import csv, os
from collections import defaultdict, deque
from datetime import date, timedelta
from itertools import groupby, product

DATA_DIR   = r"C:\Users\autotrading\Documents\nqTicker"
MAX_GAP_NS = 2_000_000_000
EPOCH      = date(1970, 1, 1)
LOT        = 65
BROKERAGE  = 70
BUY_CAP    = 18_000
R1_HOLD    = 1.5
MAX_STALE_NS = 1_500_000_000   # 1.5s: discard snapshot if CE or PE hasn't updated

ALL_CYCLES = [20560, 20563, 20564, 20565, 20566, 20567,
              20570, 20571, 20572, 20573, 20578, 20579]

def parse_maps(by_sym):
    ce, pe = {}, {}
    for sym in by_sym:
        for sfx, d in (("CE", ce), ("PE", pe)):
            if sym.endswith(sfx):
                core = sym[:-len(sfx)]
                if len(core) >= 5 and core[-5:].isdigit():
                    d[int(core[-5:])] = sym
    return ce, pe

def load(cycle):
    path = os.path.join(DATA_DIR, f"day_ticks_{cycle}.csv")
    if not os.path.exists(path): return None
    by_sym = defaultdict(list)
    with open(path, newline="", encoding="latin-1") as f:
        for row in csv.DictReader(f):
            ts_raw = row.get("ts_nanos","").strip()
            if not ts_raw.isdigit(): continue
            try:
                by_sym[row["sym"]].append(
                    (int(ts_raw), float(row["ltp"]), float(row["bid"]), float(row["ask"])))
            except ValueError: continue
    for s in by_sym: by_sym[s].sort()
    return by_sym

def longest_session(ticks):
    sessions, cur = [], [ticks[0]]
    for i in range(1, len(ticks)):
        g = ticks[i][0] - ticks[i-1][0]
        if g < 0 or g > MAX_GAP_NS: sessions.append(cur); cur = [ticks[i]]
        else: cur.append(ticks[i])
    sessions.append(cur)
    return max(sessions, key=len)

def ist_min(ts, t0):
    return (9*3600 + 15*60 + (ts-t0)//1_000_000//1000) // 60

def ist_str(ts, t0):
    ms = (ts-t0)//1_000_000
    total = 9*3600 + 15*60 + ms//1000
    return f"{total//3600:02d}:{(total%3600)//60:02d}:{total%60:02d}.{ms%1000:03d}"

def next_reprice(ticks, from_idx, entry_ltp, max_ticks=20):
    for j in range(from_idx+1, min(from_idx+max_ticks, len(ticks))):
        if ticks[j][1] != entry_ltp:
            return j, ticks[j]
    return None, None

def atm_sym(nf_ltp, ce_map, pe_map, opt):
    strike = round(nf_ltp / 50) * 50
    m = ce_map if opt == "CE" else pe_map
    if not m: return None, None
    best_k = min(m, key=lambda k: abs(k - strike))
    return m[best_k], best_k

class RollingStats:
    """Rolling mean and std with optional min-samples guard."""
    def __init__(self, window):
        self.window = window
        self.buf = deque()
        self._sum = 0.0
        self._sum2 = 0.0

    def push(self, v):
        self.buf.append(v)
        self._sum  += v
        self._sum2 += v * v
        if len(self.buf) > self.window:
            old = self.buf.popleft()
            self._sum  -= old
            self._sum2 -= old * old

    def ready(self, min_samples=10):
        return len(self.buf) >= min_samples

    def zscore(self, v):
        n = len(self.buf)
        if n < 2: return 0.0
        mean = self._sum / n
        var  = max(self._sum2/n - mean*mean, 1e-12)
        std  = var ** 0.5
        if std < 0.05: return 0.0   # parity is too stable — no signal
        return (v - mean) / std

def run_day(cycle, by_sym, win, thresh, time_filter_min):
    nifty_all = by_sym.get("NIFTY-1", [])
    if not nifty_all: return []

    trading = longest_session(nifty_all)
    t0 = trading[0][0]
    ce_map, pe_map = parse_maps(by_sym)

    # cursors for CE and PE (advance forward as time progresses)
    ce_cursors = {}   # sym -> current index
    pe_cursors = {}

    def latest_tick(sym, before_ts):
        """Binary search for latest tick <= before_ts."""
        ticks = by_sym.get(sym, [])
        if not ticks: return None
        lo, hi, best = 0, len(ticks)-1, -1
        while lo <= hi:
            mid = (lo+hi)>>1
            if ticks[mid][0] <= before_ts: best=mid; lo=mid+1
            else: hi=mid-1
        return ticks[best] if best >= 0 else None

    stats = RollingStats(win)
    trades = []
    last_exit_ts = 0         # cooldown: no entry for 3s after exit
    COOLDOWN_NS = 3_000_000_000

    for i, nf in enumerate(trading):
        ts = nf[0]
        if ist_min(ts, t0) < time_filter_min: continue
        if ist_min(ts, t0) > 15*60 + 25: continue    # no trades last 5 min

        # determine current ATM CE and PE symbols
        ce_sym, strike = atm_sym(nf[1], ce_map, pe_map, "CE")
        pe_sym, _      = atm_sym(nf[1], ce_map, pe_map, "PE")
        if not ce_sym or not pe_sym: continue

        # get latest CE and PE ticks
        ce_tick = latest_tick(ce_sym, ts)
        pe_tick = latest_tick(pe_sym, ts)
        if not ce_tick or not pe_tick: continue

        # staleness check: CE/PE must have updated within MAX_STALE_NS
        if ts - ce_tick[0] > MAX_STALE_NS: continue
        if ts - pe_tick[0] > MAX_STALE_NS: continue

        # compute mids
        nf_mid = (nf[2] + nf[3]) / 2  if nf[3] > 0 else nf[1]
        ce_mid = (ce_tick[2] + ce_tick[3]) / 2
        pe_mid = (pe_tick[2] + pe_tick[3]) / 2

        if ce_mid <= 0 or pe_mid <= 0: continue

        # parity deviation
        dev = (ce_mid - pe_mid) - (nf_mid - strike)
        stats.push(dev)
        if not stats.ready(min_samples=win//2): continue

        z = stats.zscore(dev)

        # cooldown check
        if ts - last_exit_ts < COOLDOWN_NS: continue

        # signal
        if abs(z) < thresh: continue

        # direction
        if z < -thresh:      # CE cheap / PE expensive relative to parity → DN signal → BUY PE
            opt    = "PE"
            sym    = pe_sym
            action = "BUY"
            entry_price = pe_tick[3]   # pay ask
        else:                # CE expensive relative to parity → UP signal → BUY CE
            opt    = "CE"
            sym    = ce_sym
            action = "BUY"
            entry_price = ce_tick[3]   # pay ask

        if entry_price <= 0: continue

        # find entry tick in option stream
        opt_ticks = by_sym.get(sym, [])
        entry_idx = None
        lo, hi = 0, len(opt_ticks)-1
        while lo <= hi:
            mid2 = (lo+hi)>>1
            if opt_ticks[mid2][0] <= ts: entry_idx=mid2; lo=mid2+1
            else: hi=mid2-1
        if entry_idx is None: continue

        entry_ltp  = opt_ticks[entry_idx][1]   # LTP at entry time
        entry_ask  = opt_ticks[entry_idx][3]
        actual_entry = entry_ask   # we pay ask

        # find r1 (first reprice)
        r1_idx, r1 = next_reprice(opt_ticks, entry_idx, entry_ltp)
        if r1 is None: continue

        r1_pnl   = r1[1] - entry_ltp   # for BUY: profit = ltp_after - ltp_before
        r1_lag   = (r1[0] - ts) / 1e6

        # find r2
        r2_idx, r2 = next_reprice(opt_ticks, r1_idx, r1[1]) if r1_idx else (None, None)
        r2_pnl = (r2[1] - entry_ltp) if r2 else None

        # smart exit
        if r1_pnl <= 0:
            exit_pts = r1_pnl; rule = "STOP"
        elif r1_pnl < R1_HOLD:
            exit_pts = r1_pnl; rule = "Exit r1"
        else:
            exit_pts = r2_pnl if r2_pnl is not None else r1_pnl
            rule = "Hold r2" if r2_pnl is not None else "Hold r1(no r2)"

        exit_ts = r2[0] if (rule == "Hold r2" and r2) else r1[0]
        last_exit_ts = exit_ts

        gross = exit_pts * LOT
        net   = gross - BROKERAGE

        trades.append({
            "date":    str(EPOCH + timedelta(days=cycle)),
            "time":    ist_str(ts, t0),
            "opt":     opt,
            "action":  action,
            "z":       z,
            "dev":     dev,
            "entry":   actual_entry,
            "r1_pnl":  r1_pnl,
            "r1_lag":  r1_lag,
            "exit_pts":exit_pts,
            "exit_rule":rule,
            "gross":   gross,
            "net":     net,
            "is_stop": rule == "STOP",
        })

    return trades

# ── grid search ─────────────────────────────────────────────────────────────────
param_grid = list(product(
    [30, 50, 100],      # rolling window (ticks)
    [1.5, 2.0, 2.5],   # z-score threshold
    [9*60+15, 14*60+30] # time filter: all day vs after 14:30
))

# accumulate results per param combo (process each cycle once)
results = {cfg: [] for cfg in param_grid}

print("Processing cycles...")
for cycle in ALL_CYCLES:
    print(f"  cycle {cycle}...", end=" ", flush=True)
    by_sym = load(cycle)
    if not by_sym:
        print("skipped")
        continue
    for cfg in param_grid:
        win, thresh, tmin = cfg
        results[cfg].extend(run_day(cycle, by_sym, win, thresh, tmin))
    print("done")

print()
print("  " + "="*130)
print("  PUT-CALL PARITY DEVIATION — GRID SEARCH")
print("  " + "="*130)
print(f"  {'Window':>7} {'Thresh':>7} {'From':>8} {'Trades':>7} {'W/L':>7} {'Win%':>5} "
      f"{'AvgW':>8} {'AvgL':>8} {'Net':>9} {'Net/tr':>8}")
print("  " + "-"*130)

best_npt   = -9999
best_cfg   = None
best_trades= None

for cfg in param_grid:
    win, thresh, tmin = cfg
    all_trades = results[cfg]
    total = len(all_trades)
    tmin_str = f"{tmin//60:02d}:{tmin%60:02d}"
    if total == 0:
        print(f"  {win:>7} {thresh:>7.1f} {tmin_str:>8}    0 trades")
        continue

    wins   = sum(1 for r in all_trades if r["net"] > 0)
    losses = sum(1 for r in all_trades if r["net"] < 0)
    net    = sum(r["net"] for r in all_trades)
    aw = sum(r["net"] for r in all_trades if r["net"]>0)/wins if wins else 0
    al = sum(r["net"] for r in all_trades if r["net"]<0)/losses if losses else 0
    npt= net/total

    print(f"  {win:>7} {thresh:>7.1f} {tmin_str:>8} {total:>7} {wins}W/{losses}L "
          f"{wins/total*100:>4.0f}% {aw:>+8.0f} {al:>+8.0f} {net:>+9,.0f} {npt:>+8.0f}")

    if npt > best_npt and total >= 5:
        best_npt    = npt
        best_cfg    = cfg
        best_trades = all_trades

# ── best config detail ───────────────────────────────────────────────────────────
if best_trades:
    win, thresh, tmin = best_cfg
    tmin_str = f"{tmin//60:02d}:{tmin%60:02d}"
    total = len(best_trades)
    wins  = sum(1 for r in best_trades if r["net"]>0)
    losses= sum(1 for r in best_trades if r["net"]<0)
    net   = sum(r["net"] for r in best_trades)

    print()
    print(f"  BEST CONFIG: window={win}, z-thresh={thresh}, from={tmin_str}")
    print(f"  {total} trades  {wins}W/{losses}L  {wins/total*100:.0f}%  Net {net:+,.0f} Rs  Net/tr {net/total:+.0f} Rs")

    print()
    print("  Per-day (best config):")
    print(f"  {'Date':<13} {'Trades':>7} {'W/L':>7} {'Win%':>5} {'Net':>9} {'Net/tr':>8}")
    print("  " + "-"*55)
    for day, grp in groupby(best_trades, key=lambda r: r["date"]):
        grp = list(grp)
        dw  = sum(1 for r in grp if r["net"]>0)
        dl  = sum(1 for r in grp if r["net"]<0)
        dn  = sum(r["net"] for r in grp)
        print(f"  {day:<13} {len(grp):>7} {dw}W/{dl}L {dw/len(grp)*100:>4.0f}% {dn:>+9,.0f} {dn/len(grp):>+8.0f}")

    print()
    print("  Trade list (best config):")
    cols = [("#",4),("Date",11),("Time",14),("Opt",4),("z-score",8),
            ("Dev",7),("Entry",7),("R1pts",7),("Rule",18),("Exitpts",8),("Net",8),("Res",5)]
    W = sum(w+1 for _,w in cols)
    print("  " + "".join(h.rjust(w)+" " for h,w in cols))
    print("  " + "-"*W)
    for n, r in enumerate(best_trades, 1):
        res = "WIN" if r["net"]>0 else ("LOSS" if r["net"]<0 else "FLAT")
        vals = [f"#{n}", r["date"], r["time"], r["opt"],
                f"{r['z']:+.2f}", f"{r['dev']:+.2f}", f"{r['entry']:.2f}",
                f"{r['r1_pnl']:+.2f}", r["exit_rule"],
                f"{r['exit_pts']:+.2f}", f"{r['net']:+.0f}", res]
        print("  " + "".join(str(v).rjust(w)+" " for v,(_,w) in zip(vals,cols)))
    print("  " + "-"*W)

    # compare to frozen-option baseline
    print()
    print("  COMPARISON:")
    print(f"  Frozen-option F6 + filters (15 trades, 12 days): +1,205 Rs net, +80 Rs/trade")
    print(f"  PC Parity best config      ({total} trades, 12 days): {net:+,.0f} Rs net, {net/total:+.0f} Rs/trade")
