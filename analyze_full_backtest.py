"""
Full backtest: F6 filter across all available trading days.
Filter F6: DN moves only + after 14:30 IST + smart exit (r1_hold_min=1.5pt)
"""

import csv, os
from collections import defaultdict
from datetime import date, timedelta
from itertools import groupby

DATA_DIR      = r"C:\Users\autotrading\Documents\nqTicker"
MAX_GAP_NS    = 2_000_000_000
MAX_LTP_DELTA = 200.0
EPOCH         = date(1970, 1, 1)
LOT           = 65
BROKERAGE     = 70
SELL_MARGIN   = 210_000
BUY_CAPITAL   = 18_000
JUMP_PCT      = 0.06
IST_CUTOFF    = 14 * 60 + 30   # 14:30 in minutes past midnight
R1_HOLD_MIN   = 1.5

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

def atm_sym(ltp, ce, pe, opt):
    strike = round(ltp / 50) * 50
    m = ce if opt == "CE" else pe
    if not m:
        return None
    return m[min(m, key=lambda k: abs(k - strike))]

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

def load(cycle):
    path = os.path.join(DATA_DIR, f"day_ticks_{cycle}.csv")
    if not os.path.exists(path):
        return None
    by_sym = defaultdict(list)
    with open(path, newline="", encoding="latin-1") as f:
        for row in csv.DictReader(f):
            ts_raw = row.get("ts_nanos", "").strip()
            if not ts_raw.isdigit():
                continue
            try:
                by_sym[row["sym"]].append(
                    (int(ts_raw), float(row["ltp"]), float(row["bid"]), float(row["ask"]))
                )
            except ValueError:
                continue
    for s in by_sym:
        by_sym[s].sort()
    return by_sym

def next_reprice(ticks, from_idx, current_ltp):
    for j in range(from_idx + 1, min(from_idx + 40, len(ticks))):
        if ticks[j][1] != current_ltp:
            return j, ticks[j]
    return None, None

def ist_min(ts, t0):
    ms = (ts - t0) // 1_000_000
    total_sec = 9 * 3600 + 15 * 60 + ms // 1000
    return total_sec // 60   # minutes past midnight

def ist_str(ts, t0):
    ms = (ts - t0) // 1_000_000
    total_sec = 9 * 3600 + 15 * 60 + ms // 1000
    ms_part = ms % 1000
    h = total_sec // 3600
    m = (total_sec % 3600) // 60
    s = total_sec % 60
    return f"{h:02d}:{m:02d}:{s:02d}.{ms_part:03d}"

all_trades = []

for cycle in ALL_CYCLES:
    d = EPOCH + timedelta(days=cycle)
    by_sym = load(cycle)
    if by_sym is None:
        print(f"  [SKIP] cycle {cycle} ({d}) — file not found")
        continue

    nifty_all = by_sym.get("NIFTY-1", [])
    if not nifty_all:
        print(f"  [SKIP] cycle {cycle} ({d}) — no NIFTY-1 ticks")
        continue

    sessions, cur = [], [nifty_all[0]]
    for i in range(1, len(nifty_all)):
        g = nifty_all[i][0] - nifty_all[i - 1][0]
        if g < 0 or g > MAX_GAP_NS:
            sessions.append(cur); cur = [nifty_all[i]]
        else:
            cur.append(nifty_all[i])
    sessions.append(cur)
    trading = max(sessions, key=len)
    t0 = trading[0][0]

    ce_map, pe_map = parse_maps(by_sym)
    day_trades = 0

    for i in range(1, len(trading)):
        prev, curr = trading[i - 1], trading[i]
        g = curr[0] - prev[0]
        if g < 0 or g > MAX_GAP_NS:
            continue
        delta = curr[1] - prev[1]
        if delta == 0 or abs(delta) > MAX_LTP_DELTA:
            continue
        if abs(delta) < prev[1] * JUMP_PCT / 100:
            continue
        # oscillation filter
        if i + 1 < len(trading):
            nxt = trading[i + 1]
            if 0 < nxt[0] - curr[0] < MAX_GAP_NS:
                nd = nxt[1] - curr[1]
                if nd * delta < 0 and abs(nd) >= 0.5 * abs(delta):
                    continue

        # F6: DN moves only
        if delta >= 0:
            continue

        # F6: after 14:30 IST
        if ist_min(curr[0], t0) < IST_CUTOFF:
            continue

        pct = abs(delta) / prev[1] * 100

        for opt in ("CE", "PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym:
                continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after:
                continue
            if after[1] != before[1]:
                continue  # not frozen

            if opt == "CE":
                action = "SELL"   # DN move: sell CE
                entry  = before[2]
            else:
                action = "BUY"    # DN move: buy PE
                entry  = before[3]

            after_idx = next((j for j, t in enumerate(ticks) if t[0] == after[0]), None)
            if after_idx is None:
                continue

            r1_idx, r1 = next_reprice(ticks, after_idx, after[1])
            if r1 is None:
                continue

            r1_move    = r1[1] - before[1]
            r1_pnl     = r1_move if action == "BUY" else -r1_move
            r1_lag_ms  = (r1[0] - curr[0]) / 1e6

            r2_idx, r2 = next_reprice(ticks, r1_idx, r1[1])
            if r2 is not None:
                r2_move = r2[1] - before[1]
                r2_pnl  = r2_move if action == "BUY" else -r2_move
                r2_lag_ms = (r2[0] - curr[0]) / 1e6
            else:
                r2_pnl = None
                r2_lag_ms = None

            # smart exit
            if r1_pnl <= 0:
                exit_pts  = r1_pnl
                exit_lag  = r1_lag_ms
                exit_rule = "STOP at r1"
            elif r1_pnl < R1_HOLD_MIN:
                exit_pts  = r1_pnl
                exit_lag  = r1_lag_ms
                exit_rule = f"Exit r1 (<{R1_HOLD_MIN}pt)"
            else:
                if r2_pnl is not None:
                    exit_pts  = r2_pnl
                    exit_lag  = r2_lag_ms
                    exit_rule = "Hold to r2"
                else:
                    exit_pts  = r1_pnl
                    exit_lag  = r1_lag_ms
                    exit_rule = "Hold r1 (no r2)"

            gross = exit_pts * LOT
            net   = gross - BROKERAGE
            capital = SELL_MARGIN if action == "SELL" else BUY_CAPITAL

            all_trades.append({
                "date":      str(d),
                "cycle":     cycle,
                "time":      ist_str(curr[0], t0),
                "ist_min":   ist_min(curr[0], t0),
                "delta":     delta,
                "pct":       pct,
                "opt":       opt,
                "action":    action,
                "entry":     entry,
                "spread":    before[3] - before[2],
                "r1_pnl":   r1_pnl,
                "r1_lag":   r1_lag_ms,
                "exit_pts":  exit_pts,
                "exit_lag":  exit_lag,
                "exit_rule": exit_rule,
                "gross":     gross,
                "net":       net,
                "capital":   capital,
            })
            day_trades += 1

    print(f"  {d} (cycle {cycle}): {day_trades} trades")

# ── per-trade table ─────────────────────────────────────────────────────────────
cols = [("#", 4), ("Date", 11), ("Time", 14), ("NF%", 6), ("Opt", 4),
        ("Act", 5), ("Entry", 7), ("Sprd", 5), ("R1pts", 6),
        ("Exit rule", 22), ("Exitpts", 8), ("Gross", 8), ("Net", 8), ("Res", 5)]
W = sum(w + 1 for _, w in cols)

print()
print("  " + "=" * W)
print("  F6 FULL BACKTEST  (DN only + after 14:30 IST + smart exit, lot=65, brok=70)")
print("  " + "=" * W)
print("  " + "".join(h.rjust(w) + " " for h, w in cols))
print("  " + "-" * W)

wins = losses = 0
win_net = loss_net = 0.0

for n, r in enumerate(all_trades, 1):
    res = "WIN" if r["net"] > 0 else ("LOSS" if r["net"] < 0 else "FLAT")
    if res == "WIN":
        wins += 1; win_net += r["net"]
    if res == "LOSS":
        losses += 1; loss_net += r["net"]

    vals = [f"#{n}", r["date"], r["time"], f"{r['pct']:.3f}%",
            r["opt"], r["action"], f"{r['entry']:.2f}", f"{r['spread']:.2f}",
            f"{r['r1_pnl']:+.2f}", r["exit_rule"],
            f"{r['exit_pts']:+.2f}", f"{r['gross']:+.0f}", f"{r['net']:+.0f}", res]
    print("  " + "".join(str(v).rjust(w) + " " for v, (_, w) in zip(vals, cols)))

print("  " + "-" * W)

# ── summary ─────────────────────────────────────────────────────────────────────
total = len(all_trades)
net_total   = sum(r["net"] for r in all_trades)
gross_total = sum(r["gross"] for r in all_trades)
brok_total  = BROKERAGE * total

print()
print("  SUMMARY")
print("  " + "=" * 70)
print(f"  Days analysed : {len(ALL_CYCLES)} cycles  ({len(set(r['date'] for r in all_trades))} with trades)")
print(f"  Trades        : {total}  ({sum(1 for r in all_trades if r['opt']=='CE')} CE / {sum(1 for r in all_trades if r['opt']=='PE')} PE)")
if total:
    print(f"  Win / Loss    : {wins}W / {losses}L  ({wins/total*100:.0f}% win rate)")
    print(f"  Avg win (net) : {win_net/wins:+.0f} Rs" if wins else "  Avg win  : --")
    print(f"  Avg loss(net) : {loss_net/losses:+.0f} Rs" if losses else "  Avg loss : --")
    print(f"  Max win       : {max(r['net'] for r in all_trades):+,.0f} Rs")
    print(f"  Max loss      : {min(r['net'] for r in all_trades):+,.0f} Rs")
print(f"  Gross P&L     : {gross_total:+,.0f} Rs")
print(f"  Brokerage     : -{brok_total:,} Rs  ({total} x {BROKERAGE})")
print(f"  Net P&L       : {net_total:+,.0f} Rs")
if total:
    print(f"  Net / trade   : {net_total/total:+.0f} Rs")

print()
print("  Per-day breakdown:")
print(f"  {'Date':<13} {'Trades':>7} {'W/L':>6} {'Win%':>5} {'Gross':>9} {'Net':>9} {'Net/tr':>8}")
print("  " + "-" * 65)
for day, grp in groupby(all_trades, key=lambda r: r["date"]):
    grp  = list(grp)
    dw   = sum(1 for r in grp if r["net"] > 0)
    dl   = sum(1 for r in grp if r["net"] < 0)
    dg   = sum(r["gross"] for r in grp)
    dn   = sum(r["net"] for r in grp)
    wp   = dw / len(grp) * 100
    npt  = dn / len(grp)
    print(f"  {day:<13} {len(grp):>7} {dw}W/{dl}L {wp:>4.0f}% {dg:>+9,.0f} {dn:>+9,.0f} {npt:>+8.0f}")
