"""
Test CE spread > threshold as pre-entry filter, stacked on F6 + 30s cooldown.
Logic: for each NIFTY DN jump, check the CE bid-ask spread at entry.
If CE spread <= threshold, skip the trade (market maker too alert).
Tests multiple thresholds. Reports per-day and aggregate stats.
"""

import csv, os
from collections import defaultdict
from datetime import date, timedelta
from itertools import groupby

DATA_DIR   = r"C:\Users\autotrading\Documents\nqTicker"
MAX_GAP_NS = 2_000_000_000
MAX_LTP    = 200.0
EPOCH      = date(1970, 1, 1)
LOT        = 65
BROKERAGE  = 70
SELL_MARGIN= 210_000
BUY_CAPITAL= 18_000
JUMP_PCT   = 0.06
IST_CUTOFF = 14*60 + 30
R1_HOLD    = 1.5
COOLDOWN_S = 30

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
    if not m: return None
    return m[min(m, key=lambda k: abs(k - strike))]

def find_before(ticks, ts):
    lo, hi, best = 0, len(ticks)-1, -1
    while lo <= hi:
        mid = (lo+hi)>>1
        if ticks[mid][0] <= ts: best=mid; lo=mid+1
        else: hi=mid-1
    return ticks[best] if best >= 0 else None

def find_after(ticks, ts):
    lo, hi, best = 0, len(ticks)-1, -1
    while lo <= hi:
        mid = (lo+hi)>>1
        if ticks[mid][0] > ts: best=mid; hi=mid-1
        else: lo=mid+1
    return ticks[best] if best >= 0 else None

def next_reprice(ticks, from_idx, ltp):
    for j in range(from_idx+1, min(from_idx+40, len(ticks))):
        if ticks[j][1] != ltp: return j, ticks[j]
    return None, None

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

def ist_min(ts, t0):
    ms = (ts - t0) // 1_000_000
    return (9*3600 + 15*60 + ms//1000) // 60

def ist_str(ts, t0):
    ms = (ts - t0) // 1_000_000
    total = 9*3600 + 15*60 + ms//1000
    return f"{total//3600:02d}:{(total%3600)//60:02d}:{total%60:02d}.{ms%1000:03d}"

# ── build raw events (F6 base: DN + after 14:30 + smart exit, no cooldown/spread yet)
raw_events = []

for cycle in ALL_CYCLES:
    d = EPOCH + timedelta(days=cycle)
    by_sym = load(cycle)
    if by_sym is None: continue
    nifty_all = by_sym.get("NIFTY-1", [])
    if not nifty_all: continue

    sessions, cur = [], [nifty_all[0]]
    for i in range(1, len(nifty_all)):
        g = nifty_all[i][0] - nifty_all[i-1][0]
        if g < 0 or g > MAX_GAP_NS: sessions.append(cur); cur = [nifty_all[i]]
        else: cur.append(nifty_all[i])
    sessions.append(cur)
    trading = max(sessions, key=len)
    t0 = trading[0][0]
    ce_map, pe_map = parse_maps(by_sym)

    for i in range(1, len(trading)):
        prev, curr = trading[i-1], trading[i]
        g = curr[0]-prev[0]
        if g < 0 or g > MAX_GAP_NS: continue
        delta = curr[1]-prev[1]
        if delta == 0 or abs(delta) > MAX_LTP: continue
        if abs(delta) < prev[1]*JUMP_PCT/100: continue
        if delta >= 0: continue
        if ist_min(curr[0], t0) < IST_CUTOFF: continue
        if i+1 < len(trading):
            nxt = trading[i+1]
            if 0 < nxt[0]-curr[0] < MAX_GAP_NS:
                nd = nxt[1]-curr[1]
                if nd*delta < 0 and abs(nd) >= 0.5*abs(delta): continue

        pct = abs(delta)/prev[1]*100

        # always get CE and PE for the same jump
        jump_ce_spread = None   # will be set when we process CE

        for opt in ("CE","PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym: continue
            ticks = by_sym.get(sym,[])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after: continue
            if after[1] != before[1]: continue

            action = "SELL" if opt=="CE" else "BUY"
            entry  = before[2] if opt=="CE" else before[3]
            spread = before[3]-before[2]

            if opt == "CE":
                jump_ce_spread = spread

            after_idx = next((j for j,t in enumerate(ticks) if t[0]==after[0]), None)
            if after_idx is None: continue

            r1_idx, r1 = next_reprice(ticks, after_idx, after[1])
            if r1 is None: continue
            r1_move = r1[1]-before[1]
            r1_pnl  = r1_move if action=="BUY" else -r1_move
            r1_lag  = (r1[0]-curr[0])/1e6

            r2_idx, r2 = next_reprice(ticks, r1_idx, r1[1])
            r2_pnl = ((r2[1]-before[1]) if action=="BUY" else -(r2[1]-before[1])) if r2 else None

            if r1_pnl <= 0:
                exit_pts = r1_pnl; rule = "STOP"
            elif r1_pnl < R1_HOLD:
                exit_pts = r1_pnl; rule = "Exit r1"
            else:
                exit_pts = r2_pnl if r2_pnl is not None else r1_pnl
                rule = "Hold r2" if r2_pnl is not None else "Hold r1(no r2)"

            gross = exit_pts * LOT
            net   = gross - BROKERAGE

            raw_events.append({
                "date":        str(d),
                "nifty_ts":   curr[0],
                "time":        ist_str(curr[0], t0),
                "pct":         pct,
                "opt":         opt,
                "action":      action,
                "entry":       entry,
                "spread":      spread,
                "ce_spread":   jump_ce_spread if opt=="CE" else None,  # filled for CE immediately
                "r1_pnl":     r1_pnl,
                "r1_lag":     r1_lag,
                "exit_pts":   exit_pts,
                "exit_rule":  rule,
                "gross":       gross,
                "net":         net,
                "is_stop":     rule == "STOP",
            })

# backfill ce_spread onto PE rows (same nifty_ts, same date)
ce_spreads = {(e["date"], e["nifty_ts"]): e["spread"]
              for e in raw_events if e["opt"] == "CE"}
for e in raw_events:
    if e["opt"] == "PE":
        e["ce_spread"] = ce_spreads.get((e["date"], e["nifty_ts"]))

raw_events.sort(key=lambda e: (e["date"], e["nifty_ts"]))

# ── apply cooldown then spread filter
def apply_filters(events, cooldown_s, ce_spread_min):
    cooldown_ns = int(cooldown_s * 1e9)
    trades = []
    last_stop_ts = {}

    for e in events:
        day = e["date"]
        ts  = e["nifty_ts"]
        last = last_stop_ts.get(day, -999_999_999_999_999_999)

        # cooldown gate
        if ts - last < cooldown_ns:
            continue

        # CE spread gate: skip if CE spread at this jump <= threshold
        cs = e["ce_spread"]
        if cs is not None and cs <= ce_spread_min:
            continue

        trades.append(e)
        if e["is_stop"]:
            last_stop_ts[day] = ts

    return trades

def summarise(trades, label):
    total = len(trades)
    if total == 0:
        print(f"  {label:45s}  0 trades")
        return
    wins   = sum(1 for r in trades if r["net"] > 0)
    losses = sum(1 for r in trades if r["net"] < 0)
    net    = sum(r["net"] for r in trades)
    gross  = sum(r["gross"] for r in trades)
    aw = sum(r["net"] for r in trades if r["net"]>0)/wins if wins else 0
    al = sum(r["net"] for r in trades if r["net"]<0)/losses if losses else 0
    npt = net/total
    pct = wins/total*100
    print(f"  {label:45s}  {total:>3}tr  {wins}W/{losses}L  {pct:>4.0f}%  "
          f"AvgW {aw:>+6.0f}  AvgL {al:>+6.0f}  Gross {gross:>+7,.0f}  Net {net:>+7,.0f}  Net/tr {npt:>+5.0f}")

print()
print("  " + "="*125)
print("  SPREAD FILTER TEST  (F6 base + 30s cooldown, varying CE spread minimum)")
print("  " + "="*125)
print(f"  {'Filter':45s}  {'Tr':>3}  {'W/L':>6}  {'Win%':>4}  {'AvgW':>8}  {'AvgL':>8}  {'Gross':>9}  {'Net':>9}  {'Net/tr':>7}")
print("  " + "-"*125)

summarise(apply_filters(raw_events, 30, 0.00), "F6 + 30s cooldown (baseline)")
for thresh in [0.10, 0.20, 0.30, 0.40, 0.50]:
    label = f"F6 + 30s cooldown + CE spread > {thresh:.2f}"
    trades = apply_filters(raw_events, 30, thresh)
    summarise(trades, label)

# ── per-trade detail at 0.20 threshold ──────────────────────────────────────────
best = apply_filters(raw_events, 30, 0.20)
baseline = apply_filters(raw_events, 30, 0.00)

dropped = [e for e in baseline if id(e) not in {id(x) for x in best}]
print()
print("  Trades DROPPED by CE spread > 0.20 filter:")
print(f"  {'Date':12s} {'Time':14s} {'Opt':4s} {'CE sprd':8s} {'R1':7s} {'Exit':7s} {'Net':7s} {'Rule':15s}")
print("  " + "-"*80)
for e in dropped:
    cs = e["ce_spread"] if e["ce_spread"] is not None else "?"
    print(f"  {e['date']:12s} {e['time']:14s} {e['opt']:4s} {str(cs):>8s}  "
          f"{e['r1_pnl']:>+7.2f}  {e['exit_pts']:>+7.2f}  {e['net']:>+7.0f}  {e['exit_rule']}")

# ── per-day breakdown at 0.20 ────────────────────────────────────────────────────
print()
print("  Per-day  (F6 + 30s cooldown + CE spread > 0.20):")
print(f"  {'Date':<13} {'Trades':>7} {'W/L':>6} {'Win%':>5} {'Gross':>9} {'Net':>9} {'Net/tr':>8}")
print("  " + "-"*65)
for day, grp in groupby(best, key=lambda r: r["date"]):
    grp = list(grp)
    dw  = sum(1 for r in grp if r["net"] > 0)
    dl  = sum(1 for r in grp if r["net"] < 0)
    dg  = sum(r["gross"] for r in grp)
    dn  = sum(r["net"] for r in grp)
    wp  = dw/len(grp)*100
    npt = dn/len(grp)
    print(f"  {day:<13} {len(grp):>7} {dw}W/{dl}L {wp:>4.0f}% {dg:>+9,.0f} {dn:>+9,.0f} {npt:>+8.0f}")

total_net = sum(r["net"] for r in best)
total_n   = len(best)
print(f"  {'TOTAL':<13} {total_n:>7}            "
      f"      {sum(r['gross'] for r in best):>+9,.0f} {total_net:>+9,.0f} "
      f"{total_net/total_n if total_n else 0:>+8.0f}")

# ── full trade list at 0.20 ──────────────────────────────────────────────────────
print()
print("  All trades  (F6 + 30s cooldown + CE spread > 0.20):")
cols = [("#",4),("Date",11),("Time",14),("NF%",6),("Opt",4),("CEsprd",7),
        ("R1pts",6),("Exit rule",18),("Exitpts",8),("Net",8),("Res",5)]
W = sum(w+1 for _,w in cols)
print("  " + "".join(h.rjust(w)+" " for h,w in cols))
print("  " + "-"*W)
wins = losses = 0
for n, r in enumerate(best, 1):
    res = "WIN" if r["net"]>0 else ("LOSS" if r["net"]<0 else "FLAT")
    if res=="WIN": wins+=1
    if res=="LOSS": losses+=1
    cs = f"{r['ce_spread']:.2f}" if r["ce_spread"] is not None else "?"
    vals = [f"#{n}", r["date"], r["time"], f"{r['pct']:.3f}%", r["opt"],
            cs, f"{r['r1_pnl']:+.2f}", r["exit_rule"],
            f"{r['exit_pts']:+.2f}", f"{r['net']:+.0f}", res]
    print("  " + "".join(str(v).rjust(w)+" " for v,(_,w) in zip(vals,cols)))
print("  " + "-"*W)
print(f"  Total: {total_n} trades  {wins}W/{losses}L  "
      f"({wins/total_n*100:.0f}% win)  Net {total_net:+,.0f} Rs  Net/trade {total_net/total_n if total_n else 0:+.0f} Rs")
