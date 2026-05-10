"""
Filter comparison — 4 scenarios on Apr 30 / May 5 / May 6.

Scenario A: baseline  — jump >= 0.06%, always hold to 2nd reprice
Scenario B: higher threshold — jump >= 0.10%, always hold to 2nd reprice
Scenario C: smart exit  — jump >= 0.06%, hold to 2nd only if 1st reprice >= 1.5 pts
Scenario D: both filters — jump >= 0.10% + hold to 2nd only if 1st reprice >= 1.5 pts
"""

import csv, math, os
from collections import defaultdict
from datetime import date, timedelta

DATA_DIR      = r"C:\Users\autotrading\Documents\nqTicker"
MAX_GAP_NS    = 2_000_000_000
MAX_LTP_DELTA = 200.0
EPOCH         = date(1970, 1, 1)
CYCLES        = [20573, 20578, 20579]
LOT           = 65
BROKERAGE     = 70
SELL_MARGIN   = 210_000
BUY_CAPITAL   = 18_000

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

def load(cycle):
    by_sym = defaultdict(list)
    with open(os.path.join(DATA_DIR, f"day_ticks_{cycle}.csv"), newline="", encoding="latin-1") as f:
        for row in csv.DictReader(f):
            ts_raw = row.get("ts_nanos","").strip()
            if not ts_raw.isdigit(): continue
            try:
                by_sym[row["sym"]].append((int(ts_raw), float(row["ltp"]), float(row["bid"]), float(row["ask"])))
            except ValueError:
                continue
    for s in by_sym: by_sym[s].sort()
    return by_sym

def ist(ts, t0):
    ms = (ts - t0) // 1_000_000
    total_sec = 9*3600 + 15*60 + ms//1000
    ms_part   = ms % 1000
    h = total_sec//3600; m = (total_sec%3600)//60; s = total_sec%60
    return f"{h:02d}:{m:02d}:{s:02d}.{ms_part:03d}"

def next_reprice(ticks, from_idx, current_ltp):
    for j in range(from_idx+1, min(from_idx+40, len(ticks))):
        if ticks[j][1] != current_ltp:
            return j, ticks[j]
    return None, None

# ── build master event list (all raw data, no filters yet) ─────────────────────
events = []   # each event has all reprice data; filtering applied per scenario

for cycle in CYCLES:
    d = EPOCH + timedelta(days=cycle)
    by_sym = load(cycle)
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
        if delta == 0 or abs(delta) > MAX_LTP_DELTA: continue
        # oscillation filter
        if i+1 < len(trading):
            nxt = trading[i+1]
            if 0 < nxt[0]-curr[0] < MAX_GAP_NS:
                nd = nxt[1]-curr[1]
                if nd*delta < 0 and abs(nd) >= 0.5*abs(delta): continue

        pct = abs(delta) / prev[1] * 100

        for opt in ("CE","PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym: continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after: continue
            if after[1] != before[1]: continue   # not frozen

            if opt == "CE":
                action = "BUY" if delta > 0 else "SELL"
                entry  = before[3] if delta > 0 else before[2]
            else:
                action = "SELL" if delta > 0 else "BUY"
                entry  = before[2] if delta > 0 else before[3]

            after_idx = next((j for j,t in enumerate(ticks) if t[0]==after[0]), None)
            if after_idx is None: continue

            r1_idx, r1 = next_reprice(ticks, after_idx, after[1])
            if r1 is None: continue

            r1_move    = r1[1] - before[1]
            r1_pnl_pts = r1_move if action == "BUY" else -r1_move
            r1_lag_ms  = (r1[0] - curr[0]) / 1e6

            r2_idx, r2 = next_reprice(ticks, r1_idx, r1[1]) if r1_idx is not None else (None, None)
            if r2 is not None:
                r2_move    = r2[1] - before[1]
                r2_pnl_pts = r2_move if action == "BUY" else -r2_move
                r2_lag_ms  = (r2[0] - curr[0]) / 1e6
            else:
                r2_pnl_pts = None
                r2_lag_ms  = None

            events.append({
                "date":      str(d),
                "time":      ist(curr[0], t0),
                "delta":     delta,
                "pct":       pct,
                "opt":       opt,
                "action":    action,
                "entry":     entry,
                "spread":    before[3]-before[2],
                "r1_pnl":   r1_pnl_pts,
                "r1_lag":   r1_lag_ms,
                "r2_pnl":   r2_pnl_pts,
                "r2_lag":   r2_lag_ms,
                "capital":  SELL_MARGIN if action == "SELL" else BUY_CAPITAL,
            })

# ── apply scenario logic ────────────────────────────────────────────────────────
def apply_scenario(events, jump_pct_min, r1_hold_threshold):
    """
    jump_pct_min      : minimum NIFTY jump % to enter trade
    r1_hold_threshold : if r1_pnl >= this, hold to r2; else exit at r1
                        None = always hold to r2
    """
    trades = []
    for e in events:
        if e["pct"] < jump_pct_min:
            continue

        r1 = e["r1_pnl"]
        r2 = e["r2_pnl"]

        # stop immediately on adverse r1
        if r1 <= 0:
            exit_pts  = r1
            exit_rule = "STOP at r1"
        elif r1_hold_threshold is not None and r1 < r1_hold_threshold:
            exit_pts  = r1
            exit_rule = f"Exit at r1 (<{r1_hold_threshold}pt)"
        else:
            # hold to r2
            if r2 is not None:
                exit_pts  = r2
                exit_rule = "Hold to r2"
            else:
                exit_pts  = r1
                exit_rule = "Hold r1 (no r2)"

        gross = exit_pts * LOT
        net   = gross - BROKERAGE
        trades.append({**e, "exit_pts": exit_pts, "exit_rule": exit_rule,
                        "gross": gross, "net": net})
    return trades

scenarios = {
    "A  baseline   (>=0.06%, always r2)":       apply_scenario(events, 0.06, None),
    "B  hi-thresh  (>=0.10%, always r2)":       apply_scenario(events, 0.10, None),
    "C  smart-exit (>=0.06%, r2 if r1>=1.5pt)": apply_scenario(events, 0.06, 1.5),
    "D  both       (>=0.10%, r2 if r1>=1.5pt)": apply_scenario(events, 0.10, 1.5),
}

# ── per-trade table for each scenario ──────────────────────────────────────────
def print_trades(label, trades):
    cols = [("#",4),("Date",11),("Time IST",14),("NF%",6),("Opt",4),("Act",5),
            ("Entry",7),("Sprd",5),("R1 pts",7),("Exit rule",22),
            ("Exit pts",9),("Gross Rs",9),("Net Rs",9),("Result",7)]
    W = sum(w+1 for _,w in cols)

    print()
    print(f"  {'='*W}")
    print(f"  SCENARIO {label}")
    print(f"  {'='*W}")
    print("  " + "".join(h.rjust(w)+" " for h,w in cols))
    print("  " + "-"*W)

    wins = losses = 0
    win_net = loss_net = 0.0

    for n, r in enumerate(trades, 1):
        res = "WIN" if r['net'] > 0 else ("LOSS" if r['net'] < 0 else "FLAT")
        if res == "WIN":  wins   += 1; win_net  += r['net']
        if res == "LOSS": losses += 1; loss_net += r['net']

        vals = [f"#{n}", r['date'], r['time'], f"{r['pct']:.3f}%",
                r['opt'], r['action'], f"{r['entry']:.2f}", f"{r['spread']:.2f}",
                f"{r['r1_pnl']:+.2f}", r['exit_rule'],
                f"{r['exit_pts']:+.2f}", f"{r['gross']:+.0f}", f"{r['net']:+.0f}", res]
        print("  " + "".join(str(v).rjust(w)+" " for v,(_,w) in zip(vals,cols)))

    print("  " + "-"*W)
    total = len(trades)
    net_total   = sum(r['net'] for r in trades)
    gross_total = sum(r['gross'] for r in trades)
    brok_total  = BROKERAGE * total
    ce_w = sum(1 for r in trades if r['opt']=="CE" and r['net']>0)
    pe_w = sum(1 for r in trades if r['opt']=="PE" and r['net']>0)
    ce_n = sum(1 for r in trades if r['opt']=="CE")
    pe_n = sum(1 for r in trades if r['opt']=="PE")

    print(f"\n  Trades: {total}  ({ce_n} CE / {pe_n} PE)")
    print(f"  Win/Loss: {wins}W / {losses}L  ({wins/total*100:.0f}% win rate)" if total else "")
    print(f"  CE wins: {ce_w}/{ce_n}   PE wins: {pe_w}/{pe_n}")
    print(f"  Avg win : {win_net/wins:+.0f} Rs" if wins else "  Avg win : --")
    print(f"  Avg loss: {loss_net/losses:+.0f} Rs" if losses else "  Avg loss: --")
    print(f"  Gross: {gross_total:+,.0f} Rs  |  Brok: -{brok_total:,} Rs  |  Net: {net_total:+,.0f} Rs")

    # per-day
    from itertools import groupby
    for day, grp in groupby(trades, key=lambda r: r['date']):
        grp  = list(grp)
        dnet = sum(r['net'] for r in grp)
        dw   = sum(1 for r in grp if r['net'] > 0)
        dl   = sum(1 for r in grp if r['net'] < 0)
        print(f"    {day}: {len(grp)} trades  {dw}W/{dl}L  net {dnet:+,.0f} Rs")

for label, trades in scenarios.items():
    print_trades(label, trades)

# ── head-to-head comparison table ──────────────────────────────────────────────
print()
print()
print("  " + "="*90)
print("  HEAD-TO-HEAD COMPARISON  (lot=65, brokerage=70 Rs/trade)")
print("  " + "="*90)
hdr2 = ("Scenario", "Trades", "W/L", "Win%", "Avg win", "Avg loss", "Gross", "Brok", "Net", "Net/trade")
wid2 = (44, 7, 7, 6, 9, 9, 9, 7, 9, 10)
print("  " + "".join(h.rjust(w)+" " for h,w in zip(hdr2,wid2)))
print("  " + "-"*sum(w+1 for w in wid2))

for label, trades in scenarios.items():
    if not trades: continue
    n  = len(trades)
    w  = sum(1 for r in trades if r['net']>0)
    l  = sum(1 for r in trades if r['net']<0)
    aw = sum(r['net'] for r in trades if r['net']>0) / w if w else 0
    al = sum(r['net'] for r in trades if r['net']<0) / l if l else 0
    gr = sum(r['gross'] for r in trades)
    bk = BROKERAGE * n
    nt = sum(r['net'] for r in trades)
    npt= nt / n if n else 0
    vals = (label, n, f"{w}W/{l}L", f"{w/n*100:.0f}%",
            f"{aw:+.0f}", f"{al:+.0f}", f"{gr:+,.0f}", f"-{bk:,}", f"{nt:+,.0f}", f"{npt:+.0f}")
    print("  " + "".join(str(v).rjust(wid)+" " for v,wid in zip(vals,wid2)))

print()
print("  KEY METRICS:")
print(f"  Break-even gross per trade  : {BROKERAGE} Rs  ({BROKERAGE/LOT:.2f} pts of option move)")
print(f"  Lot size                    : {LOT}")
print(f"  Brokerage per round-trip    : {BROKERAGE} Rs")
