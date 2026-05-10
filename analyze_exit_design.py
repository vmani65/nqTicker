"""
Exit rule: hold one extra tick on winners, stop immediately on losers.
Brokerage: 70 Rs per lot round-trip (both legs).
Lot size: 65 (updated from 75).

Entry  : stale bid/ask right after NIFTY jump >= 0.06%
Stop   : first reprice adverse  -> exit immediately at that tick
Hold   : first reprice favourable -> hold to SECOND reprice, exit there
"""

import csv, math, os
from collections import defaultdict
from datetime import date, timedelta

DATA_DIR      = r"C:\Users\autotrading\Documents\nqTicker"
JUMP_PCT      = 0.06
MAX_GAP_NS    = 2_000_000_000
MAX_LTP_DELTA = 200.0
EPOCH         = date(1970, 1, 1)
CYCLES        = [20573, 20578, 20579]
LOT           = 65          # corrected lot size
BROKERAGE     = 70          # Rs per lot round-trip (entry + exit)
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
    """Next tick after from_idx where LTP differs from current_ltp."""
    for j in range(from_idx+1, min(from_idx+40, len(ticks))):
        if ticks[j][1] != current_ltp:
            return j, ticks[j]
    return None, None

# ── collect trades ─────────────────────────────────────────────────────────────
rows = []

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
        if abs(delta) < prev[1]*JUMP_PCT/100: continue
        if i+1 < len(trading):
            nxt = trading[i+1]
            if 0 < nxt[0]-curr[0] < MAX_GAP_NS:
                nd = nxt[1]-curr[1]
                if nd*delta < 0 and abs(nd) >= 0.5*abs(delta): continue

        for opt in ("CE","PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym: continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after: continue
            if after[1] != before[1]: continue   # not frozen

            if opt == "CE":
                action  = "BUY" if delta > 0 else "SELL"
                entry   = before[3] if delta > 0 else before[2]
            else:
                action  = "SELL" if delta > 0 else "BUY"
                entry   = before[2] if delta > 0 else before[3]

            # find first reprice
            after_idx = next((j for j,t in enumerate(ticks) if t[0]==after[0]), None)
            if after_idx is None: continue
            r1_idx, r1 = next_reprice(ticks, after_idx, after[1])
            if r1 is None: continue

            r1_move  = r1[1] - before[1]
            r1_pnl_pts = r1_move if action == "BUY" else -r1_move
            r1_lag_ms  = (r1[0] - curr[0]) / 1e6
            r1_favour  = r1_pnl_pts > 0

            # if first reprice is favourable, look for second reprice
            if r1_favour:
                r2_idx, r2 = next_reprice(ticks, r1_idx, r1[1])
                if r2 is not None:
                    r2_move     = r2[1] - before[1]
                    r2_pnl_pts  = r2_move if action == "BUY" else -r2_move
                    r2_lag_ms   = (r2[0] - curr[0]) / 1e6
                    exit_pts    = r2_pnl_pts
                    exit_lag_ms = r2_lag_ms
                    exit_note   = "2nd reprice"
                else:
                    exit_pts    = r1_pnl_pts
                    exit_lag_ms = r1_lag_ms
                    exit_note   = "1st reprice (no 2nd found)"
            else:
                exit_pts    = r1_pnl_pts
                exit_lag_ms = r1_lag_ms
                exit_note   = "STOP (adverse 1st reprice)"

            gross_rs  = exit_pts * LOT
            net_rs    = gross_rs - BROKERAGE
            capital   = SELL_MARGIN if action == "SELL" else BUY_CAPITAL

            rows.append({
                "date":        str(d),
                "time":        ist(curr[0], t0),
                "delta":       delta,
                "opt":         opt,
                "action":      action,
                "entry":       entry,
                "bid":         before[2],
                "ask":         before[3],
                "spread":      before[3]-before[2],
                "r1_pnl":      r1_pnl_pts,
                "r1_lag":      r1_lag_ms,
                "r1_favour":   r1_favour,
                "exit_pts":    exit_pts,
                "exit_lag":    exit_lag_ms,
                "exit_note":   exit_note,
                "gross_rs":    gross_rs,
                "net_rs":      net_rs,
                "capital":     capital,
                "roc":         net_rs / capital * 100,
            })

# ── output ─────────────────────────────────────────────────────────────────────
# column layout
cols = [
    ("#",           4),
    ("Date",       11),
    ("Time IST",   14),
    ("NF jump",     8),
    ("Opt",         4),
    ("Act",         5),
    ("Entry",       7),
    ("Sprd",        5),
    ("R1 pts",      8),
    ("R1 lag",      8),
    ("Exit rule",  26),
    ("Exit pts",    9),
    ("Exit lag",    9),
    ("Gross Rs",    9),
    ("Brok Rs",     8),
    ("Net Rs",      9),
    ("Capital",    10),
    ("ROC%",        7),
    ("Result",      7),
]

def hr(char="-"):
    print("  " + char * sum(w+1 for _,w in cols))

def hdr():
    print("  " + "".join(h.rjust(w)+" " for h,w in cols))

hr()
hdr()
hr()

wins = losses = 0
win_net = loss_net = 0.0

for n, r in enumerate(rows, 1):
    res      = "WIN" if r['net_rs'] > 0 else ("LOSS" if r['net_rs'] < 0 else "FLAT")
    if res == "WIN":  wins   += 1; win_net  += r['net_rs']
    if res == "LOSS": losses += 1; loss_net += r['net_rs']

    vals = [
        f"#{n}",
        r['date'],
        r['time'],
        f"{r['delta']:+.1f}pt",
        r['opt'],
        r['action'],
        f"{r['entry']:.2f}",
        f"{r['spread']:.2f}",
        f"{r['r1_pnl']:+.2f}",
        f"{r['r1_lag']:.0f}ms",
        r['exit_note'],
        f"{r['exit_pts']:+.2f}",
        f"{r['exit_lag']:.0f}ms",
        f"{r['gross_rs']:+.0f}",
        f"-{BROKERAGE}",
        f"{r['net_rs']:+.0f}",
        f"{r['capital']:,}",
        f"{r['roc']:+.2f}%",
        res,
    ]
    print("  " + "".join(str(v).rjust(w)+" " for v,(_,w) in zip(vals,cols)))

hr()

# ── summary ────────────────────────────────────────────────────────────────────
total = len(rows)
valid = [r for r in rows if r['net_rs'] != 0]
all_net = [r['net_rs'] for r in rows]
net_total = sum(all_net)

print()
print("  SUMMARY (lot=65, brokerage=70 Rs/lot round-trip)")
print("  " + "="*80)
print(f"  Trades             : {total}  ({sum(1 for r in rows if r['opt']=='CE')} CE / {sum(1 for r in rows if r['opt']=='PE')} PE)")
print(f"  Win / Loss         : {wins}W / {losses}L  ({wins/total*100:.0f}% win rate)")
print(f"  Avg win (net)      : {win_net/wins:+.0f} Rs" if wins else "")
print(f"  Avg loss (net)     : {loss_net/losses:+.0f} Rs" if losses else "")
print(f"  Max win            : {max(r['net_rs'] for r in rows):+,.0f} Rs")
print(f"  Max loss           : {min(r['net_rs'] for r in rows):+,.0f} Rs")
print(f"  Total net P&L      : {net_total:+,.0f} Rs  (3 days, {total} trades)")
print()

# CE vs PE split
ce_rows = [r for r in rows if r['opt']=="CE"]
pe_rows = [r for r in rows if r['opt']=="PE"]
ce_wins = sum(1 for r in ce_rows if r['net_rs'] > 0)
pe_wins = sum(1 for r in pe_rows if r['net_rs'] > 0)
ce_net  = sum(r['net_rs'] for r in ce_rows)
pe_net  = sum(r['net_rs'] for r in pe_rows)
print(f"  CE : {ce_wins}/{len(ce_rows)} wins  net {ce_net:+,.0f} Rs")
print(f"  PE : {pe_wins}/{len(pe_rows)} wins  net {pe_net:+,.0f} Rs")
print()

# BUY vs SELL split
buy_rows  = [r for r in rows if r['action']=="BUY"]
sell_rows = [r for r in rows if r['action']=="SELL"]
buy_wins  = sum(1 for r in buy_rows  if r['net_rs'] > 0)
sell_wins = sum(1 for r in sell_rows if r['net_rs'] > 0)
buy_net   = sum(r['net_rs'] for r in buy_rows)
sell_net  = sum(r['net_rs'] for r in sell_rows)
print(f"  BUY  trades : {buy_wins}/{len(buy_rows)} wins  capital {BUY_CAPITAL:,}/trade   net {buy_net:+,.0f} Rs")
print(f"  SELL trades : {sell_wins}/{len(sell_rows)} wins  capital {SELL_MARGIN:,}/trade  net {sell_net:+,.0f} Rs")
print()

# Brokerage impact
gross_total = sum(r['gross_rs'] for r in rows)
total_brok  = BROKERAGE * total
print(f"  Gross P&L (before brok) : {gross_total:+,.0f} Rs")
print(f"  Total brokerage         : -{total_brok:,} Rs  ({total} trades x {BROKERAGE})")
print(f"  Net P&L                 : {net_total:+,.0f} Rs")
print()

# Per-day
from itertools import groupby
print("  Per-day:")
for day, grp in groupby(rows, key=lambda r: r['date']):
    grp = list(grp)
    dw  = sum(1 for r in grp if r['net_rs'] > 0)
    dl  = sum(1 for r in grp if r['net_rs'] < 0)
    dp  = sum(r['net_rs'] for r in grp)
    db  = BROKERAGE * len(grp)
    dg  = sum(r['gross_rs'] for r in grp)
    print(f"    {day}  {len(grp):2d} trades  {dw}W/{dl}L  "
          f"gross {dg:+,.0f}  brok -{db}  net {dp:+,.0f} Rs")

print()
# Exit rule comparison: what would 1st-reprice-only have given?
r1_total = sum(
    (r['r1_pnl'] * LOT - BROKERAGE) for r in rows
)
hold_total = net_total
print(f"  Exit at 1st reprice only : {r1_total:+,.0f} Rs net")
print(f"  Hold to 2nd reprice      : {hold_total:+,.0f} Rs net  (delta: {hold_total-r1_total:+,.0f} Rs)")
print()
print(f"  Break-even trades/month  : need > {BROKERAGE} Rs net per trade to cover brok.")
print(f"  At current avg win {win_net/wins:.0f} Rs: break-even at any positive trade." if wins else "")
