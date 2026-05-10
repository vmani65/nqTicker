"""
Trade capital breakdown: NIFTY jump edge, Apr 30 / May 5 / May 6.
Capital: SELL option = 210,000 Rs margin. BUY option = actual premium (entry * 75).
Stop: exit immediately on adverse first-tick reprice.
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
LOT           = 75
SELL_MARGIN   = 210_000
BUY_CAPITAL   = 18_000   # user-specified fixed capital for long option

def parse_maps(by_sym):
    ce, pe = {}, {}
    for sym in by_sym:
        for sfx, d in (("CE", ce), ("PE", pe)):
            if sym.endswith(sfx):
                core = sym[:-len(sfx)]
                if len(core) >= 5 and core[-5:].isdigit():
                    d[int(core[-5:])] = sym
    return ce, pe

def atm(ltp, ce, pe, opt):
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
    total_sec = 9*3600 + 15*60 + ms // 1000
    ms_part   = ms % 1000
    h = total_sec // 3600
    m = (total_sec % 3600) // 60
    s = total_sec % 60
    return f"{h:02d}:{m:02d}:{s:02d}.{ms_part:03d}"

# ── collect trades ─────────────────────────────────────────────────────────────
rows = []

for cycle in CYCLES:
    d = EPOCH + timedelta(days=cycle)
    by_sym = load(cycle)
    nifty_all = by_sym.get("NIFTY-1", [])
    if not nifty_all: continue

    # longest JVM session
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
            sym = atm(curr[1], ce_map, pe_map, opt)
            if not sym: continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after: continue
            if after[1] != before[1]: continue   # not frozen

            lag_ms = (after[0] - curr[0]) / 1e6

            # trade direction
            if opt == "CE":
                action  = "BUY"  if delta > 0 else "SELL"
                entry   = before[3] if delta > 0 else before[2]
            else:
                action  = "SELL" if delta > 0 else "BUY"
                entry   = before[2] if delta > 0 else before[3]

            # find first reprice tick
            after_idx = next((j for j,t in enumerate(ticks) if t[0]==after[0]), None)
            reprice = None
            if after_idx is not None:
                for j in range(after_idx+1, min(after_idx+20, len(ticks))):
                    if ticks[j][1] != after[1]:
                        reprice = ticks[j]; break

            if reprice is None:
                actual_pts = None
            else:
                move = reprice[1] - before[1]
                actual_pts = move if action == "BUY" else -move
                reprice_lag = (reprice[0] - curr[0]) / 1e6

            capital = SELL_MARGIN if action == "SELL" else BUY_CAPITAL
            actual_rs = actual_pts * LOT if actual_pts is not None else None

            rows.append({
                "date":     str(d),
                "time":     ist(curr[0], t0),
                "nf_prev":  prev[1],
                "nf_curr":  curr[1],
                "delta":    delta,
                "opt":      opt,
                "sym":      sym,
                "action":   action,
                "entry":    entry,
                "bid":      before[2],
                "ask":      before[3],
                "spread":   before[3]-before[2],
                "lag_ms":   lag_ms,
                "reprice_lag": reprice_lag if reprice else None,
                "actual_pts": actual_pts,
                "actual_rs":  actual_rs,
                "capital":    capital,
                "roc":        actual_rs/capital*100 if actual_rs is not None else None,
            })

# ── print table ────────────────────────────────────────────────────────────────
H = ("  #", "Date", "Time (IST)", "NIFTY", "NF jump", "Opt", "Act",
     "CE/PE price", "Bid", "Ask", "Sprd", "Capital", "Frozen lag", "Reprice lag",
     "P&L (Rs)", "ROC%", "Result")
# widths
W = (4, 11, 14, 9, 9, 4, 5, 12, 9, 9, 5, 10, 11, 12, 10, 7, 6)

def hr(): print("  " + "-"*137)

def hdr():
    line = ""
    for h,w in zip(H,W): line += h.rjust(w) + " "
    print(line)

hr()
hdr()
hr()

total_capital = 0
total_pnl     = 0
wins = losses  = 0
win_rs = loss_rs = 0.0

for n, r in enumerate(rows, 1):
    nf_str  = f"{r['nf_prev']:.2f}->{r['nf_curr']:.2f}"
    dlt_str = f"{r['delta']:+.1f}pt"
    cap_str = f"{r['capital']:,}"
    frz_str = f"{r['lag_ms']:.0f}ms"
    rep_str = f"{r['reprice_lag']:.0f}ms" if r['reprice_lag'] else "--"
    pnl_str = f"{r['actual_rs']:+,.0f}" if r['actual_rs'] is not None else "--"
    roc_str = f"{r['roc']:+.2f}%" if r['roc'] is not None else "--"

    if r['actual_rs'] is None:
        res = "N/A"
    elif r['actual_rs'] > 0:
        res = "WIN"; wins += 1; win_rs += r['actual_rs']
    elif r['actual_rs'] < 0:
        res = "LOSS"; losses += 1; loss_rs += r['actual_rs']
    else:
        res = "FLAT"

    vals = (f"#{n}", r['date'], r['time'], nf_str, dlt_str,
            r['opt'], r['action'], f"{r['entry']:.2f}",
            f"{r['bid']:.2f}", f"{r['ask']:.2f}", f"{r['spread']:.2f}",
            cap_str, frz_str, rep_str, pnl_str, roc_str, res)

    line = ""
    for v,w in zip(vals,W): line += str(v).rjust(w) + " "
    print(line)

    if r['actual_rs'] is not None:
        total_capital = max(total_capital, r['capital'])   # not summed — trades are sequential
        total_pnl    += r['actual_rs']

hr()

# ── summary ────────────────────────────────────────────────────────────────────
print()
print("  SUMMARY")
print("  " + "="*80)

ce_rows = [r for r in rows if r['opt']=="CE"]
pe_rows = [r for r in rows if r['opt']=="PE"]
buy_rows  = [r for r in rows if r['action']=="BUY"]
sell_rows = [r for r in rows if r['action']=="SELL"]

valid = [r for r in rows if r['actual_rs'] is not None]
wins_ce   = sum(1 for r in ce_rows if r.get('actual_rs',0) and r['actual_rs']>0)
wins_pe   = sum(1 for r in pe_rows if r.get('actual_rs',0) and r['actual_rs']>0)

print(f"  Trades             : {len(rows)}  ({len(ce_rows)} CE, {len(pe_rows)} PE)")
print(f"  Buy / Sell         : {len(buy_rows)} BUY  /  {len(sell_rows)} SELL")
print(f"  Win / Loss         : {wins}W  /  {losses}L  ({wins/(wins+losses)*100:.0f}% win rate)")
print(f"  CE wins            : {wins_ce}/{len(ce_rows)}")
print(f"  PE wins            : {wins_pe}/{len(pe_rows)}")
print()

sell_valid = [r for r in sell_rows if r['actual_rs'] is not None]
buy_valid  = [r for r in buy_rows  if r['actual_rs'] is not None]
sell_pnl   = sum(r['actual_rs'] for r in sell_valid)
buy_pnl    = sum(r['actual_rs'] for r in buy_valid)
print(f"  SELL trades P&L    : {sell_pnl:+,.0f} Rs  (capital/trade: {SELL_MARGIN:,} Rs)")
print(f"  BUY  trades P&L    : {buy_pnl:+,.0f} Rs  (capital/trade: {BUY_CAPITAL:,} Rs)")
print(f"  Total P&L (3 days) : {total_pnl:+,.0f} Rs")
print()

# worst-case stop loss per trade
losses_only = [r for r in rows if r['actual_rs'] is not None and r['actual_rs'] < 0]
if losses_only:
    max_loss = min(r['actual_rs'] for r in losses_only)
    print(f"  Max single loss    : {max_loss:,.0f} Rs  (stop on first adverse reprice tick)")
    print(f"  Avg loss per loser : {sum(r['actual_rs'] for r in losses_only)/len(losses_only):,.0f} Rs")

wins_only = [r for r in rows if r['actual_rs'] is not None and r['actual_rs'] > 0]
if wins_only:
    print(f"  Max single win     : {max(r['actual_rs'] for r in wins_only):+,.0f} Rs")
    print(f"  Avg win per winner : {sum(r['actual_rs'] for r in wins_only)/len(wins_only):+,.0f} Rs")

print()
print("  Capital efficiency (if you ran only one position at a time):")
print(f"    BUY  side: {BUY_CAPITAL:,} Rs deployed  ->  {buy_pnl:+,.0f} Rs over 3 days")
print(f"    SELL side: {SELL_MARGIN:,} Rs deployed  ->  {sell_pnl:+,.0f} Rs over 3 days")
print()

# per-day breakdown
from itertools import groupby
print("  Per-day P&L:")
for day, grp in groupby(rows, key=lambda r: r['date']):
    grp = list(grp)
    day_pnl = sum(r['actual_rs'] for r in grp if r['actual_rs'] is not None)
    day_w   = sum(1 for r in grp if r.get('actual_rs') and r['actual_rs'] > 0)
    day_l   = sum(1 for r in grp if r.get('actual_rs') and r['actual_rs'] < 0)
    print(f"    {day}  :  {len(grp):2d} trades  {day_w}W/{day_l}L  P&L = {day_pnl:+,.0f} Rs")
