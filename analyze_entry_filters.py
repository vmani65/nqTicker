"""
Entry filter testing: find pre-entry signals that predict r1 >= 2 pts.
Candidates: NIFTY direction (DN vs UP), time of day, option spread at entry.
Exit rule: smart exit C (hold to r2 if r1 >= 1.5 pt, else exit at r1, stop on adverse r1).
Lot=65, brokerage=70 Rs/trade.
"""

import csv, math, os
from collections import defaultdict
from datetime import date, timedelta
from itertools import groupby

DATA_DIR      = r"C:\Users\autotrading\Documents\nqTicker"
MAX_GAP_NS    = 2_000_000_000
MAX_LTP_DELTA = 200.0
EPOCH         = date(1970, 1, 1)
CYCLES        = [20573, 20578, 20579]
LOT           = 65
BROKERAGE     = 70
SELL_MARGIN   = 210_000
BUY_CAPITAL   = 18_000
JUMP_PCT      = 0.06
R1_HOLD_MIN   = 1.5   # hold to r2 only if r1 >= this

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

def ist_parts(ts, t0):
    ms = (ts - t0) // 1_000_000
    total_sec = 9*3600 + 15*60 + ms//1000
    return total_sec//3600, (total_sec%3600)//60, total_sec%60, ms%1000

def ist_str(h,m,s,ms): return f"{h:02d}:{m:02d}:{s:02d}.{ms:03d}"

def next_reprice(ticks, from_idx, current_ltp):
    for j in range(from_idx+1, min(from_idx+40, len(ticks))):
        if ticks[j][1] != current_ltp:
            return j, ticks[j]
    return None, None

# ── build master event list ────────────────────────────────────────────────────
events = []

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

        pct = abs(delta)/prev[1]*100
        h, m, s, ms = ist_parts(curr[0], t0)
        ist_minutes = h*60 + m   # minutes since midnight

        for opt in ("CE","PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym: continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after: continue
            if after[1] != before[1]: continue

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

            r1_move = r1[1]-before[1]
            r1_pnl  = r1_move if action=="BUY" else -r1_move
            r1_lag  = (r1[0]-curr[0])/1e6

            r2_idx, r2 = next_reprice(ticks, r1_idx, r1[1]) if r1_idx else (None, None)
            r2_pnl  = ((r2[1]-before[1]) if action=="BUY" else -(r2[1]-before[1])) if r2 else None

            spread = before[3]-before[2]
            direction = "DN" if delta < 0 else "UP"

            events.append({
                "date":      str(d),
                "time":      ist_str(h,m,s,ms),
                "ist_min":   ist_minutes,
                "delta":     delta,
                "pct":       pct,
                "direction": direction,
                "opt":       opt,
                "action":    action,
                "entry":     entry,
                "spread":    spread,
                "r1_pnl":   r1_pnl,
                "r1_lag":   r1_lag,
                "r2_pnl":   r2_pnl,
                "capital":  SELL_MARGIN if action=="SELL" else BUY_CAPITAL,
                "large_r1": abs(r1_pnl) >= 2.0 and r1_pnl > 0,
            })

# ── diagnostic: what predicts large r1? ───────────────────────────────────────
print("=" * 90)
print("DIAGNOSTIC: what separates large r1 (>=2pt) from small r1 events?")
print("=" * 90)
print()
print(f"  {'#':<3} {'Date':<11} {'Time IST':<14} {'Dir':<4} {'Opt':<4} {'NF%':<7} "
      f"{'Sprd':<6} {'IST hr':<7} {'r1 pts':<9} {'r1>=2?':<8} {'Net Rs if taken'}")
print("  " + "-"*90)

for n, e in enumerate(events, 1):
    flag = "<<< BIG" if e['large_r1'] else ""
    # compute net if taken under scenario C
    r1 = e['r1_pnl']
    r2 = e['r2_pnl']
    if r1 <= 0:
        exit_pts = r1; rule = "stop"
    elif r1 < R1_HOLD_MIN:
        exit_pts = r1; rule = "r1"
    else:
        exit_pts = r2 if r2 is not None else r1; rule = "r2"
    net = exit_pts * LOT - BROKERAGE
    h = e['ist_min']//60; m2 = e['ist_min']%60
    print(f"  {n:<3} {e['date']:<11} {e['time']:<14} {e['direction']:<4} {e['opt']:<4} "
          f"{e['pct']:.3f}% {e['spread']:<6.2f} {h:02d}:{m2:02d}     "
          f"{e['r1_pnl']:>+7.2f}   {'YES' if e['large_r1'] else 'no':<8} {net:>+6.0f} Rs  {flag}")

# ── signal quality analysis ────────────────────────────────────────────────────
large = [e for e in events if e['large_r1']]
small = [e for e in events if not e['large_r1']]
print()
print(f"  Large r1 (>=2pt, favourable): {len(large)} events")
print(f"  Small/adverse r1            : {len(small)} events")
print()
print("  Breakdown of large-r1 events:")
for e in large:
    h = e['ist_min']//60; m2 = e['ist_min']%60
    print(f"    {e['date']} {h:02d}:{m2:02d} IST  {e['direction']} {e['pct']:.3f}%  "
          f"{e['opt']} sprd={e['spread']:.2f}  r1={e['r1_pnl']:+.2f}")

def stat(name, subset):
    n = len(subset)
    large_n = sum(1 for e in subset if e['large_r1'])
    pct = large_n/n*100 if n else 0
    return f"{name:<38}: {large_n}/{n} large r1  ({pct:.0f}%)"

print()
print("  Hit rate by filter:")
print(f"  {stat('All events', events)}")
print(f"  {stat('DN moves only', [e for e in events if e['direction']=='DN'])}")
print(f"  {stat('UP moves only', [e for e in events if e['direction']=='UP'])}")
print(f"  {stat('After 14:00 IST', [e for e in events if e['ist_min']>=840])}")
print(f"  {stat('After 14:30 IST', [e for e in events if e['ist_min']>=870])}")
print(f"  {stat('Before 14:00 IST', [e for e in events if e['ist_min']<840])}")
print(f"  {stat('Spread <= 0.40', [e for e in events if e['spread']<=0.40])}")
print(f"  {stat('Spread <= 0.50', [e for e in events if e['spread']<=0.50])}")
print(f"  {stat('NF jump >= 0.07%', [e for e in events if e['pct']>=0.07])}")
print(f"  {stat('NF jump >= 0.08%', [e for e in events if e['pct']>=0.08])}")
print(f"  {stat('DN + after 14:00', [e for e in events if e['direction']=='DN' and e['ist_min']>=840])}")
print(f"  {stat('DN + after 14:30', [e for e in events if e['direction']=='DN' and e['ist_min']>=870])}")
print(f"  {stat('DN + sprd<=0.50', [e for e in events if e['direction']=='DN' and e['spread']<=0.50])}")
print(f"  {stat('DN + after14:00 + sprd<=0.50', [e for e in events if e['direction']=='DN' and e['ist_min']>=840 and e['spread']<=0.50])}")
print(f"  {stat('DN + after14:30 + sprd<=0.50', [e for e in events if e['direction']=='DN' and e['ist_min']>=870 and e['spread']<=0.50])}")

# ── scenario engine ────────────────────────────────────────────────────────────
def run(label, filtered_events, r1_hold_min=R1_HOLD_MIN):
    trades = []
    for e in filtered_events:
        r1 = e['r1_pnl']
        r2 = e['r2_pnl']
        if r1 <= 0:
            exit_pts = r1; rule = "STOP"
        elif r1 < r1_hold_min:
            exit_pts = r1; rule = "r1"
        else:
            exit_pts = r2 if r2 is not None else r1; rule = "r2"
        gross = exit_pts * LOT
        net   = gross - BROKERAGE
        trades.append({**e, "exit_pts": exit_pts, "rule": rule, "gross": gross, "net": net})
    return label, trades

def summarise(label, trades, print_trades_flag=True):
    n = len(trades)
    if n == 0:
        print(f"\n  {label}: 0 trades")
        return
    wins   = [t for t in trades if t['net']>0]
    losses = [t for t in trades if t['net']<0]
    gross  = sum(t['gross'] for t in trades)
    brok   = BROKERAGE*n
    net    = sum(t['net'] for t in trades)
    aw     = sum(t['net'] for t in wins)/len(wins) if wins else 0
    al     = sum(t['net'] for t in losses)/len(losses) if losses else 0
    ce_w   = sum(1 for t in trades if t['opt']=="CE" and t['net']>0)
    pe_w   = sum(1 for t in trades if t['opt']=="PE" and t['net']>0)
    ce_n   = sum(1 for t in trades if t['opt']=="CE")
    pe_n   = sum(1 for t in trades if t['opt']=="PE")

    print()
    print(f"  {'='*80}")
    print(f"  {label}")
    print(f"  {'='*80}")
    if print_trades_flag:
        cols = [("#",3),("Date",11),("Time",14),("Dir",4),("Opt",4),("Act",5),
                ("Entry",7),("Sprd",5),("r1",7),("Exit",5),("Exit pts",9),
                ("Gross",8),("Net Rs",8),("Result",6)]
        print("  " + "".join(h.rjust(w)+" " for h,w in cols))
        print("  " + "-"*sum(w+1 for _,w in cols))
        for i,t in enumerate(trades,1):
            res = "WIN" if t['net']>0 else "LOSS"
            vals=[f"#{i}",t['date'],t['time'],t['direction'],t['opt'],t['action'],
                  f"{t['entry']:.2f}",f"{t['spread']:.2f}",f"{t['r1_pnl']:+.2f}",
                  t['rule'],f"{t['exit_pts']:+.2f}",f"{t['gross']:+.0f}",f"{t['net']:+.0f}",res]
            print("  "+"".join(str(v).rjust(w)+" " for v,(_,w) in zip(vals,cols)))
        print("  " + "-"*sum(w+1 for _,w in cols))

    print(f"  Trades: {n}  CE {ce_n} PE {pe_n}  |  "
          f"{len(wins)}W/{len(losses)}L  ({len(wins)/n*100:.0f}%)")
    print(f"  CE {ce_w}/{ce_n} wins   PE {pe_w}/{pe_n} wins")
    print(f"  Avg win: {aw:+.0f} Rs   Avg loss: {al:+.0f} Rs")
    print(f"  Gross: {gross:+,.0f}  Brok: -{brok:,}  Net: {net:+,.0f} Rs   Net/trade: {net/n:+.0f} Rs")
    for day, grp in groupby(trades, key=lambda t: t['date']):
        grp = list(grp)
        dp = sum(t['net'] for t in grp)
        dw = sum(1 for t in grp if t['net']>0)
        dl = sum(1 for t in grp if t['net']<0)
        print(f"    {day}: {len(grp)} trades {dw}W/{dl}L  net {dp:+,.0f} Rs")
    return net, n, len(wins)/n*100

# ── run all filter combos ──────────────────────────────────────────────────────
filters = [
    ("F0  No filter (baseline C)",
        events),
    ("F1  DN moves only",
        [e for e in events if e['direction']=='DN']),
    ("F2  After 14:00 IST",
        [e for e in events if e['ist_min']>=840]),
    ("F3  After 14:30 IST",
        [e for e in events if e['ist_min']>=870]),
    ("F4  Spread <= 0.50",
        [e for e in events if e['spread']<=0.50]),
    ("F5  DN + after 14:00",
        [e for e in events if e['direction']=='DN' and e['ist_min']>=840]),
    ("F6  DN + after 14:30",
        [e for e in events if e['direction']=='DN' and e['ist_min']>=870]),
    ("F7  DN + spread <= 0.50",
        [e for e in events if e['direction']=='DN' and e['spread']<=0.50]),
    ("F8  DN + after 14:00 + spread <= 0.50",
        [e for e in events if e['direction']=='DN' and e['ist_min']>=840 and e['spread']<=0.50]),
    ("F9  DN + after 14:30 + spread <= 0.50",
        [e for e in events if e['direction']=='DN' and e['ist_min']>=870 and e['spread']<=0.50]),
]

results = []
for label, subset in filters:
    _, trades = run(label, subset)
    ret = summarise(label, trades, print_trades_flag=(label in [
        "F0  No filter (baseline C)",
        "F6  DN + after 14:30",
        "F9  DN + after 14:30 + spread <= 0.50",
    ]))
    if ret:
        results.append((label, *ret))

# ── comparison table ───────────────────────────────────────────────────────────
print()
print()
print("  " + "="*80)
print("  FILTER COMPARISON SUMMARY")
print("  " + "="*80)
print(f"  {'Filter':<42} {'Trades':>7} {'Win%':>6} {'Net Rs':>9} {'Net/trade':>10} {'Large r1 hit%':>14}")
print("  " + "-"*90)
for label, subset in filters:
    _, trades = run(label, subset)
    if not trades:
        print(f"  {label:<42} {'0':>7} {'--':>6} {'--':>9} {'--':>10} {'--':>14}")
        continue
    n   = len(trades)
    w   = sum(1 for t in trades if t['net']>0)
    nt  = sum(t['net'] for t in trades)
    lg  = sum(1 for t in trades if t['large_r1'])
    print(f"  {label:<42} {n:>7} {w/n*100:>5.0f}% {nt:>+9,.0f} {nt/n:>+10.0f} {lg:>5}/{n:<2} = {lg/n*100:>4.0f}%")

print()
print(f"  Break-even: {BROKERAGE} Rs gross per trade = {BROKERAGE/LOT:.2f} pts option move")
print(f"  Lot={LOT}, Brok={BROKERAGE} Rs/trade")
