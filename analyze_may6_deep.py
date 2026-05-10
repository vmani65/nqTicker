"""
Deep-dive into May 6 (cycle 20579).
1. NIFTY price action after 14:30 IST
2. Every qualifying jump with pre/post context
3. Tick-by-tick around each trade (entry frozen window, r1, r2)
4. Option spread and liquidity at entry
5. NIFTY trend check: sustained vs whipsaw
"""

import csv, os
from collections import defaultdict
from datetime import date, timedelta

DATA_DIR   = r"C:\Users\autotrading\Documents\nqTicker"
CYCLE      = 20579
MAX_GAP_NS = 2_000_000_000
JUMP_PCT   = 0.06
IST_CUTOFF = 14*60 + 30
R1_HOLD    = 1.5
LOT        = 65
BROKERAGE  = 70
EPOCH      = date(1970, 1, 1)

d = EPOCH + timedelta(days=CYCLE)

def load():
    by_sym = defaultdict(list)
    with open(os.path.join(DATA_DIR, f"day_ticks_{CYCLE}.csv"),
              newline="", encoding="latin-1") as f:
        for row in csv.DictReader(f):
            ts_raw = row.get("ts_nanos","").strip()
            if not ts_raw.isdigit(): continue
            try:
                by_sym[row["sym"]].append(
                    (int(ts_raw), float(row["ltp"]),
                     float(row["bid"]), float(row["ask"])))
            except ValueError: continue
    for s in by_sym: by_sym[s].sort()
    return by_sym

def parse_maps(by_sym):
    ce, pe = {}, {}
    for sym in by_sym:
        for sfx, d in (("CE", ce), ("PE", pe)):
            if sym.endswith(sfx):
                core = sym[:-len(sfx)]
                if len(core) >= 5 and core[-5:].isdigit():
                    d[int(core[-5:])] = sym
    return ce, pe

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

def next_reprice(ticks, from_idx, ltp, window=60):
    for j in range(from_idx+1, min(from_idx+window, len(ticks))):
        if ticks[j][1] != ltp: return j, ticks[j]
    return None, None

def ist(ts, t0, show_ms=True):
    ms = (ts - t0) // 1_000_000
    total = 9*3600 + 15*60 + ms//1000
    if show_ms:
        return f"{total//3600:02d}:{(total%3600)//60:02d}:{total%60:02d}.{ms%1000:03d}"
    return f"{total//3600:02d}:{(total%3600)//60:02d}:{total%60:02d}"

def ist_min(ts, t0):
    ms = (ts - t0) // 1_000_000
    return (9*3600 + 15*60 + ms//1000) // 60

by_sym = load()
nifty_all = by_sym["NIFTY-1"]

sessions, cur = [], [nifty_all[0]]
for i in range(1, len(nifty_all)):
    g = nifty_all[i][0] - nifty_all[i-1][0]
    if g < 0 or g > MAX_GAP_NS: sessions.append(cur); cur = [nifty_all[i]]
    else: cur.append(nifty_all[i])
sessions.append(cur)
trading = max(sessions, key=len)
t0 = trading[0][0]
ce_map, pe_map = parse_maps(by_sym)

print(f"\n{'='*100}")
print(f"  MAY 6 DEEP-DIVE  (cycle {CYCLE}, {d})")
print(f"  NIFTY-1 ticks in longest session: {len(trading):,}")
print(f"  Session start (IST): {ist(trading[0][0], t0)}")
print(f"  Session end   (IST): {ist(trading[-1][0], t0)}")
print(f"  NIFTY open : {trading[0][1]:.2f}   close: {trading[-1][1]:.2f}   "
      f"range: {min(t[1] for t in trading):.2f} - {max(t[1] for t in trading):.2f}")

# ── SECTION 1: NIFTY prices after 14:30 (every LTP change) ─────────────────────
print(f"\n  {'='*90}")
print(f"  SECTION 1: NIFTY-1 every price change after 14:30 IST")
print(f"  {'='*90}")
print(f"  {'Time':14s}  {'LTP':>9}  {'Delta':>8}  {'Pct%':>7}  {'Gap ms':>8}  {'Note'}")
print(f"  {'-'*75}")

after1430 = [(i,t) for i,t in enumerate(trading) if ist_min(t[0], t0) >= IST_CUTOFF]
prev_ltp = None
prev_ts  = None
jump_times = []

for i, (idx, tick) in enumerate(after1430):
    ts, ltp = tick[0], tick[1]
    if prev_ltp is None or ltp != prev_ltp:
        delta = ltp - prev_ltp if prev_ltp else 0
        pct   = abs(delta)/prev_ltp*100 if prev_ltp else 0
        gap   = (ts - prev_ts)/1e6 if prev_ts else 0

        note = ""
        if prev_ltp and abs(delta) >= prev_ltp * JUMP_PCT/100:
            note = "<<< JUMP"
            jump_times.append(ts)
        if prev_ltp and abs(delta) > 5:
            note = f"<<< LARGE ({delta:+.1f})"

        print(f"  {ist(ts, t0):14s}  {ltp:>9.2f}  {delta:>+8.2f}  {pct:>6.3f}%  {gap:>8.0f}ms  {note}")
        prev_ltp = ltp
        prev_ts  = ts

# ── SECTION 2: every qualifying jump with context ───────────────────────────────
print(f"\n  {'='*90}")
print(f"  SECTION 2: All qualifying DN jumps after 14:30 — detail + context")
print(f"  {'='*90}")

jumps_found = []
for i in range(1, len(trading)):
    prev, curr = trading[i-1], trading[i]
    g = curr[0]-prev[0]
    if g < 0 or g > MAX_GAP_NS: continue
    delta = curr[1]-prev[1]
    if delta == 0 or abs(delta) > 200: continue
    if abs(delta) < prev[1]*JUMP_PCT/100: continue
    if delta >= 0: continue
    if ist_min(curr[0], t0) < IST_CUTOFF: continue
    # oscillation filter
    if i+1 < len(trading):
        nxt = trading[i+1]
        if 0 < nxt[0]-curr[0] < MAX_GAP_NS:
            nd = nxt[1]-curr[1]
            if nd*delta < 0 and abs(nd) >= 0.5*abs(delta): continue
    jumps_found.append((i, prev, curr))

for jnum, (i, prev, curr) in enumerate(jumps_found, 1):
    ts = curr[0]
    delta = curr[1]-prev[1]
    pct   = abs(delta)/prev[1]*100

    print(f"\n  --- Jump {jnum} @ {ist(ts, t0)}  NIFTY {prev[1]:.2f} -> {curr[1]:.2f}  "
          f"({delta:+.2f} pts, {pct:.3f}%) ---")

    # 5 prior NIFTY moves for context
    print(f"  Context (5 prior price changes):")
    seen = []
    j = i-1
    while j >= 0 and len(seen) < 5:
        if trading[j][1] != (trading[j+1][1] if j+1 < len(trading) else None):
            seen.append(trading[j])
        j -= 1
    for t in reversed(seen):
        d2 = t[1] - seen[0][1] if seen else 0
        print(f"    {ist(t[0], t0):14s}  {t[1]:.2f}")

    # 3 next NIFTY moves
    print(f"  Context (3 next price changes):")
    seen2 = []
    j = i+1
    while j < len(trading) and len(seen2) < 3:
        if trading[j][1] != trading[j-1][1]:
            seen2.append(trading[j])
        j += 1
    for t in seen2:
        d2 = t[1]-curr[1]
        print(f"    {ist(t[0], t0):14s}  {t[1]:.2f}  ({d2:+.2f} from jump)")

    # option detail
    for opt in ("CE","PE"):
        sym = None
        strike = round(curr[1]/50)*50
        m = ce_map if opt=="CE" else pe_map
        if not m: continue
        sym = m[min(m, key=lambda k: abs(k-strike))]
        ticks = by_sym.get(sym,[])
        before = find_before(ticks, prev[0])
        after  = find_after(ticks, curr[0])
        if not before or not after: continue
        frozen = after[1] == before[1]

        action = "SELL" if opt=="CE" else "BUY"
        entry  = before[2] if opt=="CE" else before[3]

        if not frozen:
            print(f"  {opt} {sym:20s}  NOT FROZEN (before={before[1]:.2f} after={after[1]:.2f})  SKIP")
            continue

        after_idx = next((k for k,t in enumerate(ticks) if t[0]==after[0]), None)
        if after_idx is None: continue

        r1_idx, r1 = next_reprice(ticks, after_idx, after[1])
        r2_idx, r2 = (next_reprice(ticks, r1_idx, r1[1]) if r1_idx else (None,None))

        r1_pnl = ((r1[1]-before[1]) if action=="BUY" else -(r1[1]-before[1])) if r1 else None
        r2_pnl = ((r2[1]-before[1]) if action=="BUY" else -(r2[1]-before[1])) if r2 else None
        r1_lag = (r1[0]-ts)/1e6 if r1 else None
        r2_lag = (r2[0]-ts)/1e6 if r2 else None

        # smart exit
        if r1_pnl is None:
            exit_pts = None; exit_rule = "no r1"
        elif r1_pnl <= 0:
            exit_pts = r1_pnl; exit_rule = "STOP"
        elif r1_pnl < R1_HOLD:
            exit_pts = r1_pnl; exit_rule = "Exit r1"
        else:
            exit_pts = r2_pnl if r2_pnl is not None else r1_pnl
            exit_rule = "Hold r2" if r2_pnl else "Hold r1(no r2)"

        net = (exit_pts*LOT - BROKERAGE) if exit_pts else None

        spread = before[3]-before[2]
        print(f"  {opt} {sym:20s}  {action:4s}  entry={entry:.2f}  spread={spread:.2f}  "
              f"frozen_lag={(after[0]-ts)/1e6:.0f}ms")
        print(f"    before  @ {ist(before[0],t0)}  ltp={before[1]:.2f}  bid={before[2]:.2f}  ask={before[3]:.2f}")
        print(f"    after   @ {ist(after[0],t0)}   ltp={after[1]:.2f}  (still frozen)")
        if r1:
            print(f"    r1      @ {ist(r1[0],t0)}   ltp={r1[1]:.2f}  move={r1_pnl:+.2f}pt  lag={r1_lag:.0f}ms")
        if r2:
            print(f"    r2      @ {ist(r2[0],t0)}   ltp={r2[1]:.2f}  move={r2_pnl:+.2f}pt  lag={r2_lag:.0f}ms")

        tag = "WIN" if (net and net>0) else ("LOSS" if (net and net<0) else "FLAT")
        if exit_pts is not None:
            print(f"    EXIT: {exit_rule:18s}  exit_pts={exit_pts:+.2f}  gross={exit_pts*LOT:+.0f}  net={net:+.0f}  [{tag}]")

# ── SECTION 3: tick stream around trade #19 (15:07:56) ─────────────────────────
print(f"\n  {'='*90}")
print(f"  SECTION 3: Tick-by-tick deep-dive — the 15:07:56 big trade")
print(f"  {'='*90}")

# find the 15:07:56 jump
target_trades = [(i, prev, curr) for i, prev, curr in jumps_found
                 if abs(curr[0]//1_000_000 - (prev[0]//1_000_000)) < 5000
                 and ist(curr[0], t0).startswith("15:0")]

if target_trades:
    i, prev_nf, curr_nf = target_trades[-1]
    ts = curr_nf[0]
    print(f"\n  NIFTY jump: {ist(ts, t0)}  {prev_nf[1]:.2f} -> {curr_nf[1]:.2f}  ({curr_nf[1]-prev_nf[1]:+.2f})")
    print()

    for opt in ("CE","PE"):
        strike = round(curr_nf[1]/50)*50
        m = ce_map if opt=="CE" else pe_map
        sym = m[min(m, key=lambda k: abs(k-strike))]
        ticks = by_sym.get(sym,[])
        before = find_before(ticks, prev_nf[0])
        after  = find_after(ticks, curr_nf[0])
        if not before or not after: continue

        after_idx = next((k for k,t in enumerate(ticks) if t[0]==after[0]), None)
        if after_idx is None: continue

        # show 3 ticks before entry, then 15 ticks after
        start = max(0, after_idx-3)
        end   = min(len(ticks), after_idx+20)

        print(f"  {opt} {sym} — 23 ticks around the trade:")
        print(f"  {'Time':14s}  {'LTP':>8}  {'Bid':>8}  {'Ask':>8}  {'Note'}")
        print(f"  {'-'*60}")
        for k in range(start, end):
            t = ticks[k]
            tag = ""
            if k == after_idx: tag = "<< ENTRY (frozen)"
            elif k == after_idx-1: tag = "<< last tick before jump"
            print(f"  {ist(t[0],t0):14s}  {t[1]:>8.2f}  {t[2]:>8.2f}  {t[3]:>8.2f}  {tag}")
        print()

# ── SECTION 4: option spread comparison across all trade events ─────────────────
print(f"\n  {'='*90}")
print(f"  SECTION 4: Win vs Loss — what differs?")
print(f"  {'='*90}")
print(f"  {'Jump time':14s}  {'Opt':3s}  {'Spread':>7}  {'R1':>7}  {'R2':>7}  {'r1/entry%':>9}  {'Outcome':20s}  {'Net':>8}")
print(f"  {'-'*85}")

for jnum, (i, prev, curr) in enumerate(jumps_found, 1):
    ts = curr[0]
    delta = curr[1]-prev[1]
    pct   = abs(delta)/prev[1]*100
    for opt in ("CE","PE"):
        strike = round(curr[1]/50)*50
        m = ce_map if opt=="CE" else pe_map
        sym = m.get(min(m, key=lambda k: abs(k-strike))) if m else None
        if not sym: continue
        ticks = by_sym.get(sym,[])
        before = find_before(ticks, prev[0])
        after  = find_after(ticks, curr[0])
        if not before or not after or after[1] != before[1]: continue

        action = "SELL" if opt=="CE" else "BUY"
        entry  = before[2] if opt=="CE" else before[3]
        spread = before[3]-before[2]

        after_idx = next((k for k,t in enumerate(ticks) if t[0]==after[0]), None)
        if after_idx is None: continue

        r1_idx, r1 = next_reprice(ticks, after_idx, after[1])
        r2_idx, r2 = (next_reprice(ticks, r1_idx, r1[1]) if r1_idx else (None,None))

        r1_pnl = ((r1[1]-before[1]) if action=="BUY" else -(r1[1]-before[1])) if r1 else None
        r2_pnl = ((r2[1]-before[1]) if action=="BUY" else -(r2[1]-before[1])) if r2 else None

        if r1_pnl is None: continue
        if r1_pnl <= 0: exit_pts = r1_pnl; rule = "STOP"
        elif r1_pnl < R1_HOLD: exit_pts = r1_pnl; rule = "Exit r1"
        else: exit_pts = r2_pnl if r2_pnl else r1_pnl; rule = "Hold r2"

        net = exit_pts*LOT - BROKERAGE
        r1pct = r1_pnl/entry*100 if entry else 0
        r2s = f"{r2_pnl:+.2f}" if r2_pnl else "  --"
        tag = "WIN" if net>0 else "LOSS"
        print(f"  {ist(ts,t0):14s}  {opt:3s}  {spread:>7.2f}  {r1_pnl:>+7.2f}  {r2s:>7}  "
              f"{r1pct:>8.2f}%  {rule:20s}  {net:>+8.0f}  [{tag}]")
