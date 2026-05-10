"""
Granular per-trade breakdown for NIFTY-jump / option-lag edge.
Covers April 30, May 5, May 6 (cycles 20573, 20578, 20579).

Edge:
  NIFTY jumps >= 0.06% in one 250ms poll. ATM CE/PE hasn't repriced yet.
  Trade the stale price before the market maker catches up.

  NF UP   -> CE will rise   -> BUY  CE at stale ask  (cheap)
  NF DOWN -> CE will fall   -> SELL CE at stale bid   (expensive)
  NF UP   -> PE will fall   -> SELL PE at stale bid   (expensive)
  NF DOWN -> PE will rise   -> BUY  PE at stale ask   (cheap)
"""

import csv, math, os
from collections import defaultdict
from datetime import date, timedelta

DATA_DIR           = r"C:\Users\autotrading\Documents\nqTicker"
JUMP_PCT           = 0.06
MAX_GAP_NS         = 2_000_000_000
MAX_LTP_DELTA      = 200.0
EPOCH              = date(1970, 1, 1)
TARGET_CYCLES      = [20573, 20578, 20579]   # Apr 30, May 5, May 6
LOT_SIZE           = 75

def parse_option_maps(by_sym):
    ce_map, pe_map = {}, {}
    for sym in by_sym:
        for suffix, d in (("CE", ce_map), ("PE", pe_map)):
            if sym.endswith(suffix):
                core = sym[:-len(suffix)]
                if len(core) >= 5 and core[-5:].isdigit():
                    d[int(core[-5:])] = sym
    return ce_map, pe_map

def atm_sym(ltp, ce_map, pe_map, opt):
    atm = round(ltp / 50) * 50
    m = ce_map if opt == "CE" else pe_map
    if not m:
        return None
    return m[min(m, key=lambda k: abs(k - atm))]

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

def load_day(cycle):
    path = os.path.join(DATA_DIR, f"day_ticks_{cycle}.csv")
    by_sym = defaultdict(list)
    with open(path, newline="", encoding="latin-1") as f:
        reader = csv.DictReader(f)
        for row in reader:
            ts_raw = row.get("ts_nanos", "").strip()
            if not ts_raw.isdigit():
                continue
            ts  = int(ts_raw)
            sym = row["sym"]
            try:
                ltp = float(row["ltp"])
                bid = float(row["bid"])
                ask = float(row["ask"])
            except ValueError:
                continue
            by_sym[sym].append((ts, ltp, bid, ask))
    for sym in by_sym:
        by_sym[sym].sort(key=lambda x: x[0])
    return by_sym

def ts_str(ts, t0):
    ms = (ts - t0) // 1_000_000
    h, r = divmod(ms, 3_600_000)
    m, r = divmod(r, 60_000)
    s, ms = divmod(r, 1_000)
    return f"{h:02d}:{m:02d}:{s:02d}.{ms:03d}"

# -- IST time helper -------------------------------------------------------------
# nanoTime is JVM-relative so we can't derive IST directly.
# Best approximation: T=0 = market open (9:15 IST) → add offset.
def ist_approx(ts, t0):
    ms_offset = (ts - t0) // 1_000_000
    open_h, open_m = 9, 15
    total_m = open_h * 60 + open_m + ms_offset // 60_000
    sec_part = (ms_offset % 60_000) // 1_000
    h, m = divmod(total_m, 60)
    return f"{h:02d}:{m:02d}:{sec_part:02d} IST"

# -----------------------------------------------------------------------------
grand_trades = []

for cycle in TARGET_CYCLES:
    d = EPOCH + timedelta(days=cycle)
    by_sym = load_day(cycle)

    nifty_all = by_sym.get("NIFTY-1", [])
    if not nifty_all:
        print(f"{d}: no NIFTY data"); continue

    # Longest JVM session
    sessions, cur = [], [nifty_all[0]]
    for i in range(1, len(nifty_all)):
        gap = nifty_all[i][0] - nifty_all[i-1][0]
        if gap < 0 or gap > MAX_GAP_NS:
            sessions.append(cur); cur = [nifty_all[i]]
        else:
            cur.append(nifty_all[i])
    sessions.append(cur)
    trading = max(sessions, key=len)
    t0 = trading[0][0]

    ce_map, pe_map = parse_option_maps(by_sym)

    print()
    print("=" * 110)
    print(f"  {d}  (cycle {cycle})  |  NIFTY open: {trading[0][1]:.2f}")
    print("=" * 110)

    trade_num = 0

    for i in range(1, len(trading)):
        prev, curr = trading[i-1], trading[i]
        gap = curr[0] - prev[0]
        if gap < 0 or gap > MAX_GAP_NS:
            continue
        delta = curr[1] - prev[1]
        if delta == 0 or abs(delta) > MAX_LTP_DELTA:
            continue
        threshold = prev[1] * JUMP_PCT / 100.0
        if abs(delta) < threshold:
            continue
        # Reject immediate oscillation reversal
        if i + 1 < len(trading):
            nxt = trading[i + 1]
            if 0 < nxt[0] - curr[0] < MAX_GAP_NS:
                nxt_d = nxt[1] - curr[1]
                if nxt_d * delta < 0 and abs(nxt_d) >= 0.5 * abs(delta):
                    continue

        nf_dir = "UP" if delta > 0 else "DN"

        for opt in ("CE", "PE"):
            sym = atm_sym(curr[1], ce_map, pe_map, opt)
            if not sym:
                continue
            ticks = by_sym.get(sym, [])
            before = find_before(ticks, prev[0])
            after  = find_after(ticks, curr[0])
            if not before or not after:
                continue

            opt_delta = after[1] - before[1]
            if opt_delta != 0:
                continue   # not frozen — skip

            lag_ms = (after[0] - curr[0]) / 1e6

            # -- Determine trade direction -------------------------------------
            # NF UP  + CE frozen → CE will rise → BUY CE at ask (stale)
            # NF DN  + CE frozen → CE will fall → SELL CE at bid (stale)
            # NF UP  + PE frozen → PE will fall → SELL PE at bid (stale)
            # NF DN  + PE frozen → PE will rise → BUY PE at ask (stale)
            if opt == "CE":
                if delta > 0:
                    action      = "BUY"
                    entry_price = before[3]     # ask
                    # After CE reprices: expect +0.5 * delta pts
                    expected_exit = entry_price + 0.5 * abs(delta)
                else:
                    action      = "SELL"
                    entry_price = before[2]     # bid
                    expected_exit = entry_price - 0.5 * abs(delta)
            else:  # PE
                if delta > 0:
                    action      = "SELL"
                    entry_price = before[2]     # bid
                    expected_exit = entry_price - 0.5 * abs(delta)
                else:
                    action      = "BUY"
                    entry_price = before[3]     # ask
                    expected_exit = entry_price + 0.5 * abs(delta)

            # Actual outcome: what did the option do after the lag?
            # Find the NEXT tick after 'after' to see repricing
            after_idx = None
            for j in range(len(ticks)):
                if ticks[j][0] == after[0]:
                    after_idx = j; break
            reprice = None
            if after_idx is not None:
                for j in range(after_idx + 1, min(after_idx + 20, len(ticks))):
                    if ticks[j][1] != after[1]:
                        reprice = ticks[j]
                        break

            # P&L estimate: use expected exit (theory) and actual if available
            gross_pts_theory = 0.5 * abs(delta)

            # Spread cost of entry
            opt_spread = before[3] - before[2]

            # For stop: if NIFTY reverses immediately, option hasn't moved but
            # you need to exit. Worst-case loss = entry spread.
            stop_loss_pts = opt_spread

            reward_pts    = gross_pts_theory - opt_spread / 2   # net of half-spread exit
            rr            = reward_pts / stop_loss_pts if stop_loss_pts > 0 else float("inf")

            trade_num += 1
            trade_id = f"{str(d)}-T{trade_num:02d}"

            # -- Actual outcome -------------------------------------------------
            if reprice:
                actual_move = reprice[1] - before[1]
                actual_pnl_pts = actual_move if action == "BUY" else -actual_move
                reprice_lag_ms = (reprice[0] - curr[0]) / 1e6
                actual_str = (f"repriced to {reprice[1]:.2f} after {reprice_lag_ms:.0f}ms  "
                              f"actual move {actual_move:+.2f}  PnL {actual_pnl_pts:+.2f} pts/unit  "
                              f"({actual_pnl_pts * LOT_SIZE:+.0f} Rs/lot)")
            else:
                actual_str = "no reprice observed in next 20 ticks (still frozen)"
                actual_pnl_pts = None

            grand_trades.append({
                "date": str(d), "cycle": cycle, "id": trade_id,
                "time": ist_approx(curr[0], t0),
                "nf_prev": prev[1], "nf_curr": curr[1], "nf_delta": delta,
                "opt": opt, "sym": sym, "action": action,
                "entry": entry_price, "bid": before[2], "ask": before[3],
                "spread": opt_spread,
                "expected_move": gross_pts_theory,
                "stop_pts": stop_loss_pts,
                "reward_pts": reward_pts, "rr": rr,
                "actual_pnl": actual_pnl_pts,
                "lag_ms": lag_ms,
            })

            print()
            print(f"  TRADE {trade_num}  [{trade_id}]  ~{ist_approx(curr[0], t0)}")
            print(f"  {'-'*105}")
            print(f"  NIFTY-1  : {prev[1]:.2f}  ->  {curr[1]:.2f}   ({nf_dir} {abs(delta):.2f} pts = {delta/prev[1]*100:.3f}%)")
            print(f"  Option   : {opt}  |  {sym}")
            print(f"  Action   : {action} {opt}")
            print(f"  {'-'*105}")
            print(f"  Entry snapshot (before jump):")
            print(f"    LTP  = {before[1]:.2f}   Bid = {before[2]:.2f}   Ask = {before[3]:.2f}   Spread = {opt_spread:.2f} ({opt_spread/before[1]*100:.2f}%)")
            print(f"  First post-jump tick (still frozen):")
            print(f"    LTP  = {after[1]:.2f}   Bid = {after[2]:.2f}   Ask = {after[3]:.2f}   lag = {lag_ms:.0f}ms after NIFTY jump")
            print(f"  {'-'*105}")
            print(f"  Entry price : {'ask' if action=='BUY' else 'bid'} = {entry_price:.2f}")
            print(f"  Target      : {expected_exit:.2f}  (expected +{gross_pts_theory:.2f} pts from delta~0.5 x {abs(delta):.2f})")
            print(f"  Stop-loss   : exit if NIFTY reverses before option reprices")
            print(f"               worst-case loss = option spread = {stop_loss_pts:.2f} pts")
            print(f"  Est R/R     : {reward_pts:.2f} pts reward  /  {stop_loss_pts:.2f} pts risk  =  {rr:.1f}:1")
            print(f"  Per lot ({LOT_SIZE}): reward ~{reward_pts*LOT_SIZE:.0f} Rs  |  stop ~{stop_loss_pts*LOT_SIZE:.0f} Rs")
            print(f"  Actual      : {actual_str}")

# -- Grand summary -----------------------------------------------------------
print()
print()
print("=" * 110)
print("SUMMARY — ALL TRADES ACROSS 3 DAYS")
print("=" * 110)
print()
print(f"  {'ID':<18} {'Time':>14} {'NF d':>7} {'Opt':>4} {'Act':>5} {'Entry':>7} "
      f"{'Sprd':>6} {'Rwd':>6} {'Stop':>6} {'R:R':>5} {'Actual PnL':>12}")
print(f"  {'-'*105}")

wins = losses = no_data = 0
win_pts = loss_pts = 0.0

for t in grand_trades:
    apnl = t['actual_pnl']
    if apnl is None:
        apnl_str = "    (no reprice)"
        no_data += 1
    elif apnl > 0:
        apnl_str = f"  +{apnl:.2f} pts WIN"
        wins += 1; win_pts += apnl
    elif apnl < 0:
        apnl_str = f"  {apnl:.2f} pts LOSS"
        losses += 1; loss_pts += apnl
    else:
        apnl_str = "   0.00 pts FLAT"

    print(f"  {t['id']:<18} {t['time']:>14} {t['nf_delta']:>+7.2f} {t['opt']:>4} "
          f"{t['action']:>5} {t['entry']:>7.2f} {t['spread']:>6.2f} "
          f"{t['reward_pts']:>6.2f} {t['stop_pts']:>6.2f} {t['rr']:>5.1f} {apnl_str}")

print(f"  {'-'*105}")
print()
total = len(grand_trades)
print(f"  Total trades    : {total}")
if total:
    ce_trades = sum(1 for t in grand_trades if t['opt'] == 'CE')
    pe_trades = sum(1 for t in grand_trades if t['opt'] == 'PE')
    buy_trades = sum(1 for t in grand_trades if t['action'] == 'BUY')
    sell_trades = sum(1 for t in grand_trades if t['action'] == 'SELL')
    print(f"  CE / PE         : {ce_trades} CE  /  {pe_trades} PE")
    print(f"  BUY / SELL      : {buy_trades} BUY  /  {sell_trades} SELL")
    if wins + losses > 0:
        print(f"  Win / Loss      : {wins}W  {losses}L  {no_data} no-reprice-data")
        print(f"  Win pts total   : {win_pts:+.2f}  ({win_pts*LOT_SIZE:+.0f} Rs)")
        print(f"  Loss pts total  : {loss_pts:+.2f}  ({loss_pts*LOT_SIZE:+.0f} Rs)")
        net = win_pts + loss_pts
        print(f"  Net (excl no-data): {net:+.2f} pts/unit  ({net*LOT_SIZE:+.0f} Rs)")
    avg_rr = sum(t['rr'] for t in grand_trades if not math.isinf(t['rr'])) / total
    avg_sprd = sum(t['spread'] for t in grand_trades) / total
    print(f"  Avg R:R         : {avg_rr:.1f}:1")
    print(f"  Avg option spread at entry: {avg_sprd:.2f} pts  ({avg_sprd*LOT_SIZE:.0f} Rs/lot)")
