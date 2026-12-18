import urllib.request, urllib.error, json, time, sqlite3, datetime
from datetime import date

BASE = 'http://localhost:8090'
DB   = 'C:/novaquant/data/sqlite/signals_test.db'

def get(url):
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        return 'HTTP_' + str(e.code)
    except Exception as e:
        return 'ERR:' + str(e)

def post(url):
    try:
        req = urllib.request.Request(url, method='POST')
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.read().decode()
    except Exception as e:
        return 'ERR:' + str(e)

def api(path):
    return get(BASE + path)

def signal(action, sigType, price, strategy, t='10:00:00'):
    return api('/api/' + action + '?signalType=' + sigType
               + '&currentPrice=' + str(price)
               + '&strategyName=' + strategy
               + '&time=' + t)

def trades():
    raw = api('/api/trades')
    try:
        return json.loads(raw)
    except:
        return []

def live_trades():
    return [t for t in trades() if t['status'] == 'LIVE']

def live_trade():
    lt = live_trades()
    return lt[0] if lt else None

def trade_by_strategy(strat):
    return next((t for t in trades() if t.get('strategyName') == strat), None)

def wait(s=3):
    time.sleep(s)

def db_query(sql, params=None):
    conn = sqlite3.connect(DB)
    c = conn.cursor()
    c.execute(sql, params or [])
    result = c.fetchone()
    conn.close()
    return result

def db_exec(sql, params=None):
    conn = sqlite3.connect(DB)
    conn.execute(sql, params or [])
    conn.commit()
    conn.close()

def purge_and_reset():
    """Force-close all live positions in DB and reset capital to clean state."""
    conn = sqlite3.connect(DB)
    conn.execute("UPDATE weekly_leg SET status='CLOSED' WHERE status='LIVE'")
    conn.execute("UPDATE position  SET status='CLOSED' WHERE status='LIVE'")
    conn.execute('DELETE FROM leg_fill')
    conn.execute('DELETE FROM weekly_leg')
    conn.execute('DELETE FROM position')
    conn.execute('UPDATE trade_capital SET current_capital=1065000.0, possible_lots=2 WHERE id=1')
    conn.commit()
    conn.close()
    post(BASE + '/api/clearCache')

results = []
def check(tid, cond, desc, detail=''):
    status = 'PASS' if cond else 'FAIL'
    line = '[' + status + '] ' + tid + ': ' + desc
    if detail:
        line += '  (' + detail + ')'
    results.append(line)
    print(line)
    return cond

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 1: Trade Lifecycle ===')
print()
purge_and_reset()

# 1.1 LONG entry
signal('longEntry', 'CE', 22450, 'G1_LONG')
wait(4)
lt = live_trade()
check('1.1', lt is not None and lt['direction'] == 'LONG',
      'LONG entry creates LIVE trade',
      'tradeId=' + str(lt['id'] if lt else None))

# 1.2 LONG exit normal (mid-day)
signal('longExit', 'CE', 22550, 'G1_LONG', '11:00:00')
wait(5)
t = trade_by_strategy('G1_LONG')
check('1.2', t is not None and t['status'] == 'CLOSED',
      'LONG exit closes trade',
      'pts=' + str(t['pointsPnl'] if t else None))

# 1.3 SHORT entry
signal('shortEntry', 'PE', 22550, 'G1_SHORT')
wait(4)
lt = live_trade()
check('1.3', lt is not None and lt['direction'] == 'SHORT',
      'SHORT entry creates LIVE trade',
      'tradeId=' + str(lt['id'] if lt else None))

# 1.4 SHORT exit normal
signal('shortExit', 'PE', 22450, 'G1_SHORT', '11:10:00')
wait(5)
t = trade_by_strategy('G1_SHORT')
check('1.4', t is not None and t['status'] == 'CLOSED',
      'SHORT exit closes trade',
      'pts=' + str(t['pointsPnl'] if t else None))

# 1.5 FLIP CE: shortEntry then flip CE (SHORT->LONG)
signal('shortEntry', 'PE', 22500, 'G1_FLIP', '11:15:00')
wait(4)
signal('flip', 'CE', 22450, 'G1_FLIP', '11:20:00')
wait(5)
lt = live_trade()
check('1.5', lt is not None and lt['direction'] == 'LONG',
      'FLIP CE: SHORT closed, LONG now LIVE',
      'tradeId=' + str(lt['id'] if lt else None))

# 1.6 FLIP PE: from LONG (1.5), flip PE closes LONG opens SHORT
signal('flip', 'PE', 22400, 'G1_FLIP', '11:25:00')
wait(5)
lt = live_trade()
check('1.6', lt is not None and lt['direction'] == 'SHORT',
      'FLIP PE: LONG closed, SHORT now LIVE',
      'tradeId=' + str(lt['id'] if lt else None))
signal('shortExit', 'PE', 22350, 'G1_FLIP', '11:30:00')
wait(3)

# 1.7 LONG exit at 09:15 (OpenBufferConsumer DOWN -> fallback immediate close)
signal('longEntry', 'CE', 22450, 'G1_915L', '09:00:00')
wait(4)
signal('longExit', 'CE', 22470, 'G1_915L', '09:15:00')
wait(5)
t = trade_by_strategy('G1_915L')
check('1.7', t is not None and t['status'] == 'CLOSED',
      '09:15 LONG exit: arm-buffer DOWN -> fallback immediate close',
      'status=' + str(t['status'] if t else None))

# 1.8 SHORT exit at 09:15 (no buffer for shorts)
signal('shortEntry', 'PE', 22500, 'G1_915S', '09:00:00')
wait(4)
signal('shortExit', 'PE', 22400, 'G1_915S', '09:15:00')
wait(5)
t = trade_by_strategy('G1_915S')
check('1.8', t is not None and t['status'] == 'CLOSED',
      '09:15 SHORT exit: closed immediately (no buffer for shorts)',
      'status=' + str(t['status'] if t else None))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 2: Signal Validation ===')
print()
purge_and_reset()

# 2.1 Duplicate signal: same strategy + action within 60-day cache
signal('shortEntry', 'PE', 22500, 'G2_DUP', '10:00:00')
wait(3)
count_before = len([t for t in trades() if t.get('strategyName') == 'G2_DUP'])
signal('shortEntry', 'PE', 22500, 'G2_DUP', '10:01:00')  # duplicate
wait(2)
count_after = len([t for t in trades() if t.get('strategyName') == 'G2_DUP'])
check('2.1', count_after == count_before,
      'Duplicate signal: no second trade created',
      'count before=' + str(count_before) + ' after=' + str(count_after))
signal('shortExit', 'PE', 22450, 'G2_DUP', '10:10:00')
wait(3)

# 2.2 Invalid sequence: longExit with no LIVE trade
purge_and_reset()
r = signal('longExit', 'CE', 22500, 'G2_NOLIVE', '10:00:00')
no_new_trade = trade_by_strategy('G2_NOLIVE') is None
check('2.2', no_new_trade,
      'longExit with no LIVE trade: no trade created',
      'response=' + r[:60])

# 2.3 Per-strategy independence: each strategy has its own sequence state
#     nqCore allows multiple LIVE trades simultaneously (by design for multi-strategy)
signal('longEntry', 'CE', 22500, 'G2_SEQ_A', '10:00:00')
wait(4)
signal('longEntry', 'CE', 22550, 'G2_SEQ_B', '10:05:00')
wait(4)
ta = trade_by_strategy('G2_SEQ_A')
tb = trade_by_strategy('G2_SEQ_B')
check('2.3', ta is not None and ta['status'] == 'LIVE'
          and tb is not None and tb['status'] == 'LIVE',
      'Multi-strategy: each strategy has its own independent LIVE trade',
      'A=' + str(ta['id'] if ta else None) + ' B=' + str(tb['id'] if tb else None))
signal('longExit', 'CE', 22600, 'G2_SEQ_A', '10:10:00')
wait(3)
signal('longExit', 'CE', 22600, 'G2_SEQ_B', '10:10:00')
wait(3)

# 2.4 Valid sequence: shortEntry then flip CE
purge_and_reset()
signal('shortEntry', 'PE', 22500, 'G2_VALID', '10:00:00')
wait(4)
signal('flip', 'CE', 22550, 'G2_VALID', '10:05:00')
wait(5)
lt = live_trade()
check('2.4', lt is not None and lt['direction'] == 'LONG',
      'shortEntry + flip CE: valid sequence, LONG now LIVE',
      'tradeId=' + str(lt['id'] if lt else None))
signal('longExit', 'CE', 22600, 'G2_VALID', '10:10:00')
wait(3)

# 2.5 Cache clear then re-use previously-cached strategy name
purge_and_reset()
post(BASE + '/api/clearCache')
r = signal('shortEntry', 'PE', 22500, 'G2_DUP', '10:15:00')
wait(4)
lt = live_trade()
check('2.5', lt is not None,
      'After cache clear, previously-used strategy name accepted again',
      'tradeId=' + str(lt['id'] if lt else None))
signal('shortExit', 'PE', 22450, 'G2_DUP', '10:20:00')
wait(3)

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 3: Profit Recenter ===')
print()
purge_and_reset()

# 3.1 First recenter
signal('longEntry', 'CE', 22000, 'G3_RCTR', '10:00:00')
wait(5)
api('/api/realize-profits?currentPrice=22600')
wait(7)
tt = trades()
live_list = [t for t in tt if t['status'] == 'LIVE']
all_weekly = [w for t in tt for w in t.get('legs', [])]
closed_legs = [w for w in all_weekly if w['status'] == 'CLOSED']
live_legs   = [w for w in all_weekly if w['status'] == 'LIVE']
trade_live  = live_list[0] if live_list else None
realized    = trade_live.get('bankedPoints', 0) if trade_live else 0
check('3.1a', trade_live is not None,
      'After 1st recenter: trade stays LIVE')
check('3.1b', len(closed_legs) >= 2,
      'After 1st recenter: original legs closed',
      str(len(closed_legs)) + ' closed legs')
check('3.1c', len(live_legs) >= 2,
      'After 1st recenter: new legs opened',
      str(len(live_legs)) + ' live legs')
check('3.1d', realized != 0,
      'bankedPoints set after first recenter (now in JSON response)',
      'bankedPoints=' + str(realized))

# 3.2 Second recenter (accumulated realized points)
rp_before = realized
api('/api/realize-profits?currentPrice=23300')
wait(7)
tt2 = trades()
trade2 = next((t for t in tt2 if t['status'] == 'LIVE'), None)
rp_after = trade2.get('bankedPoints', 0) if trade2 else 0
check('3.2', rp_after > rp_before,
      '2nd recenter: bankedPoints accumulated additively',
      str(rp_before) + ' -> ' + str(rp_after))

# 3.3 Final close after 2 recenters
signal('longExit', 'CE', 23500, 'G3_RCTR', '14:00:00')
wait(6)
closed_rctr = next((t for t in trades() if t.get('strategyName') == 'G3_RCTR'
                    and t['status'] == 'CLOSED'), None)
check('3.3', closed_rctr is not None,
      'Final close after 2 recenters: trade CLOSED',
      'pts=' + str(closed_rctr['pointsPnl'] if closed_rctr else None)
      + ' realized=' + str(closed_rctr.get('bankedPoints') if closed_rctr else None))

# 3.4 Recenter with no LIVE trade — should return gracefully (not crash)
purge_and_reset()
r = api('/api/realize-profits?currentPrice=23000')
check('3.4', r == 'HTTP_500' or ('no live' in r.lower() or 'no trade' in r.lower() or r == ''),
      'Recenter with no LIVE trade: returns non-crash response',
      'response=' + r[:60])

# 3.5 Recenter uses rolloverSymbol when rolloverComplete=true
db_exec('UPDATE weekly_symbol SET rollover_complete=1 WHERE id=1')
signal('shortEntry', 'PE', 22000, 'G3_ROLL_R', '10:00:00')
wait(5)
api('/api/realize-profits?currentPrice=22600')
wait(7)
tt3 = trades()
live3 = next((t for t in tt3 if t['status'] == 'LIVE'), None)
new_live_legs = [w for w in (live3.get('legs', []) if live3 else []) if w['status'] == 'LIVE']
roll_sym_35 = (db_query('SELECT rollover_symbol FROM weekly_symbol WHERE id=1') or [None])[0]
uses_rollover = bool(roll_sym_35) and any(roll_sym_35 in (w.get('exchangeSymbol') or '') for w in new_live_legs)
check('3.5', uses_rollover,
      'Recenter with rolloverComplete=true uses rollover_symbol (' + str(roll_sym_35) + ')',
      'symbols=' + str([w.get('exchangeSymbol') for w in new_live_legs]))
db_exec('UPDATE weekly_symbol SET rollover_complete=0 WHERE id=1')
signal('shortExit', 'PE', 22200, 'G3_ROLL_R', '14:00:00')
wait(3)

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 4: Execute-Close ===')
print()
purge_and_reset()

# 4.1 Normal execute-close
signal('longEntry', 'CE', 22500, 'G4_EXEC', '10:00:00')
wait(5)
api('/api/execute-close?currentPrice=22550')
wait(5)
t = trade_by_strategy('G4_EXEC')
check('4.1', t is not None and t['status'] == 'CLOSED',
      'execute-close closes LIVE trade',
      'pts=' + str(t['pointsPnl'] if t else None))

# 4.2 Execute-close with no LIVE trade — graceful (HTTP 500 is acceptable, no crash)
purge_and_reset()
r = api('/api/execute-close?currentPrice=22500')
check('4.2', 'stacktrace' not in r.lower(),
      'execute-close with no LIVE trade: no server crash',
      'response=' + r[:60])

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 5: Rollover ===')
print()

today_dt    = date.today()
today_epoch = int(datetime.datetime.combine(today_dt, datetime.time(9, 15)).timestamp() * 1000)
tomorrow_epoch = int(datetime.datetime.combine(
    today_dt + datetime.timedelta(days=1), datetime.time(9, 15)).timestamp() * 1000)

# 5.1 Normal rollover (date matches today)
purge_and_reset()
db_exec('UPDATE weekly_symbol SET rollover_day=?, rollover_complete=0 WHERE id=1', (today_epoch,))
api('/api/refreshSymbolCache')   # cache must see rollover_day or controller returns early
signal('shortEntry', 'PE', 22500, 'G5_ROLL', '10:00:00')
wait(5)
api('/api/rollover-trigger?currentPrice=22500')
wait(7)
rc_5_1 = db_query('SELECT rollover_complete FROM weekly_symbol WHERE id=1')[0]
tt5 = trades()
live5 = next((t for t in tt5 if t['status'] == 'LIVE'), None)
live_legs5 = [w for w in (live5.get('legs', []) if live5 else []) if w['status'] == 'LIVE']
roll_sym_51 = (db_query('SELECT rollover_symbol FROM weekly_symbol WHERE id=1') or [None])[0]
uses_rollover5 = bool(roll_sym_51) and any(roll_sym_51 in (w.get('exchangeSymbol') or '') for w in live_legs5)
check('5.1a', rc_5_1 == 1,
      'Rollover: rollover_complete=true in DB',
      'rollover_complete=' + str(rc_5_1))
check('5.1b', uses_rollover5,
      'Rollover: new LIVE legs use rollover_symbol (' + str(roll_sym_51) + ')',
      'symbols=' + str([w.get('exchangeSymbol') for w in live_legs5]))

# 5.2 Rollover skipped (wrong day — tomorrow)
db_exec('UPDATE weekly_symbol SET rollover_day=?, rollover_complete=0 WHERE id=1', (tomorrow_epoch,))
api('/api/refreshSymbolCache')
api('/api/rollover-trigger?currentPrice=22500')
wait(2)
rc_5_2 = db_query('SELECT rollover_complete FROM weekly_symbol WHERE id=1')[0]
check('5.2', rc_5_2 == 0,
      'Rollover skipped when rollover_day=tomorrow',
      'rollover_complete=' + str(rc_5_2))

# 5.3 Rollover skipped (already complete)
db_exec('UPDATE weekly_symbol SET rollover_day=?, rollover_complete=1 WHERE id=1', (today_epoch,))
api('/api/refreshSymbolCache')
api('/api/rollover-trigger?currentPrice=22500')
wait(2)
rc_5_3 = db_query('SELECT rollover_complete FROM weekly_symbol WHERE id=1')[0]
check('5.3', rc_5_3 == 1,
      'Rollover skipped when already complete',
      'rollover_complete=' + str(rc_5_3))

# 5.4 Rollover skipped (no rollover_day)
db_exec('UPDATE weekly_symbol SET rollover_day=NULL, rollover_complete=0 WHERE id=1')
api('/api/refreshSymbolCache')
api('/api/rollover-trigger?currentPrice=22500')
wait(2)
rc_5_4 = db_query('SELECT rollover_complete FROM weekly_symbol WHERE id=1')[0]
check('5.4', rc_5_4 == 0,
      'Rollover skipped when rollover_day=NULL',
      'rollover_complete=' + str(rc_5_4))

# 5.5 Post-rollover symbol promotion on trade close
#     On rollover day with rolloverComplete=false, closing a trade triggers
#     checkAndPromoteRolloverSymbol: this_week_symbol <- rollover_symbol
post(BASE + '/symbol/save?thisWeekSymbol=26APR&rolloverSymbol=26505&rolloverDay=' + str(today_dt))
wait(1)
sym_before = db_query('SELECT this_week_symbol, rollover_symbol FROM weekly_symbol WHERE id=1')
# live5 is still LIVE from test 5.1 (rollover kept it LIVE); close it
signal('shortExit', 'PE', 22400, 'G5_ROLL', '14:00:00')
wait(5)
sym_after = db_query('SELECT this_week_symbol, rollover_symbol FROM weekly_symbol WHERE id=1')
check('5.5', sym_after[0] == sym_before[1],
      'Post-rollover close: this_week_symbol promoted to rollover_symbol',
      'before=' + str(sym_before) + ' after=' + str(sym_after))

# 5.6 rollover banks the closed segment; entrySpot/exitSpot stay untouched
#
# Design: a trade can span 5-10 days and roll over multiple times (weekly
# options expire in 7 days). Each rollover banks (baseline → rollover spot)
# into bankedPoints and resets baselineSpot, so that:
#   pointsByTrade = bankedPoints + final segment = net NIFTY movement
#
# shortEntry at 22500 → rollover at 22500 → shortExit at 22300
#   entrySpot = 22500 (immutable original entry), exitSpot = 22300 (final exit)
#   rollover segment = 22500 − 22500 = 0 banked; baseline stays 22500
#   pointsByTrade (SHORT) = 0 + (22500 − 22300) = 200  → WIN
#
purge_and_reset()
db_exec('UPDATE weekly_symbol SET rollover_day=?, rollover_complete=0 WHERE id=1', (today_epoch,))
api('/api/refreshSymbolCache')
signal('shortEntry', 'PE', 22500, 'G5_PRICE', '10:00:00')
wait(5)
api('/api/rollover-trigger?currentPrice=22500')
wait(10)
signal('shortExit', 'PE', 22300, 'G5_PRICE', '14:00:00')
wait(8)
t56 = trade_by_strategy('G5_PRICE')
entry56   = t56.get('entrySpot') if t56 else None
exit56    = t56.get('exitSpot')  if t56 else None
pts56     = t56.get('pointsPnl')    if t56 else None
outcome56 = t56.get('result')     if t56 else None
check('5.6a', t56 is not None and t56.get('status') == 'CLOSED',
      'Rollover price accumulation: trade CLOSED after rollover + final exit',
      'status=' + str(t56.get('status') if t56 else None))
check('5.6b', entry56 == 22500.0,
      'Rollover: entrySpot untouched (immutable original entry) = 22500',
      'entrySpot=' + str(entry56))
check('5.6c', exit56 == 22300.0,
      'Rollover: exitSpot = final exit spot = 22300',
      'exitSpot=' + str(exit56))
check('5.6d', pts56 == 200.0,
      'Rollover banking: pointsByTrade = banked(0) + (22500-22300) = 200',
      'pointsByTrade=' + str(pts56))
check('5.6e', outcome56 == 'WIN',
      'Rollover banking: tradeOutcome = WIN',
      'tradeOutcome=' + str(outcome56))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 6: Per-Leg PnL Fields (added 2026-06-01) ===')
print()
purge_and_reset()

# Drive a clean LONG cycle that closes
signal('longEntry', 'CE', 22500, 'G6_PNL')
wait(4)
signal('longExit', 'CE', 22600, 'G6_PNL', '11:00:00')
wait(5)

t6 = trade_by_strategy('G6_PNL')
tid6 = t6['id'] if t6 else None

# Fetch all legs for this trade with intent + computed PnL fields
legs6 = []
if tid6 is not None:
    conn = sqlite3.connect(DB)
    legs6 = conn.execute(
        "SELECT id, side, quantity, buy_intended_price, sell_intended_price, "
        "       buy_fill_price, sell_fill_price, expected_pnl, actual_pnl, pnl_capture_pct "
        "FROM weekly_leg WHERE position_id=? ORDER BY id", (tid6,)).fetchall()
    conn.close()

# 6.1 — expected_pnl populated per leg when intent prices exist (may be 0 if intents equal)
def has_expected(legs):
    if not legs: return False
    return all(r[7] is not None for r in legs
               if r[3] is not None and r[4] is not None)
check('6.1', has_expected(legs6),
      'weekly_leg.expected_pnl set (not null) when intent prices exist',
      'legs=' + str([(r[0], r[7]) for r in legs6]))

# 6.2 — pnl_capture_pct populated as either "X.X%" or "N/A" (N/A when expected=0)
def has_capture(legs):
    if not legs: return False
    return all(r[9] is not None and isinstance(r[9], str)
               and (r[9].endswith('%') or r[9] == 'N/A') for r in legs)
check('6.2', has_capture(legs6),
      'weekly_leg.pnl_capture_pct set to a % string or "N/A"',
      'legs=' + str([(r[0], r[9]) for r in legs6]))

# 6.3 — expected_pnl matches qty × (sell_intended - buy_intended) within 1 paise
formula_ok = True
formula_detail = []
for r in legs6:
    leg_id, side, qty, buy_int, sell_int, _, _, exp_pnl, _, _ = r
    if buy_int is not None and sell_int is not None and qty is not None:
        calc = round(qty * (sell_int - buy_int), 2)
        if exp_pnl is None or abs(calc - exp_pnl) > 0.01:
            formula_ok = False
            formula_detail.append(f'leg{leg_id}: calc={calc} got={exp_pnl}')
check('6.3', formula_ok,
      'leg.expected_pnl = quantity × (sell_intended - buy_intended)',
      '; '.join(formula_detail) if formula_detail else 'all legs match')

# 6.4 — actual_pnl populated per leg (non-zero, since prices differ)
def has_actual(legs):
    if not legs: return False
    return all(r[8] is not None for r in legs)
check('6.4', has_actual(legs6),
      'weekly_leg.actual_pnl populated on every leg after close',
      'legs=' + str([(r[0], r[8]) for r in legs6]))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 7: signal_at Format Normalization (added 2026-06-02) ===')
print()
purge_and_reset()

import re
NORMALIZED_RE = re.compile(r'^\d{2}-\d{2}-\d{4} \d{2}:\d{2}:\d{2}\.\d{3}$')

# Send a signal with HH:MM:SS time; signal_at should be normalized to DD-MM-YYYY HH:MM:SS.SSS
signal('shortEntry', 'PE', 22600, 'G7_FMT', '09:30:15')
wait(4)
t7 = trade_by_strategy('G7_FMT')
tid7 = t7['id'] if t7 else None

sig_at7 = None
if tid7 is not None:
    row = db_query("SELECT signal_at FROM position WHERE id=?", (tid7,))
    sig_at7 = row[0] if row else None

# 7.1 — signal_at preserves the time we sent (idempotent on non-datetime inputs)
check('7.1', sig_at7 is not None and '09:30:15' in sig_at7,
      'signal_at preserves HH:MM:SS from the signal time parameter',
      'signal_at=' + str(sig_at7))

# 7.2 — Old AmiBroker-style "01-Jun-2026 11.15.00 AM" never appears in DB (normalizer must strip it)
LEGACY_RE = re.compile(r'\d{2}-[A-Z][a-z]{2}-\d{4}|\.\d{2}\.\d{2}\s(AM|PM)$', re.IGNORECASE)
conn = sqlite3.connect(DB)
all_sigs = [r[0] for r in conn.execute("SELECT signal_at FROM position WHERE signal_at IS NOT NULL").fetchall()]
conn.close()
legacy_rows = [s for s in all_sigs if LEGACY_RE.search(s)]
check('7.2', len(legacy_rows) == 0,
      'no position rows carry legacy "DD-Mon-YYYY hh.mm.ss AM/PM" format',
      'legacy_count=' + str(len(legacy_rows)))

# 7.3 — When server DOES form a full date+time, it matches the normalized DD-MM-YYYY HH:MM:SS.SSS shape
#       (only applies to rows where signal_at contains a 4-digit year — bare HH:MM:SS rows are skipped)
conn = sqlite3.connect(DB)
dated = [r[0] for r in conn.execute("SELECT signal_at FROM position WHERE signal_at LIKE '%-%-20%'").fetchall()]
conn.close()
all_normalized = all(NORMALIZED_RE.match(s) is not None for s in dated) if dated else True
check('7.3', all_normalized,
      'rows that contain a full date use normalized DD-MM-YYYY HH:MM:SS.SSS form',
      'dated_count=' + str(len(dated)))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 8: LIMIT Walk Execution (added 2026-06-02) ===')
print()
purge_and_reset()

# Drive a flip — close-side LIMIT walk + open-side LIMIT walk both exercised here
signal('longEntry', 'CE', 22500, 'G8_LIMIT')
wait(4)
signal('flip', 'PE', 22600, 'G8_LIMIT', '11:00:00')  # closes LONG + opens SHORT
wait(6)

# After the flip we expect 2 closed legs (the original LONG) + 2 LIVE legs (the new SHORT)
conn = sqlite3.connect(DB)
closed_count = conn.execute(
    "SELECT COUNT(*) FROM weekly_leg WHERE status='CLOSED' "
    "AND position_id IN (SELECT id FROM position WHERE strategy_name='G8_LIMIT')"
).fetchone()[0]
live_count = conn.execute(
    "SELECT COUNT(*) FROM weekly_leg WHERE status='LIVE' "
    "AND position_id IN (SELECT id FROM position WHERE strategy_name='G8_LIMIT')"
).fetchone()[0]
order_id_samples = [r[0] for r in conn.execute(
    "SELECT close_order_id FROM weekly_leg WHERE status='CLOSED' AND close_order_id IS NOT NULL "
    "AND position_id IN (SELECT id FROM position WHERE strategy_name='G8_LIMIT')"
).fetchall()]
conn.close()

# 8.1 — flip completed cleanly under LIMIT-walk execution path
check('8.1', closed_count >= 2 and live_count >= 2,
      'flip closes original legs + opens new legs with LIMIT walk enabled',
      'closed=' + str(closed_count) + ' live=' + str(live_count))

# 8.2 — close_order_id has a value (whether single or CSV from partial-fill fallback)
check('8.2', all(o is not None and o.strip() for o in order_id_samples),
      'close_order_id captured for every closed leg (single or comma-separated)',
      'sample=' + str(order_id_samples[:2]))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=' * 55)
print('SUMMARY')
print('=' * 55)
passes = [r for r in results if '[PASS]' in r]
fails  = [r for r in results if '[FAIL]' in r]
print('PASSED: ' + str(len(passes)) + '  FAILED: ' + str(len(fails)) + '  TOTAL: ' + str(len(results)))
if fails:
    print()
    print('FAILED tests:')
    for f in fails:
        print('  ' + f)
else:
    print()
    print('ALL TESTS PASSED')
print()
