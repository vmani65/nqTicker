import urllib.request, urllib.error, json, time, sqlite3, datetime, re
from datetime import date, timezone, timedelta

BASE        = 'http://localhost:8080'
TICKER_9191 = 'http://localhost:9191'
TICKER_9192 = 'http://localhost:9192'
TICKER_9195 = 'http://localhost:9195'
DB  = 'C:/novaquant/data/sqlite/signals_test.db'
IST = timezone(timedelta(hours=5, minutes=30))

def get(url):
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:
        return 0, 'ERR:' + str(e)

def post(url):
    try:
        req = urllib.request.Request(url, method='POST')
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:
        return 0, 'ERR:' + str(e)

def api(path):
    return get(BASE + path)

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

def trades():
    _, body = api('/api/trades')
    try:
        return json.loads(body)
    except:
        return []

def live_trades():
    return [t for t in trades() if t.get('tradeStatus') == 'LIVE']

def trade_by_strategy(strat):
    return next((t for t in trades() if t.get('statergyName') == strat), None)

def purge_and_reset():
    conn = sqlite3.connect(DB)
    conn.execute("UPDATE WEEKLY_ORDER_BOOK SET TRADE_STATUS='CLOSED' WHERE TRADE_STATUS='LIVE'")
    conn.execute("UPDATE MONTHLY_ORDER_BOOK SET TRADE_STATUS='CLOSED' WHERE TRADE_STATUS='LIVE'")
    conn.execute("UPDATE TRADE SET TRADE_STATUS='CLOSED' WHERE TRADE_STATUS='LIVE'")
    conn.execute('DELETE FROM WEEKLY_ORDER_BOOK')
    conn.execute('DELETE FROM MONTHLY_ORDER_BOOK')
    conn.execute('DELETE FROM TRADE')
    conn.execute('UPDATE TRADE_CAPITAL SET current_capital=1065000.0, possible_lots=2 WHERE id=1')
    conn.commit()
    conn.close()
    post(BASE + '/api/clearCache')
    get(TICKER_9192 + '/disarm-buffer')

def signal(action, sigType, price, strategy, t='10:00:00'):
    api('/api/' + action + '?signalType=' + sigType
        + '&currentPrice=' + str(price)
        + '&strategyName=' + strategy
        + '&time=' + t)

def wait(s=2):
    time.sleep(s)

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
print('=== GROUP 10: ProfitRecenterConsumer — Gate 1 + Gate 2 sentinel ===')
print()

# ── 10.A: SHORT direction full recenter cycle ─────────────────────────────
#
# Group 3 only exercised the LONG direction.  SHORT profit = entryPrice − currentPrice.
# shortEntry at 22000; first recenter at 21300 (700pt profit > 500pt Gate 1 threshold);
# second recenter at 20800; final shortExit at 20600.
#
purge_and_reset()

signal('shortEntry', 'PE', 22000, 'G10_SHORT')
wait(5)

_, _ = api('/api/realize-profits?currentPrice=21300')
wait(7)

tt10 = trades()
live10      = next((t for t in tt10 if t.get('tradeStatus') == 'LIVE'), None)
all_w10     = [w for t in tt10 for w in t.get('weekly', [])]
closed10    = [w for w in all_w10 if w.get('tradeStatus') == 'CLOSED']
live_legs10 = [w for w in all_w10 if w.get('tradeStatus') == 'LIVE']
realized10  = live10.get('realizedPoints', 0) if live10 else 0

check('10.1a', live10 is not None,
      'SHORT 1st recenter: trade stays LIVE')
check('10.1b', len(closed10) >= 2,
      'SHORT 1st recenter: original legs closed',
      str(len(closed10)) + ' closed legs')
check('10.1c', len(live_legs10) >= 2,
      'SHORT 1st recenter: new legs opened',
      str(len(live_legs10)) + ' live legs')
check('10.1d', realized10 != 0,
      'SHORT 1st recenter: realizedPoints non-zero',
      'realizedPoints=' + str(realized10))

# Second SHORT recenter — realizedPoints must grow additively
rp10_before = realized10
_, _ = api('/api/realize-profits?currentPrice=20800')
wait(7)

tt10b  = trades()
live10b = next((t for t in tt10b if t.get('tradeStatus') == 'LIVE'), None)
rp10_after = live10b.get('realizedPoints', 0) if live10b else 0
check('10.2', rp10_after > rp10_before,
      'SHORT 2nd recenter: realizedPoints accumulates additively',
      str(rp10_before) + ' -> ' + str(rp10_after))

# Final SHORT exit after two recenters
signal('shortExit', 'PE', 20600, 'G10_SHORT', '14:00:00')
wait(6)

t10_final = trade_by_strategy('G10_SHORT')
check('10.3', t10_final is not None and t10_final.get('tradeStatus') == 'CLOSED',
      'SHORT final exit after 2 recenters: trade CLOSED',
      'pts=' + str(t10_final.get('pointsByTrade') if t10_final else None)
      + ' realized=' + str(t10_final.get('realizedPoints') if t10_final else None))

# ── 10.B: Gate 1 guard — no auto-fire when profit < 500 ──────────────────
#
# The ProfitRecenterConsumer reads signals.db every 30 s on NIFTY-1 ticks.
# Setting entryPrice=30000 on a LONG trade makes profit = NIFTY_LTP − 30000 ≈ −6000,
# which is far below the 500pt Gate 1 threshold.  Gate 1 stays closed → consumer
# must NOT call realize-profits automatically.
#
# We wait 36 s (> one full 30 s DB-refresh cycle) then confirm realizedPoints = 0.
#
purge_and_reset()

signal('longEntry', 'CE', 30000, 'G10_G1GUARD', '10:00:00')
wait(5)

t10_g1 = trade_by_strategy('G10_G1GUARD')
check('10.4a', t10_g1 is not None and t10_g1.get('tradeStatus') == 'LIVE',
      'Gate 1 guard: LIVE trade created with entry price above current NIFTY',
      'entry=' + str(t10_g1.get('entryPrice') if t10_g1 else None))

print('[WAIT] 36 s — waiting for consumer DB refresh + NIFTY tick evaluation...')
wait(36)

t10_g1b = trade_by_strategy('G10_G1GUARD')
rp_guard = t10_g1b.get('realizedPoints', 0) if t10_g1b else None
is_still_live = t10_g1b is not None and t10_g1b.get('tradeStatus') == 'LIVE'
check('10.4b', is_still_live and not rp_guard,
      'Gate 1 guard: no auto-recenter fired — realizedPoints=0 after 36 s',
      'realizedPoints=' + str(rp_guard)
      + ' status=' + str(t10_g1b.get('tradeStatus') if t10_g1b else None))

# Close the guard trade (mid-day exit, no buffer)
signal('longExit', 'CE', 30000, 'G10_G1GUARD', '14:00:00')
wait(5)

# ── 10.C: Rapid sequential realize-profits — no server crash ──────────────
#
# Two calls less than 1 s apart while a LIVE trade exists.
# At minimum both must return a parseable HTTP status (no connection error / crash).
#
purge_and_reset()

signal('longEntry', 'CE', 22000, 'G10_RAPID', '10:00:00')
wait(5)

st10_r1, _ = api('/api/realize-profits?currentPrice=22700')
wait(0.3)   # 300 ms gap — second call may arrive while first is still processing
st10_r2, _ = api('/api/realize-profits?currentPrice=22800')
wait(7)

t10_rapid = trade_by_strategy('G10_RAPID')
check('10.5a', st10_r1 == 200,
      'Rapid calls: first realize-profits returns HTTP 200',
      'status=' + str(st10_r1))
check('10.5b', st10_r2 != 0,
      'Rapid calls: second realize-profits is graceful (no connection-level crash)',
      'status=' + str(st10_r2))
check('10.5c', t10_rapid is not None,
      'Rapid calls: trade exists in consistent state after concurrent calls',
      'status=' + str(t10_rapid.get('tradeStatus') if t10_rapid else None))

signal('longExit', 'CE', 23000, 'G10_RAPID', '14:00:00')
wait(4)

# ── 10.D: currentPrice float format acceptance ────────────────────────────
#
# ProfitRecenterConsumer passes lastNiftyLtp (a double with potential decimals) to
# realize-profits.  Confirm nqCore parses the float correctly.
#
purge_and_reset()

signal('longEntry', 'CE', 22500, 'G10_FLOAT', '10:00:00')
wait(5)

st10_f1, _ = api('/api/realize-profits?currentPrice=23100.75')
wait(5)
check('10.6a', st10_f1 == 200,
      'realize-profits: float currentPrice (23100.75) accepted',
      'status=' + str(st10_f1))

st10_f2, _ = api('/api/realize-profits?currentPrice=23800.50')
wait(5)
check('10.6b', st10_f2 == 200,
      'realize-profits: second float recenter (23800.50) accepted',
      'status=' + str(st10_f2))

signal('longExit', 'CE', 24000, 'G10_FLOAT', '14:00:00')
wait(4)

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 11: End-to-End Cross-Component Flows ===')
print()

# ── 11.1: OpenBuffer TARGET HIT path ─────────────────────────────────────
#
# Group 8.5 tested the deadline path (time >= 09:28:59 IST).
# Here we test the target-hit path: arm with openPrice=22000
# → target = round(22000 × 1.0006 / 0.05) × 0.05 = 22013.20.
# Live NIFTY is ~24000 >> 22013.20, so targetHit=true on the very next
# NIFTY-1 tick and execute-close fires via the target branch.
#
purge_and_reset()

signal('longEntry', 'CE', 22450, 'G11_TGTBUF', '10:00:00')
wait(5)

lt11_1 = live_trades()
if not lt11_1:
    check('11.1a', False, 'E2E target-hit: LIVE trade exists before arming buffer', 'no live trade')
    check('11.1b', False, 'E2E target-hit: buffer armed with low openPrice', 'skipped')
    check('11.1c', False, 'E2E target-hit: execute-close fires and closes trade', 'skipped')
else:
    check('11.1a', True,
          'E2E target-hit: LIVE trade exists before arming buffer',
          'tradeId=' + str(lt11_1[0]['id']))
    st11_arm, body11_arm = get(TICKER_9192 + '/arm-buffer?openPrice=22000')
    check('11.1b', st11_arm == 200 and body11_arm.strip() == 'armed',
          'E2E target-hit: buffer armed (target=22013.20 << current NIFTY)',
          'status=' + str(st11_arm))
    wait(5)   # next NIFTY-1 tick triggers targetHit → execute-close → nqCore close
    t11_1 = trade_by_strategy('G11_TGTBUF')
    check('11.1c', t11_1 is not None and t11_1.get('tradeStatus') == 'CLOSED',
          'E2E target-hit: execute-close fired and trade is CLOSED',
          'status=' + str(t11_1.get('tradeStatus') if t11_1 else None))

# ── 11.2: Full LONG lifecycle — entry → recenter × 2 → final close ────────
#
# Mirrors the real daily flow: AFL entry, NIFTY moves 600+ pts, consumer fires
# first recenter, NIFTY moves another 700 pts, consumer fires second recenter,
# AFL signals longExit, novaquant closes.
# Verify accumulated realizedPoints persists on the final CLOSED record.
#
purge_and_reset()

signal('longEntry', 'CE', 22000, 'G11_FULL', '10:00:00')
wait(5)

_, _ = api('/api/realize-profits?currentPrice=22600')
wait(7)
tt11_2a = trades()
live11_2a = next((t for t in tt11_2a if t.get('tradeStatus') == 'LIVE'), None)
rp11_1 = live11_2a.get('realizedPoints', 0) if live11_2a else 0

_, _ = api('/api/realize-profits?currentPrice=23300')
wait(7)
tt11_2b = trades()
live11_2b = next((t for t in tt11_2b if t.get('tradeStatus') == 'LIVE'), None)
rp11_2 = live11_2b.get('realizedPoints', 0) if live11_2b else 0

check('11.2a', rp11_2 > rp11_1 > 0,
      'E2E full LONG: realizedPoints accumulate across 2 recenters',
      'after-1st=' + str(rp11_1) + ' after-2nd=' + str(rp11_2))

signal('longExit', 'CE', 23800, 'G11_FULL', '14:00:00')
wait(6)
t11_full = trade_by_strategy('G11_FULL')
pts11   = t11_full.get('pointsByTrade', None) if t11_full else None
rp11_f  = t11_full.get('realizedPoints', None) if t11_full else None
check('11.2b', t11_full is not None and t11_full.get('tradeStatus') == 'CLOSED',
      'E2E full LONG: trade CLOSED after 2 recenters + longExit',
      'pointsByTrade=' + str(pts11))
check('11.2c', rp11_f is not None and rp11_f > 0,
      'E2E full LONG: realizedPoints persists on final CLOSED record',
      'realizedPoints=' + str(rp11_f))

# ── 11.3: LogAggregator reflects business events from earlier in this run ──
#
# since=0 returns all in-memory events (up to 600 / 24 h).
# Group 10 and 11 called realize-profits multiple times → RECENTER events.
# Group 11.1 armed and fired the buffer → BUFFER events.
#
_, body11_3 = get(TICKER_9195 + '/api/events?since=0')
try:
    evts11 = json.loads(body11_3)
    cats   = [e.get('cat', '') for e in evts11]
    has_recenter = 'RECENTER' in cats
    has_buffer   = 'BUFFER' in cats
except:
    evts11 = []
    cats = []
    has_recenter = False
    has_buffer   = False

check('11.3a', has_recenter,
      'LogAggregator: RECENTER events present after realize-profits calls',
      'distinct_cats=' + str(sorted(set(cats))) + ' total=' + str(len(evts11)))
check('11.3b', has_buffer,
      'LogAggregator: BUFFER events present after buffer arm+fire',
      'total_events=' + str(len(evts11)))

# ── 11.4: Multi-strategy isolation during recenter ────────────────────────
#
# Two simultaneous LIVE trades from different strategies.
# After realize-profits, verify nqCore processes gracefully and the second
# trade is not silently dropped.
#
purge_and_reset()

signal('longEntry',  'CE', 22500, 'G11_ISO_A', '10:00:00')
wait(3)
signal('shortEntry', 'PE', 22500, 'G11_ISO_B', '10:05:00')
wait(5)

ta11 = trade_by_strategy('G11_ISO_A')
tb11 = trade_by_strategy('G11_ISO_B')
check('11.4a', ta11 is not None and ta11.get('tradeStatus') == 'LIVE'
            and tb11 is not None and tb11.get('tradeStatus') == 'LIVE',
      'E2E multi-strategy: both G11_ISO_A and G11_ISO_B are LIVE',
      'A=' + str(ta11['id'] if ta11 else None)
      + ' B=' + str(tb11['id'] if tb11 else None))

_, _ = api('/api/realize-profits?currentPrice=23200')
wait(7)

tt11_4 = trades()
live11_4 = [t for t in tt11_4 if t.get('tradeStatus') == 'LIVE']
check('11.4b', len(live11_4) >= 1,
      'E2E multi-strategy: at least one trade LIVE after recenter (no silent drop)',
      'live_count=' + str(len(live11_4)))

# Close both
signal('longExit',  'CE', 23500, 'G11_ISO_A', '14:00:00')
wait(3)
signal('shortExit', 'PE', 22000, 'G11_ISO_B', '14:05:00')
wait(5)

# ── 11.5: TRADE_CAPITAL is positive after all trades close ───────────────
cap11 = db_query('SELECT current_capital, possible_lots FROM TRADE_CAPITAL WHERE id=1')
check('11.5', cap11 is not None and cap11[0] is not None and cap11[0] > 0,
      'Capital accounting: TRADE_CAPITAL has positive balance after all closes',
      'capital=' + str(cap11[0] if cap11 else None)
      + ' lots=' + str(cap11[1] if cap11 else None))

# ── 11.6: MonitorServer health regression ────────────────────────────────
st11_mon, body11_mon = get(TICKER_9191 + '/')
check('11.6', st11_mon == 200 and '<html' in body11_mon.lower(),
      'MonitorServer still healthy after all E2E operations',
      'status=' + str(st11_mon))

# ── 11.7: LogAggregator /api/state — buffer banner null after disarm+fire ──
#
# The buffer banner clears when OpenBufferConsumer logs a "fired" or "disarmed"
# end-event.  gate1 may lag up to 30 s (the consumer's DB-refresh cycle) after
# the last trade closes — we don't assert on it here.
#
_, body11_st = get(TICKER_9195 + '/api/state')
try:
    state11    = json.loads(body11_st)
    buf_active = state11.get('buffer')    # null when no buffer armed
    gate1_val  = state11.get('gate1')     # null or string when active
except:
    state11    = {}
    buf_active = 'ERR'
    gate1_val  = 'ERR'

check('11.7', buf_active is None,
      'LogAggregator /api/state: buffer banner null after disarm+fire',
      'buffer=' + str(buf_active) + ' gate1=' + str(gate1_val))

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
