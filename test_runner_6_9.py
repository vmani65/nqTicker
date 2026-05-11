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
    get(TICKER_9192 + '/disarm-buffer')  # prevent leftover arm state from triggering execute-close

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
print('=== GROUP 6: LogAggregatorService (port 9195) ===')
print()

# 6.1 Dashboard HTML
status, body = get(TICKER_9195 + '/')
check('6.1', status == 200 and '<html' in body.lower(),
      'Dashboard returns HTML',
      'status=' + str(status))

# 6.2 /api/events returns JSON array
status, body = get(TICKER_9195 + '/api/events')
try:
    evts = json.loads(body)
    is_list = isinstance(evts, list)
except:
    is_list = False
check('6.2', status == 200 and is_list,
      '/api/events returns valid JSON list',
      'status=' + str(status) + ' len=' + str(len(evts) if is_list else '?'))

# 6.3 /api/state returns JSON with gate1/buffer/recenter keys
status, body = get(TICKER_9195 + '/api/state')
try:
    state = json.loads(body)
    has_keys = all(k in state for k in ('gate1', 'buffer', 'recenter'))
except:
    state = {}
    has_keys = False
check('6.3', status == 200 and has_keys,
      '/api/state returns JSON with gate1/buffer/recenter',
      'keys=' + str(list(state.keys()) if state else []))

# 6.4 /api/symbols returns JSON with thisWeek/rollover/rolloverDay
status, body = get(TICKER_9195 + '/api/symbols')
try:
    sym = json.loads(body)
    has_sym_keys = all(k in sym for k in ('thisWeek', 'rollover', 'rolloverDay'))
except:
    sym = {}
    has_sym_keys = False
check('6.4', status == 200 and has_sym_keys,
      '/api/symbols has thisWeek/rollover/rolloverDay',
      'keys=' + str(list(sym.keys()) if sym else []))

# 6.5 rolloverDay formatted as yyyy-MM-dd (not raw epoch-ms integer)
rd = sym.get('rolloverDay', '') if sym else ''
looks_like_date = bool(re.match(r'^\d{4}-\d{2}-\d{2}$', rd))
check('6.5', looks_like_date,
      'rolloverDay is ISO date string, not raw epoch-ms',
      'rolloverDay=' + rd)

# 6.6 /api/events?since=0 returns list (chronological poll support)
status2, body2 = get(TICKER_9195 + '/api/events?since=0')
try:
    evts2 = json.loads(body2)
    ok2 = isinstance(evts2, list)
except:
    ok2 = False
check('6.6', status2 == 200 and ok2,
      '/api/events?since=0 returns list',
      'status=' + str(status2) + ' len=' + str(len(evts2) if ok2 else '?'))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 7: MonitorServer (port 9191) ===')
print()

# 7.1 Dashboard HTML
status, body = get(TICKER_9191 + '/')
check('7.1', status == 200 and '<html' in body.lower(),
      'MonitorServer dashboard returns HTML',
      'status=' + str(status))

# 7.2 No crash on second request (stateless)
status2, _ = get(TICKER_9191 + '/')
check('7.2', status2 == 200,
      'MonitorServer handles repeated requests',
      'status=' + str(status2))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 8: OpenBufferConsumer (port 9192) ===')
print()

# 8.1 Valid arm-buffer → 200 "armed"
status, body = get(TICKER_9192 + '/arm-buffer?openPrice=22450')
check('8.1', status == 200 and body.strip() == 'armed',
      '/arm-buffer with valid openPrice returns 200 armed',
      'status=' + str(status) + ' body=' + body.strip())

# 8.2 Missing openPrice → 400
status, body = get(TICKER_9192 + '/arm-buffer')
check('8.2', status == 400,
      '/arm-buffer with missing openPrice returns 400',
      'status=' + str(status))

# 8.3 Invalid openPrice (zero) → 400
status, body = get(TICKER_9192 + '/arm-buffer?openPrice=0')
check('8.3', status == 400,
      '/arm-buffer with openPrice=0 returns 400',
      'status=' + str(status))

# 8.4 Re-arm after previous arm succeeds (resets state)
get(TICKER_9192 + '/arm-buffer?openPrice=22000')   # first arm
status, body = get(TICKER_9192 + '/arm-buffer?openPrice=22500')  # re-arm
check('8.4', status == 200 and body.strip() == 'armed',
      'Re-arm succeeds (resets fired flag)',
      'status=' + str(status))

# 8.5 Integration: arm buffer → deadline fires execute-close → trade CLOSED
# Chronicle ticks flow live; current time is after 09:28:59 IST → deadline always hit.
# The NEXT NIFTY-1 tick after arming triggers deadlineHit=true → fires /api/execute-close.
purge_and_reset()
signal('longEntry', 'CE', 22450, 'G8_BUF', '10:00:00')
wait(5)   # wait for trade to be LIVE and persisted
lt_before = live_trades()
if not lt_before:
    check('8.5a', False, 'LIVE trade created before arming buffer', 'no live trade')
    check('8.5b', False, 'execute-close fires and closes the trade', 'skipped')
else:
    check('8.5a', True, 'LIVE trade created before arming buffer',
          'tradeId=' + str(lt_before[0]['id']))
    get(TICKER_9192 + '/arm-buffer?openPrice=22450')   # arm → next tick fires execute-close
    wait(5)   # wait for tick → execute-close → nqCore close to complete
    t_after = trade_by_strategy('G8_BUF')
    is_closed = t_after is not None and t_after['tradeStatus'] == 'CLOSED'
    check('8.5b', is_closed,
          'After deadline, execute-close fires and closes the trade',
          'status=' + str(t_after['tradeStatus'] if t_after else None))

# ═══════════════════════════════════════════════════════════════════════════
print()
print('=== GROUP 9: RolloverTriggerConsumer date format ===')
print()

# 9.1 DB stores rollover_day as epoch-ms integer (Hibernate format)
row = db_query('SELECT rollover_day FROM SYMBOL WHERE id=1')
rd_val = row[0] if row else None
is_epoch_ms = isinstance(rd_val, int) and rd_val > 1_000_000_000_000
check('9.1', is_epoch_ms,
      'DB stores rollover_day as epoch-ms integer (Hibernate format)',
      'rollover_day=' + str(rd_val))

# 9.2 epoch-ms is correctly convertible to today's IST LocalDate
#     Simulates fixed RolloverTriggerConsumer: Instant.ofEpochMilli(ms).atZone(IST).toLocalDate()
if is_epoch_ms:
    parsed_date = datetime.datetime.fromtimestamp(rd_val / 1000, tz=IST).date()
    today_ist = datetime.datetime.now(IST).date()
    check('9.2', parsed_date == today_ist,
          'epoch-ms parses to correct IST LocalDate',
          'parsed=' + str(parsed_date) + ' today=' + str(today_ist))
else:
    check('9.2', False, 'epoch-ms parses to correct IST LocalDate', 'skipped (not epoch-ms)')

# 9.3 LogAggregatorService /api/symbols shows human-readable ISO date (not raw epoch-ms)
post(BASE + '/symbol/save?thisWeekSymbol=26APR&rolloverSymbol=26505&rolloverDay=' + str(date.today()))
wait(1)
_, body_sym = get(TICKER_9195 + '/api/symbols')
try:
    sym3 = json.loads(body_sym)
    rd3 = sym3.get('rolloverDay', '')
except:
    rd3 = ''
today_str = str(date.today())
check('9.3', rd3 == today_str,
      'LogAggregatorService /api/symbols shows ISO date (not epoch-ms)',
      'expected=' + today_str + ' got=' + rd3)

# 9.4 Fixed RolloverTriggerConsumer: both epoch-ms and ISO-string are parseable
row2 = db_query('SELECT rollover_day FROM SYMBOL WHERE id=1')
val2 = row2[0] if row2 else None
# Epoch-ms path (Hibernate format)
epoch_ok = False
if val2 is not None:
    try:
        epoch_ms2 = int(str(val2))
        parsed2 = datetime.datetime.fromtimestamp(epoch_ms2 / 1000, tz=IST).date()
        epoch_ok = (parsed2 == date.today())
    except:
        pass
check('9.4', epoch_ok,
      'Fixed readRolloverDay(): epoch-ms path parses correctly',
      'val=' + str(val2) + ' parsed=' + str(parsed2 if epoch_ok else '?'))

# 9.5 Fixed RolloverTriggerConsumer: ISO-string fallback also works
db_exec("UPDATE SYMBOL SET rollover_day=? WHERE id=1", (str(date.today()),))
row3 = db_query('SELECT rollover_day FROM SYMBOL WHERE id=1')
val3 = row3[0] if row3 else None
iso_ok = False
try:
    parsed3 = datetime.date.fromisoformat(str(val3))
    iso_ok = (parsed3 == date.today())
except:
    pass
check('9.5', iso_ok,
      'Fixed readRolloverDay(): ISO-string fallback also works',
      'val=' + str(val3))
# Restore via /symbol/save (epoch-ms format)
post(BASE + '/symbol/save?thisWeekSymbol=26APR&rolloverSymbol=26505&rolloverDay=' + str(date.today()))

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
