# nQ-ticker

Low-latency NSE market data feed and trading co-process. Polls the AccelPix REST API every 250ms, publishes ticks to a Chronicle Queue ring buffer, and runs a set of business-logic consumers that integrate tightly with the **novaquant** order-execution service running alongside it.

## What it does

```
AccelPix API  →  Gateway (writer)  →  Chronicle Queue  →  Consumer processes
(REST/HTTPS)      polls 250ms          D:/novaquant/ticks   e.g. StrategyEngine
```

- **Gateway** (`GatewayMain`) is the single writer. It HTTP-polls AccelPix, parses JSON, and appends each tick to Chronicle Queue.
- **Consumers** (`AbstractTickConsumer` subclasses) are separate JVM processes that read from the same queue files. Chronicle handles cursor persistence — consumers resume from the last read position on restart.
- **StrategyEngine** is the example consumer. Currently just prints live LTP to the log.

## Key files

| File | Purpose |
|---|---|
| `src/main/resources/application.properties` | All runtime config — API key, symbols, paths, ports |
| `src/main/resources/logback.xml` | Logging config — console + rolling file under `./logs/` |
| `gateway/AccelPixConfig.java` | Loads properties (bundled + optional external override) |
| `gateway/AccelPixGatewayService.java` | Core poll loop, HTTP client, Chronicle writer, ATM resolution |
| `gateway/AtmSymbolResolver.java` | Maps NIFTY LTP → current ATM CE/PE option symbol |
| `gateway/GatewayMain.java` | Entry point for the gateway process |
| `gateway/Launcher.java` | Self-relaunch trampoline; spawns all 5 JVM processes |
| `consumer/AbstractTickConsumer.java` | Base class — Chronicle tailer + cursor persistence |
| `consumer/SqliteTickWriter.java` | Writes all ticks to SQLite (batched), hosts MonitorServer |
| `consumer/ProfitRecenterConsumer.java` | Gate 1 + Gate 2 liquidity sentinel |
| `consumer/OpenBufferConsumer.java` | 9:15 AM buffered long-exit — arms via `/arm-buffer` |
| `consumer/RolloverTriggerConsumer.java` | Daily 14:47 IST rollover check |
| `consumer/AmiBrokerFeedConsumer.java` | Serves the AmiBroker data plugin on 127.0.0.1:9193 (see below) |
| `abfeed/` | The AmiBroker feed's parts: TCP server, bar building, read-only replay from the tick DB |
| `monitor/MonitorServer.java` | Live tick dashboard (NIFTY/CE/PE) at port 9191 |
| `monitor/LogAggregatorService.java` | Tails both log files, serves mobile event timeline at 9195 |
| `model/QuoteResponse.java` | Jackson DTO mapping AccelPix JSON fields |
| `model/TickData.java` | Flat primitive struct written to/read from Chronicle (zero GC) |

## Configuration

### application.properties

Bundled inside the jar. On the VM, place an external `application.properties` **in the JVM's current working directory** (i.e. wherever you `cd` before running `java -jar ...`) to override any values — only the keys you want to change need to be in the external file; others fall back to bundled defaults. The code path is `new File("application.properties")` in `AccelPixConfig.load()`, which resolves against the CWD.

```properties
# AccelPix API
accelpix.api.base.url=https://apidata.accelpix.in
accelpix.api.key=<your key>
accelpix.symbols=NIFTY-1          # comma-separated, max 20 on the plan
accelpix.poll.interval.ms=250
accelpix.http.timeout.ms=2000
gateway.dedup.enabled=false       # true = change-only publishing (push-feed rehearsal)
gateway.feed.mode=poll            # poll = REST every 250ms | push = AccelPix SignalR stream

# SQLite (written by SqliteTickWriter; read by several consumers)
sqlite.db.path=D:/Softwares/sqlite/nifty_ticks.db
signals.db.path=D:/Softwares/sqlite/signals.db

# novaquant integration
novaquant.url=http://localhost:8080

# Ports
monitor.port=9191                 # MonitorServer tick dashboard
open.buffer.port=9192             # OpenBufferConsumer /arm-buffer endpoint
ab.feed.port=9193                 # AmiBrokerFeedConsumer, 127.0.0.1 only
log.aggregator.port=9195          # LogAggregatorService mobile dashboard

# Log aggregator (tailed files)
log.aggregator.nq.path=D:/projects/nQ-ticker/logs/gateway.log
log.aggregator.nv.path=D:/projects/novaquant/logs/novaquant-app.log
```

The API key is gitignored (`application.properties` itself is ignored; commit only `application.properties.template`).

## Build & Run

Requires Java 25 and Maven 3.x. (The `Launcher` re-exec passes `--sun-misc-unsafe-memory-access` / `--enable-native-access`, which only exist on JDK 24+, so the app will not start on older JDKs.)

```bash
cd C:/novaquant/nq-ticker
mvn clean package
```

Output: `target/nq-ticker-1.0.0.jar` (fat jar, all deps bundled)

## Run

```bash
cd D:/projects/nQ-ticker
java -jar target/nq-ticker-1.0.0.jar
```

`Launcher` embeds the `--add-opens` JVM flags Chronicle needs, and sets `-Duser.timezone=Asia/Kolkata` on all child JVMs. No extra flags required.

Logs: `D:/projects/nQ-ticker/logs/gateway.log` (rolling daily, 30-day retention)

Queue: `D:/novaquant/ticks` (Chronicle memory-mapped files)

## AccelPix JSON field mapping

AccelPix uses non-standard field names. Actual mapping confirmed from live API:

| AccelPix field | Meaning | Mapped to |
|---|---|---|
| `tkr` | symbol | `symbol` |
| `pr` | last traded price | `ltp` |
| `bp` | best bid price | `bid` |
| `ap` | best ask price | `ask` |
| `op` | open | `open` |
| `hp` | high | `high` |
| `lp` | low | `low` |
| `cp` | previous close | `close` |
| `vol` | volume | `volume` |
| `oi` | open interest | `oi` |

## Chronicle Queue notes

- **One writer rule**: only `AccelPixGatewayService` may create an `ExcerptAppender`. Never in a consumer.
- Roll cycle: `FAST_HOURLY` — new queue file every hour.
- On Linux production, point `QUEUE_PATH` to `/dev/shm/novaquant/ticks` (RAM-backed tmpfs) for lowest latency.
- Consumer cursor position is persisted by `consumerId()`. Restart-safe — no ticks lost.
- On every tick `onTick()` is called with a **reused** `TickData` instance — do not hold references across calls.
- **No cadence assumptions**: consumers must work whether ticks arrive every 250ms or sparsely (the gateway may become change-only/push-fed). Time-based logic (deadlines, staleness) goes in `onTimer(nowMs)` (fires ~every 250ms regardless of data), never in `onTick()`.
- **Heartbeats**: the gateway writes a `__HB__` record (~1/s; `ltp`=1 upstream OK, 0 failing, `tsm`=wall ms). The base class consumes them — they never reach `onTick()` — and derives feed health: `onFeedStatus(up, nowMs)` fires on transitions, `isFeedUp()` reads current state. Feed down = pipeline broken, **not** market quiet; while down, silence carries no information (don't treat quiet symbols as stale/illiquid).
- **Timestamps**: queue field `ts` is `System.nanoTime()` (interval math only). `tsm` (written last, for old-record compatibility) is gateway wall-clock epoch-ms → `TickData.timestampMs`; on pre-`tsm` records the base class falls back to consume-time. Use `timestampMs`, don't stamp `currentTimeMillis()` in consumers.

## Gateway details (`AccelPixGatewayService`)

- HTTP `GET /quote?symbols=...` every 250ms using OkHttp (with a trust-all SSL context — AccelPix uses a cert not in the default JDK trust store).
- Symbols tracked dynamically:
  - `NIFTY-1` (futures, always)
  - The current **ATM CE + PE** (resolved from NIFTY-1 LTP on each tick via `AtmSymbolResolver`)
  - Any **live position symbols** (CE/PE legs from `WEEKLY_ORDER_BOOK` JOIN `TRADE` WHERE `LIVE`)
- ATM strike is recomputed on every NIFTY-1 tick; new CE/PE added to the poll set the moment strike changes.
- Live position symbols refreshed every 30 seconds from signals.db.
- Logs appear at DEBUG (muted by default) to avoid per-tick noise.
- **Change-only publishing** (`gateway.dedup.enabled=true`): a tick is written to Chronicle only when its payload differs from the last published one for that symbol (`TickDeduper`). A symbol's first quote always publishes (snapshot — `ProfitRecenterConsumer` relies on every armed leg getting at least one observation), dropped-then-re-added symbols snapshot afresh, heartbeats keep flowing, and the ATM check still runs on every NIFTY quote. Stats logged once a minute ("Dedup: published X, suppressed Y"). This emits the exact shape a future push feed would — the dress rehearsal before swapping the transport to the AccelPix websocket.

### Push feed (`gateway.feed.mode=push`)

AccelPix's SignalR stream (`wss://{host}/api/fda/apidata/stream?api_token=...`, protocol confirmed from their pix-apidata client) replaces REST polling; consumers see the identical queue contract.

- `PushFeedClient` — transport only: connects (skip-negotiate, websocket), reconnects forever with 2s→30s backoff, resubscribes the full symbol set after every (re)connect (the server answers with `_t`/`_b`/`_r` snapshots, then streams `t` trades, `b` best bid/ask, `f` ref updates via `SubscribeAll`/`UnsubscribeAll`). Events are handed off on the SignalR thread into a bounded queue.
- `PushStateMerger` — folds partial events into one full per-symbol snapshot (trade → ltp/vol/oi, best → bid/ask, refs → OHLC enrich-only). Trades and best updates publish; a best before the first trade is held until an LTP exists.
- The writer thread (`accelpix-push-writer`) drains the queue and writes — **one-writer rule unchanged**. Push mode always dedups (resubscription snapshots that changed nothing are suppressed). ATM resolution and the 30s position-symbol refresh work exactly as in poll mode; symbol-set changes also drive stream subscribe/unsubscribe.
- Heartbeat `upstream` = SignalR connection state. Feed `time` values (seconds since 1980, zone-naive) are ignored; `tsm` is stamped at arrival, like poll time was.
- Not yet implemented: `TicksHistory` backlog recovery after reconnect — a gap during an outage is absent from the queue/SQLite (consumers re-base on feed recovery; ab-feed replay bars have a hole). REST poll mode remains the fallback via one config flip.

## ProfitRecenterConsumer — two-gate liquidity sentinel

Protects against **deep ITM illiquidity** when a large NIFTY move pushes a CE/PE position far ITM. At that point spreads explode and market depth dries up — exactly the wrong moment to try to close. This consumer fires a pre-emptive recenter (close at current prices, reopen at new ATM) **before** illiquidity becomes severe.

### Gate 1 — Profit threshold (NIFTY-1 ticks)
- Computes `profit = ltp - entryPrice` (LONG) or `entryPrice - ltp` (SHORT) on every NIFTY-1 tick.
- Opens only when `profit > 500pts`.
- Baseline: `lastRecenterLtp` (in-memory) if set, else `cachedEntryPrice` from signals.db.
- signals.db refreshed every 30s (`TRADE` WHERE `TRADE_STATUS='LIVE'`).

### Gate 2 — Liquidity state machine (CE/PE ticks)

Runs only when Gate 1 is open. Classifies each live leg into one of five states (priority order):

| State | Condition | Action |
|---|---|---|
| `SPREAD_EXPLODING` | spread increased >1% across last 5 ticks | Fire immediately (pre-emptive) |
| `LTP_STALE_NO_BOOK` | LTP stale >10s AND bid/ask stale | Fire immediately (true illiquidity) |
| `SPREAD_WIDE` | spread ≥2% continuously for >30s | Fire after confirmation |
| `LTP_STALE_BOOK_PRESENT` | LTP stale but book updating | Wait (market repricing) |
| `LIQUID` | all normal | No action |

### On fire — `callRealizeProfits(niftyLtp)`
- `GET {novaquant.url}/api/realize-profits?currentPrice={niftyLtp}`
- Sets `lastRecenterLtp = niftyLtp` (new baseline effective immediately — doesn't wait for DB refresh)
- Forces DB refresh on next tick
- Resets `gate1Open = false`
- 10-minute cooldown before next fire
- `AtomicBoolean recenterInFlight` prevents concurrent HTTP calls

### Guards
- Market hours only: 09:15–15:20 IST
- **Open-settle window**: Gate 2 is suppressed before 09:25 IST — at open on a gap-up day, wide spreads and stale LTPs are normal price discovery, not illiquidity. Firing here would execute into the worst possible conditions.
- Skips rollover window: 14:44–14:50
- Before each fire, re-queries `TRADE_STATUS='LIVE'` from signals.db — aborts if trade was closed by novaquant in the last 30s (between cache refresh and fire).

## OpenBufferConsumer — 9:15 AM long-exit buffer

Backtest-validated: buffering long exits for ~14 minutes (or until a 0.06% upside target is hit) beats immediate open exit by ~2.31 pts/trade across 60 trades.

### Flow
1. AFL fires longExit at 9:15 → novaquant detects the 9:15 timestamp.
2. novaquant calls `GET http://localhost:9192/arm-buffer?openPrice={open}`.
3. Consumer arms: `target = round(openPrice × 1.0006 / 0.05) × 0.05`.
4. Two independent exit paths:
   - Target hit (event-driven, in `onTick`): NIFTY-1 `ltp >= target` → fire `/api/execute-close`
   - Deadline (clock-driven, in `onTimer`): at/after 09:28:59 IST → fire `/api/execute-close` with the **last-known** NIFTY LTP, no tick needed. If no price has been seen yet, fires on the first one that arrives.
5. novaquant's `/api/execute-close` closes the trade directly.

Short exits are never buffered — novaquant closes them immediately without involving this consumer.

## RolloverTriggerConsumer — daily 14:47 IST check

- Scheduled once per day; not tick-driven.
- Reads `rollover_day` from `SYMBOL` table in signals.db.
- If today matches, reads latest NIFTY-1 LTP from nifty_ticks.db and calls `GET /api/rollover-trigger?currentPrice={ltp}`.
- Reschedules for the next day regardless of outcome.

## LogAggregatorService — mobile event dashboard

A log-tailing dashboard that aggregates business events from **both** nQ-ticker and novaquant log files into a single mobile-optimised timeline. Port `9195`.

### How it works
- Two tailer threads (`log-tailer-nq`, `log-tailer-nv`) read each log file incrementally (`RandomAccessFile`, 250ms poll).
- Handles log rotation automatically (detects file shrink/restart).
- Each line is matched against a curated pattern list — only meaningful business events are extracted; raw log noise is discarded.
- Events from both files are merged chronologically by parsed timestamp.
- Last 24h or 600 events kept in memory; pruned on each insert.

### Categories
`GATEWAY`, `RECENTER`, `LIQUIDITY`, `BUFFER`, `ROLLOVER`, `SIGNAL`, `TRADE`, `ORDER`, `SYMBOL`, `SYSTEM`, `CRITICAL`.

### Active-state banners
The dashboard shows pulsing banners at the top whenever the system is in a **waiting** state spanning the two apps:

- **Gate 1 Open** — recenter monitoring liquidity on CE/PE
- **Buffer Active** — nQ monitoring NIFTY for target or 09:28:59 deadline
- **Realizing Profits** — novaquant mid-recenter (close + reopen)

Banners are derived from paired start/end events and clear automatically.

### Symbol header
Top of the dashboard shows live config read directly from signals.db `SYMBOL` table:

```
thisWeek: NIFTY26JAN  |  rollover: NIFTY26FEB  |  rolloverDay: 2026-01-30
```

`rollover_day` is stored as epoch-ms in the DB; formatted to `yyyy-MM-dd` IST for display.

### HTTP endpoints
- `GET /` — mobile dashboard (dark theme, responsive)
- `GET /api/events?since={ts}&cat={cat}` — JSON events, incremental
- `GET /api/state` — active banner state
- `GET /api/symbols` — thisWeek/rollover/rolloverDay from signals.db

### Access
- On the host: `http://localhost:9195`
- On phone (same WiFi): `http://<machine-ip>:9195`
- VM: open port 9195 in firewall, then `http://<vm-ip>:9195`

No native mobile app — it's a responsive web page. Auto-refreshes state+events every 2s, symbols every 30s.

## AmiBrokerFeedConsumer — feed for the AmiBroker data plugin

Launcher mode `ab-feed`. The native AmiBroker plugin (separate repo `accelpix-ab-bridge`) connects to `127.0.0.1:9193` and builds 1-minute bars so AmiBroker charts stay continuous. The wire contract is the plugin's `plugin/protocol.h`; nqTicker is the server.

- **Live**: every tick from the Chronicle queue is stamped with the wall clock on consumption and sent as a `T` line to each client subscribed to its symbol. A heartbeat `H` goes out every 5 s.
- **Replay**: on `S,<symbol>,<sinceMs>` the consumer reads `nifty_ticks.db` **read-only**, one IST day per query (bounded on `idx_sym_ts`), builds 1-minute bars by the plugin's rules (`MinuteBarBuilder`, a port of the plugin's `bars.cpp`) and sends `B` lines, then `E`. At most 10 days back.
- **No hole between replay and live**: the last 60 s of ticks per symbol are kept in memory and sent after `E`, covering what `SqliteTickWriter` had not committed yet. Overlap is harmless (the plugin ignores ticks it already has); a hole is not.
- **Starts from the end of the queue** (`startFromEnd()` in `AbstractTickConsumer`), unlike the other consumers: a backlog must never go out as live ticks. What was missed is replayed from the database.
- `onTick` only copies the tick into per-client bounded queues. A client that falls behind is disconnected and reconnects.
- Not part of trading: if it fails (e.g. port busy) only this process exits.

Tests: `mvn test` covers bar building, replay and the protocol. `AbFeedHarness` (test sources) plus `src/test/python/ab_feed_check.py` run it end to end on a scratch queue and test database.

## MonitorServer — live tick dashboard

Embedded inside `SqliteTickWriter` (port 9191). Three-column layout: NIFTY-1 | ATM CE | ATM PE. Each column shows live LTP, volume, OI, and the last 50 ticks. Status badges for streaming health and DB coverage for today. The LIVE/DISCONNECTED badge reports **heartbeat-derived pipeline health** (`isFeedUp()` from the hosting consumer), never the age of the last data tick — a quiet market is not a disconnect. Feed UP/DOWN transitions also appear on the LogAggregator timeline (CRITICAL/SYSTEM, surfaced once via sqlite-writer's log line).

## Integration points with novaquant

| Direction | Endpoint | Purpose |
|---|---|---|
| nQ → nv | `/api/realize-profits?currentPrice=` | Fired by ProfitRecenterConsumer |
| nQ → nv | `/api/execute-close?currentPrice=` | Fired by OpenBufferConsumer on target hit / deadline |
| nQ → nv | `/api/rollover-trigger?currentPrice=` | Fired by RolloverTriggerConsumer at 14:47 |
| nv → nQ | `GET :9192/arm-buffer?openPrice=` | Arms OpenBufferConsumer at 9:15 long exit |

Shared SQLite databases:
- `nifty_ticks.db` — written by `SqliteTickWriter`, read by `RolloverTriggerConsumer`
- `signals.db` — **owned by novaquant**; nQ-ticker reads `TRADE`, `WEEKLY_ORDER_BOOK`, `SYMBOL` tables read-only

## Adding a new tick consumer

```java
public class MyConsumer extends AbstractTickConsumer {
    @Override protected String consumerId() { return "my-consumer"; }
    @Override protected long pauseNanos() { return PAUSE_1MS; }
    @Override protected void onTick(TickData tick) {
        // your logic here — keep non-blocking
    }
    public static void main(String[] args) throws InterruptedException {
        try (MyConsumer c = new MyConsumer()) {
            c.start();
            Runtime.getRuntime().addShutdownHook(new Thread(c::stop));
            Thread.currentThread().join();
        }
    }
}
```

To have it auto-start under `java -jar`, add a mode branch in `Launcher`:

```java
case "my-consumer" -> MyConsumer.main(args);
```
and spawn a `Process` for it alongside the others.
