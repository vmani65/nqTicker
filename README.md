# nqTicker — Low-Latency Market Data & Trading Co-Process

[![Build](https://github.com/vmani65/nqTicker/actions/workflows/build.yml/badge.svg?branch=master)](https://github.com/vmani65/nqTicker/actions/workflows/build.yml)
![Java](https://img.shields.io/badge/Java-25%20LTS-1e6cb3?logo=openjdk&logoColor=white)
![Chronicle Queue](https://img.shields.io/badge/Chronicle%20Queue-2026.9-6aa84f)

**A low-latency NSE market-data pipeline and trading co-process in Java, built on Chronicle Queue with a zero-allocation hot path.**

nqTicker ingests live NIFTY futures and options quotes, publishes them to a memory-mapped ring buffer, and runs a fleet of isolated consumer processes that make real trading decisions — liquidity-aware profit recentering, buffered open exits, and expiry rollover — against a live order-execution service. It runs unattended through every NSE session.

The upstream feed is either a 250 ms REST poll or the vendor's SignalR websocket stream, selected by one config key (`gateway.feed.mode=poll|push`) — the queue contract is identical either way. This is not an exchange-colocated tick-to-trade system, but everything downstream of ingest is engineered as if it were: consumers are **cadence-agnostic** (no logic assumes ticks arrive on any schedule), feed liveness travels in-band as heartbeat records, and time-based decisions run on clocks, never on tick arrival.

---

## Design principles

| Principle | How it shows up here |
|---|---|
| **Single-writer** | Exactly one `ExcerptAppender` exists in the whole system — the gateway. Consumers only tail. No contention, no coordination, no locks on the data path. |
| **Zero allocation on the hot path** | One `TickData` flat-primitive struct per process, reset and reused for every tick. No per-tick objects, no boxing, no GC pressure where latency matters. |
| **Mechanical sympathy** | Chronicle Queue memory-mapped files for IPC — consumers read the producer's writes through the page cache, no sockets, no serialization frameworks, no broker. On Linux the queue lives on `/dev/shm` (tmpfs). |
| **Process isolation** | Seven JVMs: gateway, SQLite persister, three strategy consumers, AmiBroker feed server, log aggregator. A consumer crash cannot stall the feed; a feed restart cannot corrupt a consumer. Supervisor tears everything down if the writer dies. |
| **Deterministic recovery** | Named tailers persist cursor position per consumer. Kill -9 any process, restart it, and it resumes from the exact tick it last read — no gaps, no replays. Consumers that make trading calls instead start from the end of the queue: a replayed backlog must never supply the "current" price. |
| **No cadence assumptions** | Ticks carry data, clocks carry time, health is explicit. The gateway writes a heartbeat record (~1/s) carrying upstream state; the consumer base class turns it into `isFeedUp()`/`onFeedStatus()` and drives an `onTimer()` callback that fires with or without data. Deadlines and staleness escalate even when a symbol stops ticking — which is exactly when illiquidity logic is needed most. |
| **Tuned, not default, JVMs** | The launcher is a self-relaunch trampoline: it re-execs itself with per-role heap ceilings (64–256 MB), G1 with periodic idle uncommit, and Chronicle's module flags — so `java -jar` always lands on a tuned process tree, never JVM defaults. |
| **Latency-tiered consumption** | Consumers choose their wait strategy: `Thread.onSpinWait()` busy-spin for decision paths, 100 µs or 1 ms `parkNanos` for dashboards and persistence. Latency budget is explicit per consumer. |

---

## Architecture

```
                 ┌──────────────────────────────────────────────────────────┐
                 │                      supervisor (Launcher)               │
                 └──────────────────────────────────────────────────────────┘
AccelPix ───────► Gateway ──► Chronicle Queue ──┬──► SqliteTickWriter ──► nifty_ticks.db + MonitorServer :9191
 REST 250ms poll (sole writer)  (mmap ring,     ├──► ProfitRecenterConsumer ──► novaquant /api/realize-profits
 or SignalR push    + __HB__     FAST_HOURLY)   ├──► OpenBufferConsumer     ──► novaquant /api/execute-close
                   heartbeats                   ├──► RolloverTriggerConsumer ─► novaquant /api/rollover-trigger
                                                └──► AmiBrokerFeedConsumer ──► AmiBroker data plugin :9193

                 LogAggregatorService :9195 — tails both apps' logs, mobile event timeline
```

- **Gateway** ingests AccelPix quotes — REST polling or the SignalR stream (`PushFeedClient` + `PushStateMerger`, which folds partial trade/book/refs events into full snapshots) — and appends each tick as a flat wire record, stamped with poll-time wall clock. It dynamically manages the symbol set: NIFTY-1 always, plus the current **ATM CE/PE** (strike re-resolved on every NIFTY tick as price crosses 50-point boundaries) and any **live position legs** (refreshed from the execution service's SQLite every 30 s). With `gateway.dedup.enabled` (always on in push mode) it publishes **change-only**: unchanged payloads are suppressed, every newly tracked symbol still gets one snapshot, and a once-a-minute stats line reports published vs. suppressed.
- **Consumers** are independent JVM processes extending `AbstractTickConsumer` — Chronicle tailer, reusable struct, dedicated max-priority thread, pluggable pause strategy.
- **novaquant** (separate service, same host) owns order execution. nqTicker triggers it over localhost HTTP and reads its signals database read-only.

---

## The interesting part: market-microstructure logic

### ProfitRecenterConsumer — a two-gate liquidity sentinel

The real risk in holding short-dated NIFTY options through a large move isn't direction — it's that a deep-ITM leg becomes **unquotable** exactly when you need to close it. Spreads explode, the book thins, and a market order gets filled at garbage. This consumer fires a pre-emptive recenter (close at current prices, reopen at the new ATM) *before* illiquidity turns severe.

- **Gate 1 (profit arm):** open profit vs. the entry (or last-recenter) baseline, evaluated on the clock from the last-known NIFTY price. Opens only beyond +500 pts — recentering is expensive, so it must be earned.
- **Gate 2 (liquidity state machine):** once armed, CE/PE ticks only *record* observations; classification and firing run from a ~250 ms timer. The distinction matters: a truly illiquid leg stops producing ticks, so tick-driven evaluation would go blind at exactly the wrong moment. Five states, in priority order:

| State | Signal | Action |
|---|---|---|
| `SPREAD_EXPLODING` | spread widening >1% within the last 5 s | fire immediately (pre-emptive) |
| `LTP_STALE_NO_BOOK` | LTP stale >10 s **and** bid/ask stale | fire immediately (true illiquidity) |
| `SPREAD_WIDE` | spread ≥2% sustained >30 s | fire after confirmation |
| `LTP_STALE_BOOK_PRESENT` | LTP stale but book updating | wait — market is repricing, not dead |
| `LIQUID` | normal | nothing |

The distinction between the last three states matters: a stale LTP with a live book is price discovery, not distress. Treating them the same would fire into normal repricing.

Operational guards: market-hours window, a 09:15–09:25 **open-settle suppression** (gap-day opening spreads look exactly like illiquidity and firing into the opening auction is the worst possible execution), the daily rollover window is skipped, a 10-minute cooldown, an in-flight atomic latch against double-fires, and a last-moment re-check that the position is still `LIVE` before any order is triggered. Firing also requires the feed to be **up** (heartbeat-derived): when the pipeline is broken, silence carries no liquidity information, and on recovery every staleness clock re-bases so a reconnect must earn a fresh stale window before it may fire.

### OpenBufferConsumer — buffered 09:15 long exits

Backtest over 60 trades showed that exiting longs at the open costs ~2.31 pts/trade versus holding for a 0.06% upside target with a hard 09:28:59 deadline. When the execution service detects a 09:15 long-exit signal, it arms this consumer over HTTP. Two independent exit paths: target-hit is event-driven (checked on each NIFTY tick), while the deadline is clock-driven — it fires from the timer with the **last-known** price, so a quiet feed at 09:29 cannot delay a mandatory exit. Short exits are never buffered — asymmetry is deliberate.

### RolloverTriggerConsumer — expiry management

Once daily at 14:47 IST, checks the configured rollover day and, when due, triggers the weekly rollover in the execution service with the latest traded price. Decoupled from the tick path entirely.

### AmiBrokerFeedConsumer — charting feed

Serves the native AmiBroker data plugin on `127.0.0.1:9193` so charts stay continuous: live ticks stream from the queue, and on connect the plugin's gap is backfilled as 1-minute bars rebuilt from the tick database (read-only, one IST day per query), by the same rules the plugin itself uses. The last 60 s of ticks are kept in memory so there is never a hole between replay and live. Not part of trading — if it dies, nothing else cares.

---

## Observability

- **MonitorServer (`:9191`)** — live three-column dashboard (NIFTY-1 / ATM CE / ATM PE): LTP, volume, OI, last 50 ticks, DB-coverage badge, and a LIVE/DISCONNECTED badge driven by **heartbeat-derived pipeline health**, never by the age of the last data tick — a quiet market is not a disconnect, and a dead gateway is not "live" just because old ticks are replaying.
- **LogAggregatorService (`:9195`)** — tails both nqTicker's and novaquant's logs, extracts business events into a merged chronological timeline (mobile-friendly), and derives **active-state banners** (Gate 1 open / buffer armed / recenter in flight) from paired start/end events. Feed outages surface as CRITICAL timeline events. Built for checking system state from a phone during market hours.
- Per-tick logging is DEBUG-only; WARN-level noise (HTTP errors, empty quotes) is rate-limited to one summary line per minute so a bad hour doesn't produce a million-line log. Appenders are async and `neverBlock` — logging can drop lines, never stall a decision thread.

---

## Stack

Java 25 (current LTS) · Chronicle Queue 2026.9 · OkHttp · Microsoft SignalR client · Jackson · SQLite (xerial) · SLF4J/Logback · JUnit 5 (tests run against real scratch Chronicle queues with fake clocks) · Maven shade (single fat jar)

## Build & run

```bash
mvn clean package          # requires JDK 25 and Maven 3.x
java -jar target/nqTicker-2026.06.jar
```

That's the entire deployment. The launcher re-execs itself with tuned flags, spawns all seven processes, and supervises them. Configuration lives in `application.properties` (bundled defaults; drop an override file in the working directory to change any key — the API key is never committed).

```properties
accelpix.symbols=NIFTY-1
accelpix.poll.interval.ms=250
gateway.feed.mode=poll            # poll = REST every 250ms | push = AccelPix SignalR stream
gateway.dedup.enabled=false       # true = change-only publishing (push mode always dedups)
sqlite.db.path=D:/Softwares/sqlite/nifty_ticks.db
signals.db.path=D:/Softwares/sqlite/signals.db
novaquant.url=http://localhost:8080
```

## Writing a new consumer

```java
public class MyConsumer extends AbstractTickConsumer {
    @Override protected String consumerId() { return "my-consumer"; }   // cursor key
    @Override protected long pauseNanos()   { return PAUSE_BUSY_SPIN; } // latency tier
    @Override protected void onTick(TickData tick) {
        // non-blocking only — no DB, no network, no locks.
        // `tick` is reused across calls: copy primitives out, never hold the reference.
        // Record observations here; make no cadence assumptions.
    }
    @Override protected void onTimer(long nowMs) {
        // fires ~every 250ms with or without data — deadlines and staleness live here
    }
    @Override protected void onFeedStatus(boolean up, long nowMs) {
        // heartbeat-derived pipeline health transitions (down = broken pipe, not quiet market)
    }
}
```

Add a mode branch in `Launcher` and it joins the supervised process tree.

---

## Honest limitations

- **Feed latency floor is the vendor API.** Poll mode carries up to 250 ms of sampling delay; push mode removes it but is built against the vendor's client protocol and not yet validated against their live stream — poll remains the default and the one-flag fallback.
- Push mode has **no backlog recovery yet**: a gap during a websocket outage is simply absent from the queue and the tick DB (consumers handle it correctly via feed-health re-basing; AmiBroker replay bars have a hole).
- Strategy parameters (500 pt gate, spread thresholds, buffer target) are backtest-derived for one strategy on NIFTY weeklies, not general.
- Single-host deployment by design; HA is "restart fast and resume from cursor", not failover.
