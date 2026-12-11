# nqTicker — Low-Latency Market Data & Trading Co-Process

[![Build](https://github.com/vmani65/nqTicker/actions/workflows/build.yml/badge.svg?branch=master)](https://github.com/vmani65/nqTicker/actions/workflows/build.yml)
![Java](https://img.shields.io/badge/Java-25%20LTS-1e6cb3?logo=openjdk&logoColor=white)
![Chronicle Queue](https://img.shields.io/badge/Chronicle%20Queue-2026.9-6aa84f)

**A low-latency NSE market-data pipeline and trading co-process in Java, built on Chronicle Queue with a zero-allocation hot path.**

nqTicker ingests live NIFTY futures and options quotes, publishes them to a memory-mapped ring buffer, and runs a fleet of isolated consumer processes that make real trading decisions — liquidity-aware profit recentering, buffered open exits, and expiry rollover — against a live order-execution service. It runs unattended through every NSE session.

The upstream feed is a 250 ms REST poll (vendor plan constraint), so this is not an exchange-colocated tick-to-trade system — but everything downstream of ingest is engineered as if it were. Swap the poller for a real multicast/websocket feed handler and the rest of the pipeline carries over unchanged.

---

## Design principles

| Principle | How it shows up here |
|---|---|
| **Single-writer** | Exactly one `ExcerptAppender` exists in the whole system — the gateway. Consumers only tail. No contention, no coordination, no locks on the data path. |
| **Zero allocation on the hot path** | One `TickData` flat-primitive struct per process, reset and reused for every tick. No per-tick objects, no boxing, no GC pressure where latency matters. |
| **Mechanical sympathy** | Chronicle Queue memory-mapped files for IPC — consumers read the producer's writes through the page cache, no sockets, no serialization frameworks, no broker. On Linux the queue lives on `/dev/shm` (tmpfs). |
| **Process isolation** | Six JVMs: gateway, SQLite persister, three strategy consumers, log aggregator. A consumer crash cannot stall the feed; a feed restart cannot corrupt a consumer. Supervisor tears everything down if the writer dies. |
| **Deterministic recovery** | Named tailers persist cursor position per consumer. Kill -9 any process, restart it, and it resumes from the exact tick it last read — no gaps, no replays. |
| **Tuned, not default, JVMs** | The launcher is a self-relaunch trampoline: it re-execs itself with per-role heap ceilings (64–256 MB), G1 with periodic idle uncommit, and Chronicle's module flags — so `java -jar` always lands on a tuned process tree, never JVM defaults. |
| **Latency-tiered consumption** | Consumers choose their wait strategy: `Thread.onSpinWait()` busy-spin for decision paths, 100 µs or 1 ms `parkNanos` for dashboards and persistence. Latency budget is explicit per consumer. |

---

## Architecture

```
                 ┌──────────────────────────────────────────────────────────┐
                 │                      supervisor (Launcher)               │
                 └──────────────────────────────────────────────────────────┘
AccelPix REST ──► Gateway ──► Chronicle Queue ──┬──► SqliteTickWriter ──► nifty_ticks.db + MonitorServer :9191
  (250ms poll)   (sole writer)  (mmap ring,     ├──► ProfitRecenterConsumer ──► novaquant /api/realize-profits
                                 FAST_HOURLY)   ├──► OpenBufferConsumer     ──► novaquant /api/execute-close
                                                └──► RolloverTriggerConsumer ─► novaquant /api/rollover-trigger

                 LogAggregatorService :9195 — tails both apps' logs, mobile event timeline
```

- **Gateway** polls AccelPix, parses JSON (Jackson, reused `ObjectMapper`), and appends each tick as a flat wire record. It dynamically manages the poll set: NIFTY-1 always, plus the current **ATM CE/PE** (strike re-resolved on every NIFTY tick as price crosses 50-point boundaries) and any **live position legs** (refreshed from the execution service's SQLite every 30 s).
- **Consumers** are independent JVM processes extending `AbstractTickConsumer` — Chronicle tailer, reusable struct, dedicated max-priority thread, pluggable pause strategy.
- **novaquant** (separate service, same host) owns order execution. nqTicker triggers it over localhost HTTP and reads its signals database read-only.

---

## The interesting part: market-microstructure logic

### ProfitRecenterConsumer — a two-gate liquidity sentinel

The real risk in holding short-dated NIFTY options through a large move isn't direction — it's that a deep-ITM leg becomes **unquotable** exactly when you need to close it. Spreads explode, the book thins, and a market order gets filled at garbage. This consumer fires a pre-emptive recenter (close at current prices, reopen at the new ATM) *before* illiquidity turns severe.

- **Gate 1 (profit arm):** on every NIFTY-1 tick, computes open profit vs. the entry (or last-recenter) baseline. Opens only beyond +500 pts — recentering is expensive, so it must be earned.
- **Gate 2 (liquidity state machine):** once armed, every CE/PE tick is classified into one of five states, in priority order:

| State | Signal | Action |
|---|---|---|
| `SPREAD_EXPLODING` | spread widening >1% across last 5 ticks | fire immediately (pre-emptive) |
| `LTP_STALE_NO_BOOK` | LTP stale >10 s **and** bid/ask stale | fire immediately (true illiquidity) |
| `SPREAD_WIDE` | spread ≥2% sustained >30 s | fire after confirmation |
| `LTP_STALE_BOOK_PRESENT` | LTP stale but book updating | wait — market is repricing, not dead |
| `LIQUID` | normal | nothing |

The distinction between the last three states matters: a stale LTP with a live book is price discovery, not distress. Treating them the same would fire into normal repricing.

Operational guards: market-hours window, a 09:15–09:25 **open-settle suppression** (gap-day opening spreads look exactly like illiquidity and firing into the opening auction is the worst possible execution), the daily rollover window is skipped, a 10-minute cooldown, an in-flight atomic latch against double-fires, and a last-moment re-check that the position is still `LIVE` before any order is triggered.

### OpenBufferConsumer — buffered 09:15 long exits

Backtest over 60 trades showed that exiting longs at the open costs ~2.31 pts/trade versus holding for a 0.06% upside target with a hard 09:28:59 deadline. When the execution service detects a 09:15 long-exit signal, it arms this consumer over HTTP; the consumer then watches every NIFTY-1 tick and fires the close on target-hit or deadline, whichever comes first. Short exits are never buffered — asymmetry is deliberate.

### RolloverTriggerConsumer — expiry management

Once daily at 14:47 IST, checks the configured rollover day and, when due, triggers the weekly rollover in the execution service with the latest traded price. Decoupled from the tick path entirely.

---

## Observability

- **MonitorServer (`:9191`)** — live three-column dashboard (NIFTY-1 / ATM CE / ATM PE): LTP, volume, OI, last 50 ticks, streaming-health and DB-coverage badges.
- **LogAggregatorService (`:9195`)** — tails both nqTicker's and novaquant's logs, extracts business events into a merged chronological timeline (mobile-friendly), and derives **active-state banners** (Gate 1 open / buffer armed / recenter in flight) from paired start/end events. Built for checking system state from a phone during market hours.
- Per-tick logging is DEBUG-only; WARN-level noise (HTTP errors, empty quotes) is rate-limited to one summary line per minute so a bad hour doesn't produce a million-line log. Appenders are async and `neverBlock` — logging can drop lines, never stall a decision thread.

---

## Stack

Java 25 (current LTS) · Chronicle Queue 2026.9 · OkHttp · Jackson · SQLite (xerial) · SLF4J/Logback · Maven shade (single fat jar)

## Build & run

```bash
mvn clean package          # requires JDK 25 and Maven 3.x
java -jar target/nqTicker-2026.06.jar
```

That's the entire deployment. The launcher re-execs itself with tuned flags, spawns all six processes, and supervises them. Configuration lives in `application.properties` (bundled defaults; drop an override file in the working directory to change any key — the API key is never committed).

```properties
accelpix.symbols=NIFTY-1
accelpix.poll.interval.ms=250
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
    }
}
```

Add a mode branch in `Launcher` and it joins the supervised process tree.

---

## Honest limitations

- **Feed latency floor is the vendor API**: 250 ms REST polling, HTTPS, JSON. The architecture is feed-agnostic — ingest is ~60 lines of the gateway — but today's end-to-end latency is dominated by the upstream plan, not this code.
- Strategy parameters (500 pt gate, spread thresholds, buffer target) are backtest-derived for one strategy on NIFTY weeklies, not general.
- Single-host deployment by design; HA is "restart fast and resume from cursor", not failover.
