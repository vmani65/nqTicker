# Execution Improvement Plan — Liquidity-Aware Recenter

## The Problem

When a trade runs 700+ points, the position's CE/PE legs go deep ITM.
The AFL close signal may come much later. If we wait passively, we arrive
at that close with illiquid options and terrible fills.

A 18-year veteran system trader's advice: use conditional orders to handle this.
Our equivalent: monitor the CE/PE liquidity continuously while the trade is live,
and trigger a recenter proactively before the book dries up.

---

## Phase 0 — Collect Spread Data (DONE ✅)

`ProfitRecenterConsumer` now logs `[SPREAD]` lines every tick for the live
trade's CE and PE legs.

```
[SPREAD] NIFTY26APR22450CE ltp=975.0 bid=968.0 ask=982.0 spread=14.00 spreadPct=1.44%
```

**Before implementing Phase 1:** run for a few trading days and note what
`spreadPct` and LTP staleness look like at 200pt, 500pt, and 700pt NIFTY moves
from entry. That data calibrates the thresholds below.

---

## Phase 1 — Liquidity-Aware Recenter Trigger

### What This Is

The state machine runs continuously inside `ProfitRecenterConsumer` while a
trade is live. It watches CE and PE ticks. When it detects deteriorating
liquidity on either leg, it triggers a recenter — close the deep ITM legs and
reopen at the new ATM — before we get stuck.

**This is the trigger, not the execution.** The recenter execution in novaquant
(`realizeProfits`) is unchanged — it already uses LTP to price orders.

### Two sequential gates

**Gate 1 — 500pt profit threshold (permanent)**
The 500pt threshold never goes away. It is always the first check.
Below 500pts the position is near ATM — spreads are tight, liquidity is fine.
The state machine does not run at all.

```
accumulatedProfit = LONG  ? niftyNow - entrySignalPrice
                  : SHORT ? entrySignalPrice - niftyNow

accumulatedProfit <= 500  → gate 1 closed. dormant. nothing runs.
accumulatedProfit >  500  → gate 1 open. arm the liquidity state machine.
```

**Gate 2 — Liquidity state machine (Phase 1)**
Only runs after gate 1 is open. Watches CE/PE ticks continuously.
When it detects deteriorating liquidity → trigger recenter.

```
Today:    gate 1 open → trigger recenter immediately (no gate 2 yet)
Phase 1:  gate 1 open → state machine armed → liquidity deteriorates → trigger recenter
```

Gate 1 arms gate 2. Gate 2 decides when to fire.

### What to track per position symbol

Inside `ProfitRecenterConsumer`, maintain per CE and PE leg:

```
lastLtpValue      — previous LTP value seen
lastLtpChangeMs   — timestamp when LTP last changed to a different value
                    (a tick arriving with the same LTP does NOT update this)
lastBid           — most recent bid
lastAsk           — most recent ask
spreadHistory[]   — rolling window of last 10 spread values (for velocity)
spreadWideMs      — timestamp when spread first crossed the wide threshold
```

### The Five States

```
LIQUID
  LTP changed within last 3s  AND  spreadPct < 2%
  → Position is healthy. No action.

SPREAD_WIDE
  LTP still ticking but spreadPct >= 2% for > 30s continuously
  → Trades are happening but with a wide spread. This is the early warning.
    Trigger recenter — better to move now while the book still has depth
    than wait for it to dry up completely.
    If spread normalises back below 2% within the 30s window: reset, stay LIQUID.

LTP_STALE_BOOK_PRESENT
  No LTP change for 3–10s  BUT  bid/ask still updating
  → Market makers repricing but no trades executing. Normal after a sharp
    NIFTY move — the option is catching up. Patient state: wait up to 10s.
    LTP resumes within 10s → re-evaluate (LIQUID or SPREAD_WIDE).
    Still stale at 10s → escalate to LTP_STALE_NO_BOOK check.
    Context: if NIFTY is moving fast during this window, be more patient
    (repricing lag is expected). If NIFTY is flat, escalate sooner.

LTP_STALE_NO_BOOK
  No LTP change for > 10s  AND  bid/ask also stale or absent
  → True illiquidity. No one is trading this option at any price.
    Trigger recenter immediately. Every second of waiting makes execution worse.

SPREAD_EXPLODING
  spreadPct increased > 1% across the last 5 consecutive ticks
  → Market maker pulling inventory. LTP_STALE_NO_BOOK is seconds away.
    Trigger recenter immediately — do not wait for the 30s SPREAD_WIDE window.
    Acting now while the book still has some depth is far better than acting
    after it disappears.
```

### Decision flow (evaluated on every CE/PE tick when profit > 500)

```
LIQUID                  → no action, continue watching

SPREAD_WIDE             → start 30s timer on first crossing
                          still wide at 30s  → trigger recenter
                          normalised < 30s   → reset timer

LTP_STALE_BOOK_PRESENT  → wait up to 10s
                          LTP resumed        → re-classify
                          still stale + NIFTY flat → escalate
                          still stale + NIFTY moving → wait a bit more

LTP_STALE_NO_BOOK       → trigger recenter immediately

SPREAD_EXPLODING        → trigger recenter immediately
```

### Key signals (all available in Chronicle ticks already)

| Signal | Source | Meaning |
|---|---|---|
| `tick.ltp` value change | CE/PE tick | Actual trade — LTP changed, liquidity present |
| `tick.bid`, `tick.ask` | CE/PE tick | Market maker quoting — book present even if no trades |
| `tick.volume` | CE/PE tick | Confirms real trades vs quote-only |
| NIFTY-1 velocity | NIFTY-1 tick | Context for LTP_STALE_BOOK_PRESENT patience |

### Files to change

**nQ-ticker** — `ProfitRecenterConsumer` only:

| What to add | Detail |
|---|---|
| Per-leg tracking fields | `lastLtpValue`, `lastLtpChangeMs`, `lastBid`, `lastAsk`, `spreadHistory[]`, `spreadWideMs` — one set per position symbol (CE + PE) |
| `monitorSpread()` update | Track LTP changes (value diff, not just tick arrival), maintain spread history, detect SPREAD_EXPLODING, update `spreadWideMs` |
| `classifyLiquidity(symbol)` | Returns one of 5 states for a given leg |
| Gate in `onTick()` | When profit > 500: call `classifyLiquidity()` for each position symbol; if either leg triggers → fire recenter |

**novaquant** — no changes. `realizeProfits()` is already the correct handler.

### Thresholds (tune from Phase 0 data)

```
LTP_STALE_THRESHOLD_MS     = 3_000   // ms — LTP unchanged longer than this → stale
LTP_STALE_ESCALATE_MS      = 10_000  // ms — escalate to NO_BOOK check
SPREAD_WIDE_PCT            = 2.0     // % — above this → SPREAD_WIDE state
SPREAD_WIDE_CONFIRM_MS     = 30_000  // ms — must stay wide this long before triggering
SPREAD_EXPLODING_DELTA_PCT = 1.0     // % increase across 5 ticks → SPREAD_EXPLODING
```

---

## Future Scaling — Multiple Strikes (ATM, ATM±50, ATM±100)

When qty grows and the position expands to 3 strike pairs (6 legs), most of
the infrastructure scales without changes:

| Component | Behaviour at scale | Change needed |
|---|---|---|
| `refreshPositionSymbols()` | Queries all LIVE legs — returns 6 symbols naturally | None |
| `positionSymbols` Set | Holds 6 symbols as easily as 2 | None |
| `monitorSpread()` | Called per tick per symbol — runs on all 6 | None |
| `realizeProfits()` | Closes/reopens all LIVE legs in parallel | None |
| `buildInstrument()` | Config-driven via `TradeLegConfig` | Add new leg configs |

**Trigger rule (fixed):**

```
ANY leg in the position shows deteriorating liquidity → trigger recenter
```

ATM±100 legs go deepest ITM fastest and will lose liquidity before the ATM
legs do. Waiting for all legs to go illiquid just makes the recenter harder.
One bad leg is enough — act immediately.

**500pt gate: fixed, do not change.**

Stays at 500pts regardless of how many strikes are added.

---

## Summary

| Phase | What | Status |
|---|---|---|
| 0 — Spread logging | Streams CE/PE bid/ask/ltp to logs | Done |
| 1 — Liquidity trigger | State machine watches CE/PE; recenters before book dries up | Pending Phase 0 data |

Implement Phase 1 after Phase 0 data has confirmed the thresholds above.
