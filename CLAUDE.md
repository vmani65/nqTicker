# nQ-ticker

Low-latency NSE market data feed. Polls AccelPix REST API every 250ms and publishes ticks to a Chronicle Queue ring buffer for downstream consumers.

## What it does

```
AccelPix API  →  Gateway (writer)  →  Chronicle Queue  →  Consumer processes
(REST/HTTPS)      polls 250ms          C:/novaquant/data/ticks   e.g. StrategyEngine
```

- **Gateway** (`GatewayMain`) is the single writer. It HTTP-polls AccelPix, parses JSON, and appends each tick to Chronicle Queue.
- **Consumers** (`AbstractTickConsumer` subclasses) are separate JVM processes that read from the same queue files. Chronicle handles cursor persistence — consumers resume from the last read position on restart.
- **StrategyEngine** is the example consumer. Currently just prints live LTP to the log.

## Key files

| File | Purpose |
|---|---|
| `src/main/resources/application.properties` | All runtime config — API key, symbols, poll interval |
| `src/main/resources/logback.xml` | Logging config — console + rolling file under `./logs/` |
| `gateway/AccelPixConfig.java` | Loads properties and exposes constants |
| `gateway/AccelPixGatewayService.java` | Core poll loop, HTTP client, Chronicle writer |
| `gateway/GatewayMain.java` | Entry point for the gateway process |
| `gateway/Launcher.java` | Self-relaunch trampoline — embeds `--add-opens` JVM flags so `java -jar` works without extra args |
| `consumer/AbstractTickConsumer.java` | Base class for all queue readers |
| `consumer/StrategyEngine.java` | Example consumer — prints NIFTY-1 LTP |
| `model/QuoteResponse.java` | Jackson DTO mapping AccelPix JSON fields (`pr`=LTP, `bp`=bid, `ap`=ask) |
| `model/TickData.java` | Flat primitive struct written to/read from Chronicle (zero GC) |

## Configuration — application.properties

```properties
accelpix.api.base.url=https://apidata.accelpix.in
accelpix.api.key=<your key>
accelpix.symbols=NIFTY-1          # comma-separated, max 20
accelpix.poll.interval.ms=250
accelpix.http.timeout.ms=2000
```

## Build

Requires Java 17+ and Maven 3.x.

```bash
cd C:/novaquant/nq-ticker
mvn clean package
```

Output: `target/nq-ticker-1.0.0.jar` (fat jar, all deps bundled)

## Run

```bash
cd C:/novaquant/nq-ticker
java -jar target/nq-ticker-1.0.0.jar
```

No extra JVM flags needed — `Launcher.java` handles `--add-opens` automatically.

Logs: `C:/novaquant/nq-ticker/logs/gateway.log` (rolling daily, 30-day retention)

Queue: `C:/novaquant/data/ticks` (Chronicle memory-mapped files)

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

- **One writer rule**: only `AccelPixGatewayService` may create an `ExcerptAppender`. Never instantiate one in a consumer.
- Roll cycle: `FAST_HOURLY` — new queue file every hour.
- On Linux production, point `QUEUE_PATH` to `/dev/shm/novaquant/ticks` (RAM-backed tmpfs) for lowest latency.
- Consumer cursor position is persisted by name (`consumerId()`). Restart-safe — no ticks lost.

## Adding a new consumer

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
