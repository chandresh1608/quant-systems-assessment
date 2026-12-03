# Quant Systems Engineering – Python Technical Assessment

Two independent, asyncio-based components:

1. **Live Market Data Module** (`market_data/`). A WebSocket feed publisher and a
   resilient client. One upstream connection fans ticks out to several
   strategies, builds event-time one-minute OHLC candles, and appends them to a CSV.
2. **Exchange Rate Limiter – Trade Order Executor** (`order_executor/`). Many
   concurrent producers feed one FIFO queue and one dispatcher, which sends at
   most **10 order actions (PLACE + MODIFY + CANCEL combined) in any rolling
   1-second window** to a simulated exchange that writes an audit CSV.

There is no database, there are no API keys, and the only runtime dependency is `websockets`.

---

## Contents

1. [Project overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Folder structure](#3-folder-structure)
4. [Python version](#4-python-version)
5. [Environment setup](#5-environment-setup) (virtual environment, dependencies)
6. [Running the market data publisher](#6-running-the-market-data-publisher)
7. [Running the market data consumer](#7-running-the-market-data-consumer)
8. [Running the order executor](#8-running-the-order-executor)
9. [Running the automated tests](#9-running-the-automated-tests)
10. [Example terminal output](#10-example-terminal-output)
11. [Example CSV output](#11-example-csv-output)
12. [Component responsibilities](#12-component-responsibilities)
13. [Concurrency design](#13-concurrency-design)
14. [Rate-limiting algorithm](#14-rate-limiting-algorithm)
15. [OHLC aggregation](#15-ohlc-aggregation)
16. [Duplicate and out-of-order tick policy](#16-duplicate-and-out-of-order-tick-policy)
17. [Error handling](#17-error-handling)
18. [Performance considerations](#18-performance-considerations)
19. [Known limitations and future improvements](#19-known-limitations-and-future-improvements)

---

## 1. Project overview

| | Market data module | Order executor |
|---|---|---|
| Input | Simulated live ticks over WebSocket (`ws://127.0.0.1:8765`) | PLACE / MODIFY / CANCEL requests from concurrent producers |
| Core problem | Validation, fan-out, event-time aggregation with out-of-order data | Strict, collective, rolling-window throttling with FIFO fairness |
| Output | `data/candles/ohlc_candles.csv` | `data/orders/executed_orders.csv` |
| Entry points | `python -m market_data.market_data_publisher`, `python -m market_data.main` | `python -m order_executor.main` |

The two modules do not import each other. They share only `common/`, a small
infrastructure package (CSV append helper, logging setup, signal handling) with
no business logic. It exists so that plumbing is not duplicated between the modules.

## 2. Architecture

### 2.1 Market data module

```
┌──────────────────────────┐  WebSocket (JSON ticks)  ┌───────────────────────────────────────────┐
│ MarketDataPublisher      │ ───────────────────────► │ MarketDataClient (ONE upstream connection)│
│  random-walk ticks       │   broadcast() to every   │  reconnect: exponential backoff + jitter  │
│  + fault injection       │   connected client       └───────────────┬───────────────────────────┘
└──────────────────────────┘                                          │ raw str
                                                        ┌─────────────▼──────────────┐
                                                        │ TickValidator              │ invalid → counted, logged, dropped
                                                        └─────────────┬──────────────┘
                                                                      │ Tick (UTC, Decimal)
                                                        ┌─────────────▼──────────────┐
                                                        │ MarketDataPipeline._on_tick│  (synchronous, non-blocking)
                                                        └──────┬──────────────┬──────┘
                                       publish() put_nowait    │              │ add()
                                  ┌────────────────────────────▼───┐   ┌──────▼─────────────────┐
                                  │ StrategyManager                │   │ CandleAggregator       │
                                  │  instrument → subscriptions    │   │  per-instrument        │
                                  │  bounded queue per strategy    │   │  watermark + lateness  │
                                  └───┬─────────────────────┬──────┘   └──────┬─────────────────┘
                                      ▼                     ▼                 │ finalised candles
                             [INFY-Strategy task]   [TCS-Strategy task]       ▼
                                                                    candle queue → writer task
                                                                              │
                                                                   ┌──────────▼──────────┐
                                                                   │ CandleCSVStorage    │ disk I/O in a worker thread
                                                                   └─────────────────────┘
```

### 2.2 Order executor

```
 producer 1 ─┐
 producer 2 ─┼─► validate ──► OrderQueue (FIFO, bounded) ──► single dispatcher task
 producer N ─┘   (invalid →            │                           │
                 REJECTED,             │                           ▼
                 no slot used)         │              SlidingWindowRateLimiter.acquire()
                                       │                 (asyncio.Lock + deque of grants,
                                       │                  time.monotonic, exact sleep)
                                       │                           │ dispatched_at
                                       │                           ▼
                                       │                 SimulatedExchange.submit()
                                       │                  ├─ independent throttle check
                                       │                  ├─ order book (PLACE/MODIFY/CANCEL)
                                       │                  └─ executed_orders.csv (thread)
                                       │                           │
                                       └──── Future[ExecutionResult] resolved for the producer
```

## 3. Folder structure

```
quant-systems-assessment/
├── common/                         # shared infrastructure only (no business logic)
│   ├── csv_io.py                   # safe append (fsync, header-once, torn-line repair)
│   ├── logging_setup.py            # console + rotating file logs
│   └── runtime.py                  # cross-platform Ctrl+C / SIGTERM handling
├── market_data/
│   ├── config.py                   # all tunables (frozen dataclasses), pathlib paths
│   ├── models.py                   # Tick, Candle
│   ├── tick_validator.py           # JSON → validated Tick
│   ├── market_data_publisher.py    # runnable WebSocket publisher (+ fault injection)
│   ├── websocket_client.py         # single upstream connection, backoff reconnect
│   ├── strategy_manager.py         # Strategy ABC + non-blocking fan-out
│   ├── strategies.py               # LoggingStrategy, INFY/TCS demo strategies
│   ├── candle_aggregator.py        # event-time OHLC with lateness watermark
│   ├── csv_storage.py              # append-only, de-duplicated candle CSV
│   ├── pipeline.py                 # wiring + lifecycle (start / graceful stop)
│   └── main.py                     # CLI: all | consumer | publisher
├── order_executor/
│   ├── config.py                   # RateLimitConfig, ExecutorConfig
│   ├── models.py                   # OrderAction, OrderRequest, ExecutionResult ...
│   ├── clock.py                    # SystemClock (time.monotonic) / VirtualClock (tests)
│   ├── rate_limiter.py             # strict sliding-window limiter
│   ├── order_queue.py              # central FIFO queue with result futures
│   ├── trade_executor.py           # single dispatcher, failure handling, shutdown
│   ├── simulated_exchange.py       # order book, exchange-side throttle check, audit CSV
│   └── main.py                     # 3-producer demo + rolling-window summary
├── tests/
│   ├── market_data/                # validator, strategies, aggregator, CSV, websocket, pipeline
│   └── order_executor/             # rate limiter, executor, concurrency/load
├── data/candles/  data/orders/     # CSV output (created automatically)
├── logs/                           # rotating log files
├── pyproject.toml                  # pytest configuration
├── requirements.txt
└── README.md
```

Additions to the suggested layout, and why:

* `common/`: avoids duplicating CSV and signal handling between the two independent modules.
* `market_data/pipeline.py`: keeps `main.py` small, and gives the tests a way to run the full consumer in-process.
* `market_data/strategies.py`: keeps sample strategies separate from the routing mechanism.
* `order_executor/clock.py`: a clock that can be injected. Real time uses `time.monotonic`. A deterministic virtual clock lets the tests check thousands of simulated seconds instantly.

## 4. Python version

* **Python 3.11 or newer.** The code uses `datetime.UTC`, `enum.StrEnum`, `Task.cancelling()/uncancel()`,
  and `datetime.fromisoformat` accepting a `Z` suffix. `websockets 17.4` also requires 3.11+.
* Developed and verified on **CPython 3.14.6 / Windows 11**. The code avoids POSIX-only APIs. Signal handling degrades gracefully on Windows (see §13).

## 5. Environment setup

### Windows (PowerShell)

```powershell
cd quant-systems-assessment
py -3.11 -m venv .venv            # or: python -m venv .venv
.\.venv\Scripts\Activate.ps1      # if blocked: Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### Linux / macOS (bash)

```bash
cd quant-systems-assessment
python3.11 -m venv .venv          # or: python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Pinned dependencies (`requirements.txt`):

| Package | Version | Purpose |
|---|---|---|
| websockets | 17.4 | WebSocket server and client (runtime) |
| pytest | 9.2.0 | test runner |
| pytest-asyncio | 1.5.0 | async test support (`asyncio_mode = auto`) |

All commands below are run from the project root with the virtual environment activated.
Output paths can be redirected with the `QSA_DATA_DIR` / `QSA_LOG_DIR` environment variables or the `--csv` flag.

## 6. Running the market data publisher

The publisher runs on its own and streams to every connected client.

```powershell
# Windows PowerShell
python -m market_data.market_data_publisher --port 8765
python -m market_data.market_data_publisher --port 8765 --clean --interval 0.05   # no fault injection, faster
```

```bash
# Linux
python -m market_data.market_data_publisher --port 8765
```

Options: `--host`, `--port`, `--interval` (seconds between ticks), `--seed`, `--clean`, `--duration`, `--log-level`.

By default the publisher deliberately sends about **1% malformed** messages, **1% duplicates** and **2% out-of-order**
ticks, so the consumer's defences are always exercised. Use `--clean` to switch this off.

## 7. Running the market data consumer

**Consumer only** (connects to a publisher started in another terminal):

```powershell
python -m market_data.main --mode consumer --url ws://127.0.0.1:8765
```

**Publisher and consumer in one process** (simplest demo):

```powershell
python -m market_data.main                      # Ctrl+C to stop gracefully
python -m market_data.main --duration 75        # stop by itself after 75 s (at least one full candle)
```

Linux commands are identical (`python` may be `python3`).

Useful options: `--candle-seconds` (default 60), `--lateness` (default 2.0 s), `--csv PATH`, `--duration N`,
`--seed`, `--clean`. The consumer registers the two demo strategies, **INFY-Strategy** and **TCS-Strategy**,
which log the ticks they receive.

Stopping: **Ctrl+C** (or SIGTERM on Linux) stops the client, lets strategy queues drain, flushes every
open candle to CSV, closes storage and then stops the publisher.

## 8. Running the order executor

```powershell
python -m order_executor.main                                   # 3 producers, 15 orders → 45 actions
python -m order_executor.main --orders 30 --latency 0.02        # bigger burst, slower exchange
python -m order_executor.main --failure-rate 0.1                # inject exchange errors
python -m order_executor.main --max-actions 5 --window 0.5      # different throttle
```

The demo runs three producers at the same time: `placer` (PLACE), `modifier` (MODIFY once the
PLACE is acknowledged) and `canceller` (CANCEL once the MODIFY is acknowledged). The summary reports
the busiest rolling window, computed from the exchange's own dispatch log. The process exits with a
non-zero code if the limit was ever exceeded.

## 9. Running the automated tests

```powershell
pytest -v                                  # all 126 tests, ~12 s
pytest tests/order_executor -v             # executor only
pytest tests/order_executor/test_concurrency.py -v
pytest -v -W error                         # treat warnings as errors
```

| Area | File | What is covered |
|---|---|---|
| Tick validation | `test_tick_validator.py` | valid parsing, UTC normalisation, Decimal precision, 25 rejection cases (empty instrument, bad/naive timestamps, NaN/∞, bool/float qty, ...), multiple instruments |
| Strategy fan-out | `test_strategy_manager.py` | subscription filtering, wildcard, slow strategy isolation, DROP_OLDEST/DROP_NEWEST, failing strategy isolation, graceful drain, drain timeout |
| Candles | `test_candle_aggregator.py` | OHLC & volume, half-open minute boundary, lateness/finalisation timing, UTC bucketing of non-UTC input, instrument independence, duplicates, out-of-order open/close, late-after-finalisation rejection, idle finalisation, flush |
| CSV | `test_csv_storage.py` | directory creation, header once, de-dup within and across restarts, write failure → retry, schema mismatch, torn-line repair |
| WebSocket | `test_websocket_client.py` | streaming, malformed messages, reconnection after drop, server starting late, max attempts, stop during backoff, stop during hanging handshake, graceful disconnect, backoff maths |
| End-to-end | `test_pipeline.py` | publisher → client → strategies → candles → CSV with fault injection, flush on shutdown |
| Rate limiter | `test_rate_limiter.py` | 11th request waits exactly one window, rolling vs fixed window, slot-by-slot expiry, exact boundary, FIFO under concurrency, 3 000 randomised grants, cancellation, real-clock burst |
| Executor | `test_trade_executor.py` | PLACE / MODIFY / CANCEL, exchange rejections, invalid requests (no slot used), exchange failure & timeout, CSV failure, producer cancellation, graceful / forced shutdown, drain timeout |
| Concurrency | `test_concurrency.py` | 3 producers × 15 (PLACE/MODIFY/CANCEL) on a virtual clock and on the real clock, 8 producers × 25 with random interleaving, valid + invalid mix; checks the rolling-window invariant on the dispatch log, the CSV and the exchange's own throttle, plus FIFO and completeness |

## 10. Example terminal output

Market data (`python -m market_data.main --duration 75 --seed 11`), abridged:

```text
15:32:09.446 | INFO  | market_data.strategy_manager      | Registered strategy INFY-Strategy (instruments=INFY, queue=1000, overflow=drop_oldest)
15:32:09.446 | INFO  | market_data.strategy_manager      | Registered strategy TCS-Strategy (instruments=TCS, queue=1000, overflow=drop_oldest)
15:32:09.449 | INFO  | market_data.market_data_publisher | Publisher listening on ws://127.0.0.1:8765 (instruments=INFY,TCS,RELIANCE,WIPRO, interval=0.100s)
15:32:09.473 | INFO  | market_data.websocket_client      | Connected to ws://127.0.0.1:8765
15:32:09.567 | INFO  | strategy.TCS-Strategy             | #1 TCS 2026-12-03T10:02:09.566Z ltp=3501.05 ltq=49
15:32:09.668 | INFO  | strategy.INFY-Strategy            | #1 INFY 2026-12-03T10:02:09.666Z ltp=1499.4 ltq=232
...
15:32:46.268 | WARNING | market_data.websocket_client    | Rejected message: instrument must not be empty | payload='{"instrument": "", ...}'
...
15:33:02.069 | INFO  | market_data.pipeline              | Candle WIPRO 10:02:00 O=449.35 H=450.05 L=446.7 C=448.2 V=31637 (ticks=120)
15:33:02.470 | INFO  | market_data.pipeline              | Candle INFY 10:02:00 O=1499.4 H=1501.7 L=1491.65 C=1491.8 V=26257 (ticks=111)
...
15:33:24.481 | INFO  | market_data.pipeline              | Flushing 4 open candle(s) on shutdown
15:33:24.492 | INFO  | market_data.pipeline              | Pipeline stopped | client=ClientStats(connections=1, ..., messages_received=752, ticks_accepted=747, messages_rejected=5, ...)
```

Note that the 10:02 candles are finalised at 10:03:02 UTC, i.e. exactly `allowed_lateness` (2 s) after the minute closed.

Order executor (`python -m order_executor.main`), abridged:

```text
15:32:09.172 | INFO | order_executor.trade_executor | #0001 PLACE  ORD001       -> ACCEPTED  (order placed)
...
15:32:12.427 | INFO | order_executor.trade_executor | #0040 CANCEL ORD010       -> CANCELLED (order cancelled)
15:32:13.223 | INFO | order_executor.trade_executor | #0041 CANCEL ORD011       -> CANCELLED (order cancelled)
...
15:32:13.337 | INFO | order_executor.main | Dispatched actions : 45 in 4.17s
15:32:13.337 | INFO | order_executor.main | By action          : {'PLACE': 15, 'MODIFY': 15, 'CANCEL': 15}
15:32:13.337 | INFO | order_executor.main | By status          : {'ACCEPTED': 15, 'MODIFIED': 15, 'CANCELLED': 15}
15:32:13.338 | INFO | order_executor.main | Busiest 1.0s window: 10 (limit 10)
15:32:13.338 | INFO | order_executor.main | Exchange violations: 0
```

## 11. Example CSV output

`data/candles/ohlc_candles.csv`:

```csv
instrument,timestamp,open,high,low,close,volume
WIPRO,2026-12-03T10:02:00.000Z,449.35,450.05,446.7,448.2,31637
RELIANCE,2026-12-03T10:02:00.000Z,2498.75,2503.55,2476.8,2477.1,35819
TCS,2026-12-03T10:02:00.000Z,3501.05,3506.85,3484.8,3497.95,33818
INFY,2026-12-03T10:02:00.000Z,1499.4,1501.7,1491.65,1491.8,26257
INFY,2026-12-03T10:03:00.000Z,1491.75,1491.75,1484.1,1486.75,14882
```

`data/orders/executed_orders.csv`:

```csv
timestamp,action,order_id,instrument,quantity,price,status
2026-12-03T10:02:09.172497Z,PLACE,ORD001,RELIANCE,51,2489,ACCEPTED
2026-12-03T10:02:09.206097Z,PLACE,ORD002,INFY,69,1484,ACCEPTED
...
2026-12-03T10:02:09.339146Z,PLACE,ORD010,INFY,75,1516,ACCEPTED
2026-12-03T10:02:10.183874Z,PLACE,ORD011,WIPRO,29,433,ACCEPTED
...
2026-12-03T10:02:11.391303Z,MODIFY,ORD015,TCS,69,3486,MODIFIED
2026-12-03T10:02:12.198373Z,CANCEL,ORD001,RELIANCE,74,2489,CANCELLED
```

The 11th action (`ORD011`) waits until just over 1 s after the 1st (`10:02:09.172 → 10:02:10.184`).
That is the rolling window at work. In the whole file, the smallest gap between action *i* and action *i + 10* is 1.0015 s.

For CANCEL and MODIFY, the exchange fills `instrument`, `quantity` and `price` from its order book, so each row is self-describing.

## 12. Component responsibilities

| Component | Responsibility |
|---|---|
| `TickValidator` | The trust boundary. Turns raw JSON into a `Tick` (UTC datetime, `Decimal` price, `int` qty) or raises `TickValidationError`. Never crashes on bad input. |
| `MarketDataPublisher` | Local WebSocket server. Random-walk prices on a 0.05 tick size, broadcast to all clients, optional fault injection. Runs on its own. |
| `MarketDataClient` | Owns the **single** upstream connection. Reconnects with exponential backoff and jitter, interrupts its backoff or handshake on `stop()`, and counts messages, rejections and handler errors. |
| `StrategyManager` | Instrument → subscription index. A bounded queue and a worker task per strategy. `publish()` is synchronous and never blocks. Applies the overflow policy. Isolates strategy exceptions. |
| `LoggingStrategy` | Sample strategy. Logs each tick with its price change. Two instances are used: INFY and TCS. |
| `CandleAggregator` | Event-time OHLC per instrument with a lateness watermark. Classifies each tick as accepted, duplicate or late. Emits each candle once, in order. |
| `CandleCSVStorage` | Append-only CSV. Header once, de-duplication by `(instrument, timestamp)` including across restarts, failed batches kept for retry, I/O in a worker thread. |
| `MarketDataPipeline` | Wires everything together. Writer task and idle-finaliser task. Ordered graceful shutdown. |
| `SlidingWindowRateLimiter` | Strict rolling-log limiter on `time.monotonic()`. FIFO fairness. Safe under cancellation. |
| `OrderQueue` | The one FIFO queue every producer uses. Assigns acceptance sequence numbers and carries one result future per request. |
| `TradeOrderExecutor` | The single dispatcher. Validates, then queue → limiter → exchange. Turns failures into results. Drains or rejects pending work on shutdown. |
| `SimulatedExchange` | Order book semantics, an independent exchange-side throttle check, and the audit CSV with the real dispatch timestamps. |
| `Clock` (`SystemClock` / `VirtualClock`) | Monotonic time for decisions, with a UTC timestamp derived from the same reading. Deterministic simulated time for tests. |

## 13. Concurrency design

**Model.** Everything runs on one asyncio event loop. Shared state (limiter deque, order book, aggregator
state, strategy routing table) is changed only by synchronous code between `await` points, so it cannot
interleave. Where a critical section has to span an `await`, it is protected by an `asyncio.Lock`: the
rate limiter, CSV storage and exchange CSV writes. No threads touch shared state. Threads are used only
for blocking file I/O (`asyncio.to_thread`), and they receive immutable data.

**Market data.**

* *One connection, many strategies.* Only `MarketDataClient` talks to the feed. Strategies are subscribers, not connections.
* *Back-pressure isolation.* The receive path does no I/O and no awaiting on downstream components. It does
  `put_nowait` into bounded per-strategy queues and synchronous candle maths. A slow strategy fills only
  its own queue. Overflow evicts the oldest tick by default (`DROP_OLDEST`; `DROP_NEWEST` is available).
  Drops are counted per strategy and logged (first drop, then every 100th).
* *Disk never blocks the feed.* Finalised candles go onto a queue. A writer task persists them with `to_thread`.
* *Shutdown order:* client stop (also cancels a pending handshake) → strategy drain (bounded timeout) →
  `aggregator.flush()` → writer drains its queue → storage close. Every candle finalised before shutdown is on disk.

**Order executor.**

* *One global limiter, one dispatcher.* Producers never touch the limiter or the exchange. They only
  enqueue. Every action type therefore shares one limit, and dispatch order equals queue order.
* *FIFO.* `asyncio.Queue` is FIFO. The sequence number is assigned with no `await` after the enqueue,
  and the dispatcher handles one request at a time. The tests check that exchange order equals
  acceptance order, globally and per producer.
* *Results back to producers.* Each request carries an `asyncio.Future`, which the dispatcher resolves.
  It is always resolved: with the exchange result, `FAILED` (error or timeout), or `REJECTED` (invalid input or shutdown).
* *Producer cancellation.* If a producer cancels its `await`, the future is cancelled. The dispatcher
  skips that request when it reaches the head of the queue, and checks again after getting a slot, so an
  abandoned request is never sent.
* *Shutdown.* `stop(drain=True)` closes the queue to new requests, waits (bounded) for the queue to drain,
  closes the limiter, cancels the dispatcher and resolves anything left as `REJECTED`. No producer waits forever.

**Signals / Ctrl+C.** On Linux, SIGINT and SIGTERM set a stop event through `loop.add_signal_handler`.
On Windows, where that API does not exist, `asyncio.run` turns Ctrl+C into cancelling the main task. The
entry points catch that cancellation, call `uncancel()`, and run the same graceful shutdown. This was
verified with a real `CTRL_C_EVENT` on Windows: candles were flushed and the exit code was 0. A second
Ctrl+C forces an exit (code 130).

## 14. Rate-limiting algorithm

**Sliding log.** A deque holds the monotonic grant times of the last `N = 10` dispatches.

```
acquire():
    async with lock:                         # FIFO among waiters
        loop:
            now = monotonic()
            drop grants with now - t >= W   # W = 1.0 s
            if len(grants) < N:
                grants.append(now); return now
            sleep(grants[0] + W - now)       # exact time until the oldest grant expires
```

**Guarantee.** For every `i`: `grant[i + N] − grant[i] ≥ W`. Equivalently, every half-open window
`[s, s + W)` contains at most `N` grants. This is a true *rolling* window, not a fixed per-second counter:
10 grants at `t = 0.9` followed by more at `t = 1.0` are refused until `t = 1.9`.

**Boundary condition.** A grant at `t` occupies `[t, t + W)`. Another grant at exactly `t + W` is allowed,
because the windows do not overlap. An 11th grant at `t + W − ε` is not.

**Why it is correct under concurrency.**

* Check and record happen under one `asyncio.Lock` with no `await` in between, so two producers can never both see the same free slot.
* The lock is held while sleeping, so later callers wait behind the current head. `asyncio.Lock` wakes waiters in FIFO order, which preserves FIFO dispatch.
* There is no busy waiting. Each wait is a single sleep for exactly the remaining time, plus a re-check in case the event loop timer fires early (the re-check sleeps at least 1 µs, so float rounding cannot cause a spin).
* Cancellation: a caller cancelled while queued or sleeping leaves without recording a grant. A slot is recorded only at the moment `acquire()` returns.
* Dispatch time = grant time. The dispatcher calls `exchange.submit(request, dispatched_at)` straight after `acquire()` returns, with no `await` in between. The exchange records exactly that time, so the audit log uses the same timeline the limiter enforced. CSV UTC timestamps are derived from that monotonic reading through a fixed anchor, so they are unaffected by NTP or wall-clock adjustments.

**Independent verification.** The `SimulatedExchange` runs its own rolling-window check and rejects any
breach with `RATE_LIMIT_EXCEEDED`. The tests assert zero violations. They also recompute the busiest
window from both the monotonic dispatch log and the UTC timestamps in the CSV.

**Fast deterministic tests.** `VirtualClock` makes `sleep()` advance simulated time instantly. The
45-action scenario (which needs 4 s of real time), a 200-action random interleaving and a 3 000-grant
randomised run all finish in milliseconds. One real-clock test runs the 45-action scenario with
`time.monotonic()` to confirm real behaviour (about 4 s).

## 15. OHLC aggregation

* Bucket = `[floor(ts), floor(ts) + 60 s)`, where `ts` is the **exchange timestamp** in **UTC**, aligned to
  the Unix epoch. Non-UTC input such as `+05:30` is normalised first. Local processing time is never used
  to choose a bucket.
* `open` = price of the earliest-timestamp tick. `close` = price of the latest-timestamp tick (the last accepted trade).
  `high`/`low` = max/min price. `volume` = Σ ltq. On equal timestamps, arrival order breaks the tie
  (first arrival for open, last arrival for close).
* Each instrument is aggregated independently, with its own watermark.
* Minute boundaries are half-open: `09:15:59.999` is in 09:15, `09:16:00.000` is in 09:16.
* Candles are emitted only when **final**, at most once, in chronological order. Empty minutes produce no row.
* Prices are `Decimal` end to end (parsed directly from the JSON text), so the CSV never shows binary float noise.

## 16. Duplicate and out-of-order tick policy

| Case | Policy |
|---|---|
| **Out-of-order within the lateness window** | Accepted. OHLC is defined by exchange time, so the candle is exactly what in-order delivery would have produced. |
| **Finalisation** | `watermark = max exchange ts seen (per instrument) − allowed_lateness` (default 2 s). A candle is finalised when `watermark ≥ candle end`. |
| **Quiet instrument** | An idle-finaliser task closes candles once `wall clock − lateness − grace (3 s) ≥ candle end`, so an instrument that stops trading does not hold its last candle open forever. |
| **Late tick (its candle is already final)** | **Rejected**: counted (`stats.late`), logged as a warning, and not applied. Published candles are never reopened or rewritten, because that would silently make persisted OHLC wrong. If a feed reorders more, raise `--lateness`. |
| **Duplicate** | A tick equal to one already seen in the same open candle on `(timestamp, ltp, ltq)` is ignored as a retransmission. It is counted and logged. A duplicate of a tick whose candle is already final is treated as late. |
| **Shutdown** | All open candles are flushed and written, including a partial last minute. Ticks for those minutes arriving after a restart are not merged into the written rows (see limitations). |

## 17. Error handling

| Failure | Behaviour |
|---|---|
| Malformed JSON / invalid tick | Rejected by `TickValidator`, counted, logged with a truncated payload. The connection stays up. |
| Feed drops / refuses / handshake hangs | Reconnect with exponential backoff (0.5 s → 30 s, ±10% jitter, reset after success). Optional `max_attempts`. `stop()` interrupts both backoff and handshake. |
| Strategy raises | Logged with the traceback and counted per strategy. That strategy's worker continues. Other strategies are unaffected. |
| Strategy too slow | Bounded queue with a documented overflow policy. Drops are counted and logged. |
| CSV write fails (disk full, file locked) | Candles stay pending and are retried on the next save and at close. The executor's audit CSV failure is logged and counted, and the producer still gets the exchange result. |
| CSV has the wrong header | `CSVStorageError` at start-up. Nothing is ever appended to a file with a different schema. |
| Partial last line in a CSV (crash mid-write) | Detected; a newline is inserted before new rows. |
| Invalid order request | `REJECTED` before queueing, so no rate-limit slot is used. |
| Exchange error / timeout | `FAILED` result for that producer. The dispatcher continues. |
| Port already in use | Clean error message, exit code 1. |
| Ctrl+C / SIGTERM | Graceful shutdown as in §13. |

## 18. Performance considerations

* The tick hot path is allocation-light and fully synchronous: an O(1) dict lookup for routing, `put_nowait`, and O(1) amortised candle updates. Strategies and disk run elsewhere.
* The aggregator keeps per-candle duplicate sets only for **open** candles. Memory is bounded by `instruments × (1 + lateness/interval)` candles.
* CSV writes are batched per finalisation event and done in a worker thread, with one `write` + `fsync` per batch.
* The publisher schedules ticks against absolute times (no drift) and uses non-blocking `broadcast()`, so a slow client cannot stall the feed.
* The limiter is O(1) amortised per acquisition (deque append/popleft) and wakes exactly once per throttled request.
* The executor dispatches sequentially. At a 10 actions/s limit this leaves a large margin. With 5 ms simulated latency plus an fsync'd CSV row per action, the demo still finishes 45 actions in the 4 s minimum the limit allows.

## 19. Known limitations and future improvements

* **Duplicate detection without trade IDs.** Two genuinely different trades with identical timestamp, price and quantity in the same candle are indistinguishable from a retransmission. A real feed should carry a trade/sequence ID; de-duplication would then key on that.
* **Late ticks are dropped, not corrected.** A production system might write *correction* records or keep a bounded amendment window in a store that supports updates. The append-only CSV deliberately does not.
* **Partial candles.** The first minute after start-up and the last minute at shutdown cover only part of the interval. The required schema has no "partial" flag. Adding a `tick_count`/`is_partial` column would be a small change.
* **Idle finalisation uses the wall clock** and therefore assumes the feed's clock is roughly in sync with local time (fine for the local simulator). For remote feeds, prefer exchange heartbeats as the watermark source.
* **Sequential dispatch.** Each exchange call is awaited before the next. Against a high-latency gateway, pipeline sends (dispatch on slot grant, collect responses asynchronously) while keeping FIFO and the limiter unchanged.
* **Timed-out actions** are reported `FAILED` to the producer but have no exchange CSV row, because the exchange never acknowledged them. A real system would reconcile via order-status queries.
* **Clock resolution / network jitter.** On Python 3.11–3.12 on Windows, `time.monotonic()` has ~15.6 ms resolution (3.13+ uses a high-resolution counter). Against a real exchange, network jitter can also compress gaps as the exchange sees them. Both can be absorbed by configuring a small safety margin, e.g. `--window 1.02`.
* **Single process.** The limiter is per process. Several executor processes sharing one exchange quota would need a shared limiter (e.g. Redis with a Lua sliding-log script) or a single gateway service.
* **Order book simulation** is intentionally minimal: no matching, fills or partial fills.
