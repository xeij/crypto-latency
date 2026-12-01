# crypto-latency

A study of how much of the apparent price lead-lag between Coinbase and Binance survives once a realistic,
measured latency is accounted for. Phase 1, in this repository so far, is a C++20 recorder for both venues'
public market data and a first look at a 40-minute capture: message rates, latency and raw cross-correlation.

Stack: C++20, OpenSSL, libcurl, simdjson, Catch2, CMake; Python (numpy, pandas, matplotlib) for analysis.

![Cumulative cross-correlation of Binance and Coinbase mid-price changes, by direction and clock](docs/xcorr_cumulative.png)

## Quickstart

Prerequisites: CMake ≥ 3.24, a C++20 compiler (tested with Apple clang 21 and GCC 13), OpenSSL 3 and libcurl
headers (`brew install openssl@3` on macOS; `apt install libssl-dev libcurl4-openssl-dev` on Ubuntu). simdjson
and Catch2 are fetched by CMake if not installed. No API keys: every feed used is public.

```bash
cmake -S . -B build && cmake --build build -j
```

```bash
ctest --test-dir build --output-on-failure
```

Record 30 minutes of all three streams into `data/run1/`, then rebuild the parsed events from the raw log:

```bash
./build/latcap capture data/run1 1800
```

```bash
./build/latcap replay binance data/run1/binance.raw /tmp/binance.events
```

The notebook expects a capture in `data/run1/` plus a `clock.txt` holding `sntp` readings taken just before
and just after it, in the format macOS's `sntp` prints:

```bash
(echo "start $(date -u +%FT%TZ)"; sntp time.apple.com; sntp time.google.com) > data/run1/clock.txt
```

Run the same command with `end` instead of `start`, appending (`>>`), when the capture finishes. Then:

```bash
python3 -m venv .venv && .venv/bin/pip install -r notebooks/requirements.txt
```

```bash
cd notebooks && ../.venv/bin/jupytext --to ipynb --execute src/01_capture_overview.py -o 01_capture_overview.ipynb
```

## Findings so far

From one 40-minute capture on 1 December 2026 (13:17–13:57 UTC), recorded on a home Wi-Fi connection in
Europe. Details and every number below are in
[`notebooks/01_capture_overview.ipynb`](notebooks/01_capture_overview.ipynb).

**The recording is complete.** 242,781 Binance, 58,000 Coinbase Advanced Trade and 34,179 Coinbase Exchange
messages (192 MB raw). The processors detected no sequence gaps, no parse errors and no crossed books, and the
ring buffer never filled. Advanced Trade closed the connection once; the recorder reconnected and resynced from
the new snapshot. Replaying each raw log reproduces the live event files byte for byte.

**The local clock was the largest error source.** `sntp` put the clock 111 ms behind true time at the start and
147 ms behind at the end. Raw Coinbase latencies come out negative, and every venue's median raw latency fell by
47–53 ms between the first and last five minutes, which points to the local clock rather than any one route.

**Approximate one-way latency, after a linear `sntp` correction (medians, uncertain by ±40 ms or more):**

| feed | exchange timestamp used | median |
|---|---|---|
| Binance depth and trades | publish time `E` | 107–108 ms |
| Coinbase Exchange matches | trade time | 50 ms |
| Coinbase Advanced Trade book and trades | envelope `timestamp` | 37 ms |
| Coinbase Advanced Trade trades | trade time | 109 ms |

**Two measurements that do not depend on the clock:**

- The same trade (31,667 shared trade ids, identical price, side and timestamp) arrived on Advanced Trade a
  median **47.5 ms later** than on Coinbase Exchange (interquartile range 18–80 ms). Advanced Trade stamps its
  trade messages a median 67 ms after the trade, so its trade feed is batched before it is sent.
- Binance stamps depth messages exactly 100 ms apart. Their arrival spacing here deviated from that by a
  standard deviation of 34 ms (5th–95th percentile −51 to +48 ms): the jitter of this network path.

**Lead-lag, raw.** Mid-price changes on a 1 ms grid correlate weakly at any single lag (peak ≈ 0.04), because
each mid changes in only about 0.1% of milliseconds. Summed over lags (the chart at the top), the two clocks
tell different stories:

| summed correlation within 1 s | Binance moves first | Coinbase moves first |
|---|---|---|
| on the exchanges' own publish timestamps | 1.38 | 0.64 |
| on this machine's receive clock | 0.99 | 0.97 |

On the exchanges' timestamps Binance tends to move first. On the receive clock at this desk, where Binance data
arrived about 60–70 ms later than Coinbase's, the asymmetry disappears. That is the effect this study sets out
to measure properly. It is not a conclusion yet: the exchange-timestamp view assumes Binance's and Coinbase's
clocks agree, the sample is one 40-minute window, no significance test has been run, and Binance's book is only
observed every 100 ms.

## How it works

**Feeds.** Three websocket streams, BTC spot only:

| stream | feed | gap detection | resync |
|---|---|---|---|
| `binance` | `btcusdt@depth@100ms` + `btcusdt@trade` on one combined connection, µs timestamps | update ids `U`/`u` must chain; trade ids consecutive | REST depth snapshot |
| `cb_at` | Coinbase Advanced Trade `level2` + `market_trades` + `heartbeats` | `sequence_num` per connection | reconnect (a new subscription sends a new snapshot) |
| `cb_ex` | Coinbase Exchange `matches` | `trade_id` consecutive | none needed (trades are not state); gaps are logged |

Coinbase Exchange's own `level2`/`full` channels require API keys, so the Coinbase book comes from Advanced
Trade, which is public, sequenced and served by the same matching engine. The Exchange `matches` stream is kept
because it shares trade ids with Advanced Trade, which gives a latency comparison between the two feeds that
does not depend on the local clock.

**Two threads per stream.** The network thread blocks on the socket, stamps each message with
`CLOCK_REALTIME` and `CLOCK_MONOTONIC` the moment `SSL_read` returns, and hands it over through a lock-free
single-producer/single-consumer ring (`src/spsc.hpp`). The processing thread writes the raw log, parses,
maintains the book and fetches REST snapshots. Disk writes and a one-second snapshot download therefore never
delay the read, or the timestamp, of the next message. The ring never drops: if it fills, the network thread
waits and counts the wait (zero waits in the sample run).

**Websocket client.** `src/net.cpp` is a small RFC 6455 client over OpenSSL (TLS with certificate and hostname
verification, HTTP upgrade, framing, ping/pong, fragmentation) rather than a library, so that the receive
timestamp is taken at a known point with no library threads or buffering in between. REST snapshots use
libcurl.

**Two output files per stream.**

- `<stream>.raw` is lossless: every websocket message and every REST snapshot, byte for byte, each prefixed by a
  24-byte header (length, kind, both local timestamps). Snapshots sit in stream order, so the file replays
  exactly.
- `<stream>.events` is fixed 80-byte records, one per book message or trade: local and exchange timestamps,
  best bid/ask after the message, trade price/size, sequence number. Prices are integers in units of 10⁻⁸,
  parsed from the decimal strings without passing through floating point.

The processors (`src/venues.cpp`) are pure functions of their input records, so live capture, `latcap replay`
and the tests run the same code. Replaying a `.raw` file reproduces the live `.events` file byte for byte.

**Tests.** Catch2 tests cover decimal and timestamp parsing, websocket framing (including the RFC's masking
example), the ring buffer (a two-thread test meant for ThreadSanitizer), and each venue's sync and gap logic
on real recorded messages with messages deleted to create gaps. They pass locally (macOS, Apple clang) under
AddressSanitizer + UndefinedBehaviorSanitizer and under ThreadSanitizer; the GitHub Actions workflow runs the
same on Ubuntu and macOS.

## Limitations

- **The local clock is not controlled.** Latency is local receive time minus the exchange's timestamp, and the
  recording machine's clock was measured with `sntp` at about 0.11 s behind true time, ±~0.04 s. Absolute
  latencies are therefore uncertain by tens of milliseconds; only same-clock differences (jitter,
  inter-arrival, feed-vs-feed) are reliable. AWS hosts near each venue with chrony/PTP clock discipline and a
  measured offset are the next phase.
- One 40-minute sample from a home Wi-Fi connection in Europe; nothing here generalises to other times,
  connections or volatility regimes.
- Binance's `depth@100ms` book is batched every 100 ms, which limits how precisely a Binance move can be
  placed in time. `bookTicker` is the planned replacement for the lead-lag work.
- Binance quotes BTC in USDT, Coinbase in USD; the analysis uses price *changes*, not levels.
- The receive timestamp is taken in user space after TLS decryption, not at the network card.
- Captures have only been run on macOS. The Linux build is set up in CI but has not been run on Linux yet.
- Public market data only; the tool places no orders.
