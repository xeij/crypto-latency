# ---
# jupyter:
#   jupytext:
#     text_representation:
#       extension: .py
#       format_name: percent
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# %% [markdown]
# # 01 · Capture overview: message rates, latency, raw lead-lag
#
# One capture of BTC spot from three public feeds, recorded by `latcap` on a home connection in Europe
# (macOS, Wi-Fi):
#
# | stream | feed | what it carries | exchange timestamps |
# |---|---|---|---|
# | `binance` | Binance spot `btcusdt@depth@100ms` + `btcusdt@trade` | book diffs batched every 100 ms, every trade | `E` publish time, `T` trade time (µs) |
# | `cb_at` | Coinbase Advanced Trade `level2` + `market_trades` | every book change, trades in small batches | envelope `timestamp` (ns), per-update `event_time` (µs) |
# | `cb_ex` | Coinbase Exchange `matches` | every trade | `time` (µs) |
#
# Coinbase Exchange's own `level2` and `full` channels now require API keys, so the Coinbase book comes from the
# Advanced Trade feed, which is public and sequenced.
#
# **Clock caveat, read before any latency number below.** Latency here is *local receive time minus
# exchange timestamp*. The local clock is not disciplined to anything better than macOS's default NTP, and
# `sntp` measured it about **0.11 s behind** true time at the start of the run and about **0.15 s behind** at the
# end (each reading ± ~0.04–0.09 s), so it was also drifting. Every absolute latency in this notebook therefore
# carries an unknown error of tens of milliseconds, and the raw numbers for Coinbase come out *negative*. The comparisons that do not depend on the local clock's offset are called out
# as such: inter-arrival times, jitter, and the receive-time gap between the two Coinbase feeds for the same
# trade. Measuring latency properly (an AWS host near each venue, chrony/PTP with a measured offset) is a later
# phase.

# %%
import pathlib
import re
import struct

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

RUN = pathlib.Path("../data/run1")
STREAMS = ["binance", "cb_at", "cb_ex"]
LABEL = {"binance": "Binance", "cb_at": "Coinbase AT", "cb_ex": "Coinbase Exchange"}
COLOR = {"binance": "#2a78d6", "cb_at": "#eb6834", "cb_ex": "#1baf7a"}  # fixed order, validated for CVD

plt.rcParams.update({
    "figure.figsize": (10, 4), "figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": "#e6e5e0", "grid.linewidth": 0.8, "axes.edgecolor": "#b5b4ad",
    "axes.labelcolor": "#52514e", "xtick.color": "#52514e", "ytick.color": "#52514e", "lines.linewidth": 1.8,
    "legend.frameon": False,
})

EVT = np.dtype([("rt", "<i8"), ("mono", "<i8"), ("ev", "<i8"), ("send", "<i8"), ("bid", "<i8"), ("ask", "<i8"),
                ("px", "<i8"), ("qty", "<i8"), ("seq", "<u8"), ("n", "<u4"), ("kind", "u1"), ("side", "u1"),
                ("flags", "u1"), ("pad", "u1")])
BOOK, TRADE, SNAPSHOT, GAP, CONNECT = 1, 2, 3, 4, 5


def load_events(stream):
    a = np.fromfile(RUN / f"{stream}.events", np.uint8, offset=8)
    return a[: len(a) // EVT.itemsize * EVT.itemsize].view(EVT)


def load_raw_headers(stream):
    """kind, rt, mono, len of every record in the lossless log (payloads skipped)."""
    rows = []
    with open(RUN / f"{stream}.raw", "rb") as f:
        assert f.read(8) == b"LATRAW1\0"
        while (h := f.read(24)) and len(h) == 24:
            n, kind, rt, mono = struct.unpack("<IB3xqq", h)
            rows.append((kind, rt, mono, n))
            f.seek(n, 1)
    return pd.DataFrame(rows, columns=["kind", "rt", "mono", "len"])


ev = {s: load_events(s) for s in STREAMS}
raw = {s: load_raw_headers(s) for s in STREAMS}

clock_txt = (RUN / "clock.txt").read_text()
# Two sntp readings at the start and two at the end; true time = local clock + offset.
# The offset is interpolated linearly between the two moments: crude, but it uses both measurements.
blocks = re.split(r"^(?=start|end)", clock_txt, flags=re.M)
sntp = {b.split()[0]: (pd.Timestamp(b.split()[1]).value,
                       1000 * np.mean([float(x) for x in re.findall(r"^([+-]\d+\.\d+) \+/- ", b, re.M)]))
        for b in blocks if b.strip()}
(t_start, off_start), (t_end, off_end) = sntp["start"], sntp["end"]


def offset_ms(rt_ns):
    return np.interp(rt_ns, [t_start, t_end], [off_start, off_end])


print(clock_txt)
print(f"sntp offset: {off_start:+.1f} ms at start, {off_end:+.1f} ms at end "
      f"(local clock behind true time; drift {off_end - off_start:+.1f} ms over the run)")

# %% [markdown]
# ## 1. What was recorded
#
# `messages` counts websocket messages in the lossless `.raw` log. `gaps` are sequence breaks the processors
# detected (Binance `U`/`u` update ids and trade ids, Coinbase AT `sequence_num`, Coinbase Exchange `trade_id`).
# `connects` above 1 would mean a reconnect.

# %%
def summary(s):
    r, e = raw[s], ev[s]
    msgs = r[r.kind == 0]
    return {
        "minutes": (msgs.mono.iloc[-1] - msgs.mono.iloc[0]) / 60e9,
        "messages": len(msgs),
        "MB": r.len.sum() / 1e6,
        "book events": int((e["kind"] == BOOK).sum()),
        "trades": int((e["kind"] == TRADE).sum()),
        "snapshots": int((e["kind"] == SNAPSHOT).sum()),
        "gaps": int((e["kind"] == GAP).sum()),
        "connects": int((e["kind"] == CONNECT).sum()),
        "crossed books": int(((e["flags"] & 2) > 0).sum()),
    }


pd.DataFrame({LABEL[s]: summary(s) for s in STREAMS}).T.round(1)

# %%
print((RUN / "capture.log").read_text())

# %% [markdown]
# ## 2. Message rates

# %%
rates = {}
fig, ax = plt.subplots()
t0 = min(raw[s].mono.iloc[0] for s in STREAMS)
for s in STREAMS:
    m = raw[s][raw[s].kind == 0]
    per_sec = np.bincount(((m.mono - t0) // 1_000_000_000).to_numpy())
    rates[LABEL[s]] = per_sec
    ax.plot(pd.Series(per_sec).rolling(10, center=True).mean(), color=COLOR[s], label=LABEL[s])
ax.set_yscale("log")
ax.set_xlabel("seconds since start")
ax.set_ylabel("messages / s (10 s mean)")
ax.set_title("Message rate per stream")
ax.legend()
plt.show()

pd.DataFrame({k: {"mean/s": v.mean(), "p50/s": np.median(v), "p99/s": np.percentile(v, 99), "max/s": v.max()}
              for k, v in rates.items()}).T.round(1)

# %% [markdown]
# ## 3. Inter-arrival times
#
# Gaps between consecutive messages of the same type, on the local monotonic clock. Book and trade messages are
# separated because they behave differently: Binance publishes depth on a fixed 100 ms timer, while trades
# arrive when they happen. An inter-arrival of exactly 0 means two messages came out of the same socket read.

# %%
def message_times(s, kind):
    e = ev[s]
    t = e["mono"][(e["kind"] == kind) | ((e["kind"] == SNAPSHOT) & (kind == BOOK))]
    if kind == TRADE:  # one message can carry several trades (Coinbase AT); keep one time per message
        t = np.unique(t)
    return t


series = [("binance", BOOK, "Binance depth@100ms"), ("cb_at", BOOK, "Coinbase AT level2"),
          ("binance", TRADE, "Binance trades"), ("cb_at", TRADE, "Coinbase AT trades"),
          ("cb_ex", TRADE, "Coinbase Exchange matches")]
fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
rows = {}
bins = np.logspace(-3, 4, 120)
for s, kind, name in series:
    dt = np.diff(message_times(s, kind)) / 1e6
    rows[name] = {"messages": len(dt) + 1, "p1 ms": np.percentile(dt, 1), "p50 ms": np.median(dt),
                  "p99 ms": np.percentile(dt, 99), "same read %": 100 * (dt == 0).mean()}
    ax = axes[0] if kind == BOOK else axes[1]
    ax.hist(np.clip(dt, 1e-3, None), bins=bins, histtype="step", color=COLOR[s], linewidth=1.8,
            linestyle="-" if s != "cb_ex" else "--", label=name, density=True)
for ax, title in zip(axes, ["Book messages", "Trade messages"]):
    ax.set_xscale("log")
    ax.set_xlabel("inter-arrival (ms, log scale)")
    ax.set_title(title)
    ax.legend(loc="upper left")
axes[0].set_ylabel("density")
plt.show()
pd.DataFrame(rows).T.round(3)

# %% [markdown]
# Binance's depth stream gives a clean jitter measurement that does not depend on the clock offset: the
# exchange stamps each batch on a 100 ms timer, so the spread of *(local inter-arrival − exchange inter-arrival)*
# is the network and TLS path's jitter, independent of the clock offset.

# %%
b = ev["binance"][ev["binance"]["kind"] == BOOK]
jit = (np.diff(b["mono"]) - np.diff(b["send"])) / 1e6
print(f"exchange-side spacing p50 {np.median(np.diff(b['send'])) / 1e6:.2f} ms")
print("receive jitter vs exchange spacing (ms): " + ", ".join(
    f"p{q} {np.percentile(jit, q):+.2f}" for q in [1, 5, 50, 95, 99]) + f", std {jit.std():.2f}")

# %% [markdown]
# ## 4. Local receive time minus exchange timestamp
#
# Two exchange timestamps per message where the venue gives them: **send** is the time on the message
# envelope (when the venue's gateway published it); **event** is when the trade or book change happened in the
# matching engine. Raw numbers use the local clock as is; the last column adds the `sntp` offset interpolated
# to each message's time, which is itself uncertain by about ±40 ms or more.

# %%
lat_rows, lat = {}, {}
for s in STREAMS:
    e = ev[s]
    for kind, kname in [(BOOK, "book"), (TRADE, "trade")]:
        x = e[e["kind"] == kind]
        if len(x) == 0:
            continue
        for stamp in ["send", "ev"]:
            if s == "binance" and kind == BOOK and stamp == "ev":
                continue  # depth@100ms has a single timestamp
            if s == "cb_ex" and stamp == "ev":
                continue  # matches have a single timestamp
            d = (x["rt"] - x[stamp]) / 1e6
            name = f"{LABEL[s]} {kname} ({'envelope' if stamp == 'send' else 'event'} time)"
            lat[name] = (s, d)
            p = np.percentile(d, [1, 5, 50, 95, 99])
            lat_rows[name] = {"n": len(d), "p1": p[0], "p5": p[1], "p50": p[2], "p95": p[3], "p99": p[4],
                              "p50, sntp-corrected": np.median(d + offset_ms(x["rt"]))}
pd.DataFrame(lat_rows).T.round(1)

# %%
fig, ax = plt.subplots()
for name in ["Binance book (envelope time)", "Coinbase AT book (envelope time)",
             "Coinbase Exchange trade (envelope time)"]:
    s, d = lat[name]
    lo, hi = np.percentile(d, [0.5, 99])
    ax.hist(d, bins=np.linspace(lo, hi, 150), histtype="step", color=COLOR[s], linewidth=1.8, density=True,
            label=name.replace(" (envelope time)", ""))
ax.axvline(0, color="#52514e", linewidth=1)
ax.set_xlabel("local receive − exchange publish (ms, local clock uncorrected)")
ax.set_ylabel("density")
ax.set_title("Apparent one-way latency, raw local clock")
ax.legend()
plt.show()

# %% [markdown]
# Stability over the run: the median in each minute. If all three venues move together, the cause is on this
# side (the local clock or the local network), not on any one route. The dotted lines are the same medians with
# the interpolated `sntp` offset added.

# %%
fig, ax = plt.subplots()
for name in ["Binance book (envelope time)", "Coinbase AT book (envelope time)",
             "Coinbase Exchange trade (envelope time)"]:
    s, d = lat[name]
    kind = BOOK if "book" in name else TRADE
    t = (ev[s]["mono"][ev[s]["kind"] == kind] - t0) / 60e9
    rt = ev[s]["rt"][ev[s]["kind"] == kind]
    med = pd.Series(d, index=t).groupby(np.floor(t)).median()
    cor = pd.Series(d + offset_ms(rt), index=t).groupby(np.floor(t)).median()
    ax.plot(med.index, med.values, color=COLOR[s], label=name.replace(" (envelope time)", ""))
    ax.plot(cor.index, cor.values, color=COLOR[s], linestyle=":", linewidth=1.4)
    print(f"{name}: first 5 min p50 {np.median(d[t < 5]):+.1f} ms, last 5 min p50 {np.median(d[t > t.max() - 5]):+.1f} ms")
ax.set_xlabel("minutes since start")
ax.set_ylabel("median latency in minute (ms)\nsolid raw, dotted sntp-corrected")
ax.set_title("Apparent latency over the run")
ax.legend()
plt.show()

# %% [markdown]
# ### The same trade on two Coinbase feeds (no clock offset involved)
#
# Coinbase Advanced Trade and Coinbase Exchange share trade ids. For every trade seen on both, the difference
# of the two *local* receive times is a pure local measurement: the clock offset cancels.

# %%
at = ev["cb_at"][ev["cb_at"]["kind"] == TRADE]
ex = ev["cb_ex"][ev["cb_ex"]["kind"] == TRADE]
common, ia, ie = np.intersect1d(at["seq"], ex["seq"], return_indices=True)
d_recv = (at["mono"][ia] - ex["mono"][ie]) / 1e6
d_stamp = (at["ev"][ia] - ex["ev"][ie]) / 1e6
print(f"trades on both feeds: {len(common)} (AT {len(at)}, Exchange {len(ex)})")
print(f"same price on both: {(at['px'][ia] == ex['px'][ie]).mean():.4f}; same side: {(at['side'][ia] == ex['side'][ie]).mean():.4f}")
print(f"trade timestamps identical: {(d_stamp == 0).mean():.4f}")
print("AT receive − Exchange receive (ms): " + ", ".join(
    f"p{q} {np.percentile(d_recv, q):+.1f}" for q in [1, 5, 25, 50, 75, 95, 99]))
print(f"AT internal: envelope − trade time, p50 {np.median((at['send'] - at['ev']) / 1e6):.1f} ms")

# %% [markdown]
# ## 5. Raw cross-correlation of mid-price changes
#
# Mid = (best bid + best ask) / 2 from each venue's book after every update. Both mids are sampled on a 1 ms
# grid (last value at the end of each millisecond), differenced in log terms, and correlated:
#
# $$c(k) = \operatorname{corr}\big(\Delta m_{\text{Binance}}(t),\; \Delta m_{\text{Coinbase}}(t + k)\big)$$
#
# so a peak at **k > 0 means Binance moves first**. It is computed twice: on the **local receive clock** (what
# a trader at this desk sees, latency included) and on each venue's **own publish timestamps** (closer to when
# the moves happened, but mixing two exchanges' clocks). Binance's book only updates every 100 ms on this
# stream, which caps how sharply the Binance side can be located in time.

# %%
def mid_series(s, clock):
    e = ev[s]
    x = e[((e["kind"] == BOOK) | (e["kind"] == SNAPSHOT)) & ((e["flags"] & 1) == 1) & ((e["flags"] & 2) == 0)]
    t = x[clock].astype(np.int64)
    order = np.argsort(t, kind="stable")
    return t[order], np.log((x["bid"][order] + x["ask"][order]) / 2e8)


def xcorr(clock, max_lag_ms=1000, step_ns=1_000_000):
    (tb, mb), (tc, mc) = mid_series("binance", clock), mid_series("cb_at", clock)
    start, end = max(tb[0], tc[0]), min(tb[-1], tc[-1])
    grid = np.arange(start + step_ns, end, step_ns)
    db = np.diff(mb[np.searchsorted(tb, grid, side="right") - 1])
    dc = np.diff(mc[np.searchsorted(tc, grid, side="right") - 1])
    moved_b, moved_c = (db != 0).mean(), (dc != 0).mean()
    db, dc = db - db.mean(), dc - dc.mean()
    n = len(db)
    size = 1 << int(np.ceil(np.log2(2 * n)))
    full = np.fft.irfft(np.conj(np.fft.rfft(db, size)) * np.fft.rfft(dc, size), size)
    lags = np.arange(-max_lag_ms, max_lag_ms + 1)
    c = full[lags % size] / (n * db.std() * dc.std())  # c[k] = sum_t db[t] dc[t+k] / (n sd sd)
    return lags, c, n, moved_b, moved_c


res = {}
for clock, name in [("mono", "local receive clock"), ("send", "exchange publish clocks")]:
    lags, c, n, fb, fc = xcorr(clock)
    res[name] = c
    print(f"{name}: {n / 60000:.1f} min of 1 ms bins; mid changed in {100 * fb:.1f}% of Binance bins, "
          f"{100 * fc:.1f}% of Coinbase bins; peak c = {c.max():.3f} at k = {lags[c.argmax()]:+d} ms")

fig, axes = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
for ax, (name, c), color in zip(axes, res.items(), ["#2a78d6", "#eb6834"]):
    ax.plot(lags, c, color=color, linewidth=1.2)
    k = lags[c.argmax()]
    ax.annotate(f"peak {c.max():.3f} at {k:+d} ms", (k, c.max()), xytext=(10, -5), textcoords="offset points",
                color="#0b0b0b", fontsize=9)
    ax.axvline(0, color="#52514e", linewidth=1)
    ax.set_ylabel("correlation")
    ax.set_title(name.capitalize())
axes[1].set_xlabel("lag k (ms); k > 0: Binance mid change precedes Coinbase mid change")
plt.tight_layout()
plt.show()

# %%
pick = [-1000, -500, -200, -100, -50, -20, -10, -5, -2, -1, 0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000]
tbl = pd.DataFrame({name: c[np.searchsorted(lags, pick)] for name, c in res.items()}, index=pick)
tbl.index.name = "lag k (ms)"
for name, c in res.items():
    print(f"{name}: sum of c over k>0 (Binance leads) {c[lags > 0].sum():.3f}, "
          f"over k<0 (Coinbase leads) {c[lags < 0].sum():.3f}")
tbl.round(4)

# %% [markdown]
# The 1 ms curve is spiky because mids change in only ~0.1% of milliseconds, so a handful of large moves
# dominate any single lag. Summing c(k) outward from zero (k = 0 excluded) is steadier: the value at |k| = L is
# proportional to the covariance between one venue's 1 ms change and the other venue's total change over the
# next L ms. It is a sum of correlations, not a correlation, so it can exceed 1; what matters is the comparison
# between the two directions. Solid lines are "Binance first" (k > 0), dashed are "Coinbase first" (k < 0).

# %%
fig, ax = plt.subplots()
for (name, c), color in zip(res.items(), ["#2a78d6", "#eb6834"]):
    pos = np.cumsum(c[lags > 0])
    neg = np.cumsum(c[lags < 0][::-1])
    ax.plot(np.arange(1, 1001), pos, color=color, label=f"{name}: Binance first")
    ax.plot(np.arange(1, 1001), neg, color=color, linestyle="--", label=f"{name}: Coinbase first")
ax.set_xscale("log")
ax.set_xlabel("|k| (ms, log scale)")
ax.set_ylabel("cumulative correlation")
ax.set_title("Cumulative cross-correlation by direction")
ax.legend()
fig.savefig("../docs/xcorr_cumulative.png", dpi=130, bbox_inches="tight")
plt.show()
for name, c in res.items():
    print(name + ": " + ", ".join(f"|k|<={L} ms: Binance first {c[(lags > 0) & (lags <= L)].sum():.3f} / "
                                   f"Coinbase first {c[(lags < 0) & (lags >= -L)].sum():.3f}" for L in [10, 100, 1000]))

# %% [markdown]
# ## 6. Where this leaves the study
#
# The summary of results is in the README's *Findings so far*; the numbers there come from the cells above.
# What this notebook cannot say yet:
#
# - **Absolute latency.** The local clock is off by ~0.11 s and only known to ±~0.04 s, so the one-way latency
#   numbers are only good for shape and stability, not level.
# - **Which venue leads, in exchange time.** The publish-clock correlation mixes Binance's and Coinbase's
#   clocks; an offset between them shifts the peak one-for-one.
# - **Binance at sub-100 ms resolution.** `depth@100ms` batches the book; the `bookTicker` stream (every
#   top-of-book change) is the obvious next input.
# - **Whether anything is tradable.** The correlations are of tiny 1 ms mid changes on one 40-minute sample,
#   with no costs. Phase 2 measures latency from colocated hosts with a disciplined clock and asks how much of
#   the correlation survives once a realistic reaction time is subtracted.
