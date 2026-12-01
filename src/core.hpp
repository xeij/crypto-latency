// Shared building blocks: clocks, exact decimal/timestamp parsing, on-disk record layouts, a price-level book.
#pragma once
#include <chrono>
#include <cstdint>
#include <ctime>
#include <functional>
#include <map>
#include <optional>
#include <string_view>

namespace lat {

inline int64_t now_ns(clockid_t clock) {
    timespec ts{};
    clock_gettime(clock, &ts);
    return int64_t(ts.tv_sec) * 1'000'000'000 + ts.tv_nsec;
}

// Decimal string -> integer in units of 1e-8 ("61162.07" -> 6'116'207'000'000).
// Exact: prices never pass through a double. Digits past the 8th decimal are truncated
// (none of the three feeds sends more than 8).
inline std::optional<int64_t> parse_e8(std::string_view s) {
    size_t i = 0;
    bool neg = !s.empty() && s[0] == '-';
    if (neg) ++i;
    int64_t whole = 0, frac = 0;
    int frac_digits = 0;
    bool any = false, dot = false;
    for (; i < s.size(); ++i) {
        char c = s[i];
        if (c == '.' && !dot) { dot = true; continue; }
        if (c < '0' || c > '9') return std::nullopt;
        any = true;
        if (!dot) {
            whole = whole * 10 + (c - '0');
            if (whole > 92'233'720'367) return std::nullopt;  // whole * 1e8 would overflow int64
        } else if (frac_digits < 8) {
            frac = frac * 10 + (c - '0');
            ++frac_digits;
        }
    }
    if (!any) return std::nullopt;
    for (; frac_digits < 8; ++frac_digits) frac *= 10;
    int64_t v = whole * 100'000'000 + frac;
    return neg ? -v : v;
}

// "2026-12-01T13:04:18.676706081Z" -> nanoseconds since the Unix epoch (UTC).
// Accepts 0-9 fractional digits; Coinbase sends 6 on trades and 8 or 9 on message timestamps.
inline std::optional<int64_t> parse_iso8601_ns(std::string_view s) {
    if (s.size() < 20 || s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' || s[16] != ':')
        return std::nullopt;
    auto num = [&](size_t pos, size_t len) -> int {
        int v = 0;
        for (size_t k = pos; k < pos + len; ++k) {
            if (s[k] < '0' || s[k] > '9') return -1;
            v = v * 10 + (s[k] - '0');
        }
        return v;
    };
    int Y = num(0, 4), M = num(5, 2), D = num(8, 2), h = num(11, 2), m = num(14, 2), sec = num(17, 2);
    if (Y < 0 || M < 1 || M > 12 || D < 1 || D > 31 || h < 0 || h > 23 || m < 0 || m > 59 || sec < 0 || sec > 60)
        return std::nullopt;
    size_t i = 19;
    int64_t frac = 0;
    int digits = 0;
    if (s[i] == '.') {
        for (++i; i < s.size() && s[i] >= '0' && s[i] <= '9'; ++i)
            if (digits < 9) { frac = frac * 10 + (s[i] - '0'); ++digits; }
    }
    if (i != s.size() - 1 || s[i] != 'Z') return std::nullopt;
    for (; digits < 9; ++digits) frac *= 10;
    using namespace std::chrono;
    year_month_day ymd{year{Y}, month{unsigned(M)}, day{unsigned(D)}};
    if (!ymd.ok()) return std::nullopt;  // check before converting: sys_days would roll Feb 30 into March
    auto days = sys_days{ymd};
    int64_t secs = days.time_since_epoch().count() * 86'400LL + h * 3600 + m * 60 + sec;
    return secs * 1'000'000'000 + frac;
}

// ---- On-disk formats -------------------------------------------------------------------------
// <stream>.raw    : "LATRAW1\0", then [RawHeader][payload bytes] repeated. Every websocket message
//                   and every REST snapshot, byte for byte, in the order the processor saw them.
// <stream>.events : "LATEVT1\0", then fixed 80-byte Event records (one per book message or trade).
// Both are native little-endian; the notebook reads .events with a numpy structured dtype.

enum class RawKind : uint8_t { Message = 0, Snapshot = 1, Connected = 2, Disconnected = 3 };

struct RawHeader {
    uint32_t len;      // payload bytes that follow
    RawKind kind;
    uint8_t pad[3]{};
    int64_t rt_ns;     // CLOCK_REALTIME when the read that completed this message returned
    int64_t mono_ns;   // CLOCK_MONOTONIC at the same instant
};
static_assert(sizeof(RawHeader) == 24);

enum class Kind : uint8_t { Book = 1, Trade = 2, Snapshot = 3, Gap = 4, Connect = 5 };
enum Flags : uint8_t { kSynced = 1, kCrossed = 2 };

struct Event {
    int64_t rt_ns;          // local receive, CLOCK_REALTIME
    int64_t mono_ns;        // local receive, CLOCK_MONOTONIC
    int64_t exch_event_ns;  // venue's time for the underlying event (trade time / book-change time)
    int64_t exch_send_ns;   // venue's time on the message envelope (gateway publish time)
    int64_t bid_e8;         // best bid after this message (0 = none / book not synced)
    int64_t ask_e8;
    int64_t px_e8;          // trade price (trades only)
    int64_t qty_e8;         // trade size (trades only)
    uint64_t seq;           // venue sequence: update id, sequence_num or trade id
    uint32_t n_updates;     // price levels changed by this message
    Kind kind;
    uint8_t side;           // trades: aggressor 1 = buy, 2 = sell, 0 = unknown
    uint8_t flags;
    uint8_t pad{};
};
static_assert(sizeof(Event) == 80);

// Aggregated price-level book. std::map keeps levels sorted, so the best price is begin().
// ponytail: O(log n) node-based map; a flat array indexed by tick is the upgrade if replay speed matters.
struct Book {
    std::map<int64_t, int64_t, std::greater<>> bids;
    std::map<int64_t, int64_t> asks;

    void clear() { bids.clear(); asks.clear(); }
    void set(bool is_bid, int64_t px, int64_t qty) {
        if (is_bid) qty ? void(bids[px] = qty) : void(bids.erase(px));
        else        qty ? void(asks[px] = qty) : void(asks.erase(px));
    }
    int64_t best_bid() const { return bids.empty() ? 0 : bids.begin()->first; }
    int64_t best_ask() const { return asks.empty() ? 0 : asks.begin()->first; }
};

}  // namespace lat
