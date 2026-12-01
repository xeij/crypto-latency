// Per-venue message processors. Pure: they take raw records in, keep book/sequence state and append Events.
// No sockets or files here, so the live capture, offline replay and the tests all drive the same code.
#pragma once
#include <simdjson.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "core.hpp"

namespace lat {

struct Stats {
    uint64_t messages = 0, bytes = 0, gaps = 0, snapshots = 0, dropped = 0, crossed = 0, parse_errors = 0;
};

class Processor {
public:
    virtual ~Processor() = default;

    // Feed one record. Never throws on bad JSON: the message is counted in stats.parse_errors and skipped.
    void on_record(RawKind kind, int64_t rt_ns, int64_t mono_ns, std::string_view payload);

    // Requests for the driver, cleared when taken.
    bool take_snapshot_request() { return std::exchange(want_snapshot_, false); }   // fetch snapshot_url()
    bool take_reconnect_request() { return std::exchange(want_reconnect_, false); } // drop and reopen the socket
    virtual std::string snapshot_url() const { return {}; }

    std::vector<Event> out;  // events produced so far; the driver writes and clears it
    Stats stats;

protected:
    virtual void handle(RawKind kind, simdjson::ondemand::document& doc) = 0;
    virtual void reset() = 0;  // new connection: forget sequence state
    Event& emit(Kind kind, uint64_t seq = 0);
    Event& emit_book(Kind kind, uint64_t seq, uint32_t n_updates, bool synced);

    Book book_;
    int64_t rt_ = 0, mono_ = 0;  // stamps of the record being processed
    bool want_snapshot_ = false, want_reconnect_ = false;

private:
    simdjson::ondemand::parser parser_;
    std::string scratch_;  // copy of the payload with the zero padding simdjson reads past the end into
};

// Binance spot combined stream: btcusdt@depth@100ms + btcusdt@trade (timeUnit=MICROSECOND).
// Diff-depth sync rule from Binance's docs: after a REST snapshot with lastUpdateId L, drop events with u <= L;
// the first applied event must have U <= L+1 <= u; after that every event must have U == previous u + 1.
class Binance final : public Processor {
public:
    std::string snapshot_url() const override {
        return "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000";
    }

private:
    void handle(RawKind kind, simdjson::ondemand::document& doc) override;
    void reset() override;
    enum class State { NeedSnapshot, AwaitFirst, Synced } state_ = State::NeedSnapshot;
    uint64_t last_u_ = 0, last_trade_ = 0;
};

// Coinbase Advanced Trade public feed: level2 + market_trades + heartbeats on one connection.
// sequence_num counts every message on the connection; a skip means a lost message. The only way to get a new
// level2 snapshot is a new subscription, so a gap asks the driver to reconnect.
class CoinbaseAT final : public Processor {
private:
    void handle(RawKind kind, simdjson::ondemand::document& doc) override;
    void reset() override;
    bool synced_ = false;
    int64_t last_seq_ = -1;
};

// Coinbase Exchange public "matches" channel (level2/full need API keys). Stateless apart from trade_id,
// which is consecutive per product, so a skip is a missed trade. Trades can't be re-snapshotted; gaps are logged.
class CoinbaseEx final : public Processor {
private:
    void handle(RawKind kind, simdjson::ondemand::document& doc) override;
    void reset() override { last_trade_ = 0; }
    uint64_t last_trade_ = 0;
};

std::unique_ptr<Processor> make_processor(std::string_view stream);

}  // namespace lat
