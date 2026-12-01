#include "venues.hpp"

#include <algorithm>
#include <charconv>
#include <stdexcept>

namespace lat {

using simdjson::ondemand::array;
using simdjson::ondemand::document;
using simdjson::ondemand::object;
using simdjson::ondemand::value;

namespace {

int64_t e8(value v) {
    auto r = parse_e8(v.get_string());
    if (!r) throw std::runtime_error("bad decimal");
    return *r;
}

int64_t iso(value v) {
    auto r = parse_iso8601_ns(v.get_string());
    if (!r) throw std::runtime_error("bad timestamp");
    return *r;
}

uint64_t u64_from_string(std::string_view s) {
    uint64_t x = 0;
    if (std::from_chars(s.data(), s.data() + s.size(), x).ec != std::errc{}) throw std::runtime_error("bad id");
    return x;
}

// [[price, qty], ...] -> book. Returns the number of levels touched.
uint32_t apply_levels(Book& book, bool is_bid, value levels) {
    uint32_t n = 0;
    for (array lvl : levels.get_array()) {
        auto it = lvl.begin();
        int64_t px = e8(*it);
        ++it;
        book.set(is_bid, px, e8(*it));
        ++n;
    }
    return n;
}

}  // namespace

void Processor::on_record(RawKind kind, int64_t rt_ns, int64_t mono_ns, std::string_view payload) {
    rt_ = rt_ns;
    mono_ = mono_ns;
    if (kind == RawKind::Connected) {
        reset();
        emit(Kind::Connect);
        return;
    }
    if (kind == RawKind::Disconnected) return;
    if (kind == RawKind::Message) ++stats.messages;
    stats.bytes += payload.size();
    scratch_.assign(payload);
    scratch_.resize(payload.size() + simdjson::SIMDJSON_PADDING);
    try {
        document doc = parser_.iterate(scratch_.data(), payload.size(), scratch_.size());
        handle(kind, doc);
    } catch (const std::exception&) {
        // ponytail: counted, not resynced. A book message that fails half-way would leave the book wrong;
        // parse_errors has been 0 on every capture so far, add a forced resync here if it ever isn't.
        ++stats.parse_errors;
    }
}

Event& Processor::emit(Kind kind, uint64_t seq) {
    Event e{};
    e.rt_ns = rt_;
    e.mono_ns = mono_;
    e.kind = kind;
    e.seq = seq;
    out.push_back(e);
    return out.back();
}

Event& Processor::emit_book(Kind kind, uint64_t seq, uint32_t n_updates, bool synced) {
    Event& e = emit(kind, seq);
    e.n_updates = n_updates;
    if (synced) {
        e.bid_e8 = book_.best_bid();
        e.ask_e8 = book_.best_ask();
        e.flags = kSynced;
        if (e.bid_e8 && e.ask_e8 && e.bid_e8 >= e.ask_e8) {
            e.flags |= kCrossed;
            if (kind != Kind::Trade) ++stats.crossed;
        }
    }
    return e;
}

// ---- Binance -------------------------------------------------------------------------------------------

void Binance::reset() {
    state_ = State::NeedSnapshot;
    last_trade_ = 0;
    want_snapshot_ = true;
}

void Binance::handle(RawKind kind, document& doc) {
    if (kind == RawKind::Snapshot) {
        uint64_t last_id = doc["lastUpdateId"].get_uint64();
        book_.clear();
        uint32_t n = apply_levels(book_, true, doc["bids"]);
        n += apply_levels(book_, false, doc["asks"]);
        last_u_ = last_id;
        state_ = State::AwaitFirst;
        ++stats.snapshots;
        emit_book(Kind::Snapshot, last_id, n, true);
        return;
    }

    object data = doc["data"];
    std::string_view type = data["e"].get_string();
    if (type == "trade") {
        uint64_t id = data["t"].get_uint64();
        if (last_trade_ && id != last_trade_ + 1) {
            ++stats.gaps;
            emit(Kind::Gap, id);
        }
        last_trade_ = id;
        int64_t sent = data["E"].get_int64() * 1000;  // timeUnit=MICROSECOND
        Event& e = emit_book(Kind::Trade, id, 0, state_ == State::Synced);
        e.exch_send_ns = sent;
        e.px_e8 = e8(data["p"]);
        e.qty_e8 = e8(data["q"]);
        e.exch_event_ns = data["T"].get_int64() * 1000;
        e.side = data["m"].get_bool() ? 2 : 1;  // m: buyer was the maker, so the seller hit the bid
        return;
    }
    if (type != "depthUpdate") return;

    int64_t sent = data["E"].get_int64() * 1000;
    uint64_t first = data["U"].get_uint64(), last = data["u"].get_uint64();
    if (state_ == State::NeedSnapshot) { ++stats.dropped; return; }
    if (state_ == State::AwaitFirst) {
        if (last <= last_u_) { ++stats.dropped; return; }  // already inside the snapshot
        if (first > last_u_ + 1) {                          // snapshot older than the stream: fetch again
            ++stats.dropped;
            state_ = State::NeedSnapshot;
            want_snapshot_ = true;
            return;
        }
        state_ = State::Synced;
    } else if (first != last_u_ + 1) {
        ++stats.gaps;
        emit(Kind::Gap, first);
        state_ = State::NeedSnapshot;
        want_snapshot_ = true;
        return;
    }
    last_u_ = last;
    uint32_t n = apply_levels(book_, true, data["b"]);
    n += apply_levels(book_, false, data["a"]);
    Event& e = emit_book(Kind::Book, last, n, true);
    e.exch_event_ns = e.exch_send_ns = sent;  // depth@100ms carries one time: when the batch was published
}

// ---- Coinbase Advanced Trade ---------------------------------------------------------------------------

void CoinbaseAT::reset() {
    synced_ = false;
    last_seq_ = -1;
    book_.clear();
}

void CoinbaseAT::handle(RawKind, document& doc) {
    std::string_view channel = doc["channel"].get_string();
    int64_t sent = iso(doc["timestamp"]);
    int64_t seq = doc["sequence_num"].get_int64();
    if (last_seq_ >= 0 && seq != last_seq_ + 1) {
        ++stats.gaps;
        emit(Kind::Gap, uint64_t(seq));
        synced_ = false;
        want_reconnect_ = true;
    }
    last_seq_ = seq;

    if (channel == "l2_data") {
        for (object ev : doc["events"]) {
            bool snap = ev["type"].get_string().value() == "snapshot";
            if (snap) book_.clear();
            uint32_t n = 0;
            int64_t newest = 0;
            for (object u : ev["updates"]) {
                bool bid = u["side"].get_string().value() == "bid";
                newest = std::max(newest, iso(u["event_time"]));
                int64_t px = e8(u["price_level"]);
                book_.set(bid, px, e8(u["new_quantity"]));
                ++n;
            }
            if (snap) {
                synced_ = true;
                ++stats.snapshots;
            }
            if (!synced_) continue;
            Event& e = emit_book(snap ? Kind::Snapshot : Kind::Book, uint64_t(seq), n, true);
            e.exch_event_ns = newest;
            e.exch_send_ns = sent;
        }
    } else if (channel == "market_trades") {
        for (object ev : doc["events"]) {
            if (ev["type"].get_string().value() != "update") continue;  // "snapshot" = trades from before we connected
            size_t first = out.size();
            for (object t : ev["trades"]) {
                uint64_t id = u64_from_string(t["trade_id"].get_string());
                int64_t px = e8(t["price"]), qty = e8(t["size"]);
                // Verified against the Exchange feed (same trade ids): this is the maker's side, as on Exchange.
                bool maker_buy = t["side"].get_string().value() == "BUY";
                int64_t when = iso(t["time"]);
                Event& e = emit_book(Kind::Trade, id, 0, synced_);
                e.px_e8 = px;
                e.qty_e8 = qty;
                e.side = maker_buy ? 2 : 1;
                e.exch_event_ns = when;
                e.exch_send_ns = sent;
            }
            std::reverse(out.begin() + std::ptrdiff_t(first), out.end());  // the feed lists newest first
        }
    }
}

// ---- Coinbase Exchange ---------------------------------------------------------------------------------

void CoinbaseEx::handle(RawKind, document& doc) {
    std::string_view type = doc["type"].get_string();
    if (type != "match" && type != "last_match") return;
    uint64_t id = doc["trade_id"].get_uint64();
    if (type == "match" && last_trade_ && id != last_trade_ + 1) {
        ++stats.gaps;
        emit(Kind::Gap, id);
    }
    last_trade_ = id;
    if (type == "last_match") return;  // the last trade before we subscribed
    bool maker_buy = doc["side"].get_string().value() == "buy";  // Exchange reports the maker's side
    int64_t qty = e8(doc["size"]), px = e8(doc["price"]);
    int64_t when = iso(doc["time"]);
    Event& e = emit(Kind::Trade, id);
    e.px_e8 = px;
    e.qty_e8 = qty;
    e.side = maker_buy ? 2 : 1;
    e.exch_event_ns = e.exch_send_ns = when;
}

std::unique_ptr<Processor> make_processor(std::string_view stream) {
    if (stream == "binance") return std::make_unique<Binance>();
    if (stream == "cb_at") return std::make_unique<CoinbaseAT>();
    if (stream == "cb_ex") return std::make_unique<CoinbaseEx>();
    throw std::runtime_error("unknown stream: " + std::string(stream));
}

}  // namespace lat
