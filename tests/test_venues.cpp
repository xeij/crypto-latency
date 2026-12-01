// Samples in tests/samples are real messages from a capture on 2026-12-01 (snapshots trimmed to 5 levels a side).
// Gap tests delete messages from that real sequence rather than inventing new ones.
#include <catch2/catch_test_macros.hpp>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "venues.hpp"

using namespace lat;

namespace {

std::string slurp(const std::string& name) {
    std::ifstream f(std::string(SAMPLES_DIR) + "/" + name);
    REQUIRE(f);
    std::stringstream ss;
    ss << f.rdbuf();
    return ss.str();
}

std::vector<std::string> lines(const std::string& name) {
    std::vector<std::string> v;
    std::istringstream in(slurp(name));
    for (std::string l; std::getline(in, l);)
        if (!l.empty()) v.push_back(l);
    return v;
}

struct Feed {
    std::unique_ptr<Processor> p;
    int64_t t = 0;
    explicit Feed(const char* stream) : p(make_processor(stream)) {}
    void rec(RawKind k, const std::string& payload = "") {
        t += 1;
        p->on_record(k, t, t, payload);
    }
    void msg(const std::string& m) { rec(RawKind::Message, m); }
    size_t count(Kind k) const {
        size_t n = 0;
        for (const auto& e : p->out) n += e.kind == k;
        return n;
    }
};

bool is_depth(const std::string& m) { return m.find("depthUpdate") != std::string::npos; }

// Replace the "lastUpdateId" of the sample snapshot, as if it had been fetched at a different moment.
std::string snapshot_with_id(uint64_t id) {
    std::string s = slurp("binance_snapshot.json");
    auto a = s.find(':') + 1, b = s.find(',');
    return s.substr(0, a) + std::to_string(id) + s.substr(b);
}

uint64_t field_u64(const std::string& m, const std::string& key) {
    auto at = m.find("\"" + key + "\":") + key.size() + 3;
    return std::stoull(m.substr(at));
}

}  // namespace

TEST_CASE("Binance: snapshot then diff stream syncs with no gaps") {
    Feed f("binance");
    f.rec(RawKind::Connected);
    CHECK(f.p->take_snapshot_request());
    f.rec(RawKind::Snapshot, slurp("binance_snapshot.json"));
    for (const auto& m : lines("binance_stream.jsonl")) f.msg(m);

    const Stats& s = f.p->stats;
    CHECK(s.parse_errors == 0);
    CHECK(s.gaps == 0);
    CHECK(s.dropped == 4);  // depth events already contained in the snapshot (u <= lastUpdateId)
    CHECK(f.count(Kind::Snapshot) == 1);
    CHECK(f.count(Kind::Book) == 3);
    CHECK(f.count(Kind::Trade) == 53);
    CHECK_FALSE(f.p->take_snapshot_request());
    for (const auto& e : f.p->out) {
        if (e.kind != Kind::Book) continue;
        CHECK(e.flags == kSynced);
        CHECK(e.bid_e8 > 0);
        CHECK(e.bid_e8 < e.ask_e8);
        CHECK(e.exch_send_ns > 1'700'000'000'000'000'000);  // microseconds were scaled to ns
    }
}

TEST_CASE("Binance: a missing depth event is a gap, and a fresh snapshot resyncs") {
    std::vector<std::string> depth;
    for (const auto& m : lines("binance_stream.jsonl"))
        if (is_depth(m)) depth.push_back(m);
    REQUIRE(depth.size() == 7);  // d0..d3 are inside the snapshot, d4..d6 apply

    Feed f("binance");
    f.rec(RawKind::Connected);
    f.p->take_snapshot_request();
    f.rec(RawKind::Snapshot, slurp("binance_snapshot.json"));
    for (int i = 0; i <= 4; ++i) f.msg(depth[i]);
    f.msg(depth[6]);  // d5 lost
    CHECK(f.p->stats.gaps == 1);
    CHECK(f.count(Kind::Gap) == 1);
    CHECK(f.p->take_snapshot_request());

    // The driver fetches a snapshot taken after d5; d6 must then apply.
    f.rec(RawKind::Snapshot, snapshot_with_id(field_u64(depth[5], "u")));
    f.msg(depth[6]);
    CHECK(f.p->out.back().kind == Kind::Book);
    CHECK(f.p->out.back().seq == field_u64(depth[6], "u"));
    CHECK(f.p->stats.gaps == 1);
}

TEST_CASE("Binance: a snapshot older than the stream is refetched, not applied") {
    std::vector<std::string> depth;
    for (const auto& m : lines("binance_stream.jsonl"))
        if (is_depth(m)) depth.push_back(m);
    Feed f("binance");
    f.rec(RawKind::Connected);
    f.p->take_snapshot_request();
    f.rec(RawKind::Snapshot, snapshot_with_id(field_u64(depth[4], "U") - 100));
    f.msg(depth[4]);
    CHECK(f.p->take_snapshot_request());
    CHECK(f.count(Kind::Book) == 0);
    CHECK(f.p->stats.gaps == 0);
}

TEST_CASE("Binance: a skipped trade id is a gap") {
    Feed f("binance");
    f.rec(RawKind::Connected);
    int trades = 0;
    for (const auto& m : lines("binance_stream.jsonl")) {
        if (is_depth(m)) continue;
        if (++trades == 10) continue;
        f.msg(m);
    }
    CHECK(f.p->stats.gaps == 1);
    CHECK(f.count(Kind::Trade) == 52);
}

TEST_CASE("Coinbase AT: snapshot, updates and trades with no gaps") {
    Feed f("cb_at");
    f.rec(RawKind::Connected);
    for (const auto& m : lines("cb_at.jsonl")) f.msg(m);
    const Stats& s = f.p->stats;
    CHECK(s.parse_errors == 0);
    CHECK(s.gaps == 0);
    CHECK(s.snapshots == 1);
    CHECK(f.count(Kind::Snapshot) == 1);
    CHECK(f.count(Kind::Book) == 17);
    CHECK_FALSE(f.p->take_reconnect_request());
    uint64_t prev = 0;
    for (const auto& e : f.p->out) {
        if (e.kind == Kind::Trade) {
            CHECK(e.seq > prev);  // emitted oldest first although the feed lists newest first
            prev = e.seq;
            CHECK((e.side == 1 || e.side == 2));
            CHECK(e.exch_event_ns <= e.exch_send_ns);
        }
        if (e.kind == Kind::Book) CHECK(e.bid_e8 < e.ask_e8);
    }
    CHECK(prev > 0);
}

TEST_CASE("Coinbase AT: a skipped sequence_num requests a reconnect; a new connection resyncs") {
    auto msgs = lines("cb_at.jsonl");
    Feed f("cb_at");
    f.rec(RawKind::Connected);
    for (size_t i = 0; i < msgs.size(); ++i)
        if (i != 10) f.msg(msgs[i]);
    CHECK(f.p->stats.gaps == 1);
    CHECK(f.p->take_reconnect_request());
    size_t books_before = f.count(Kind::Book);
    CHECK(books_before == 4);  // seq 1, 7, 8, 9; nothing after the gap at 10 while the book is stale

    f.rec(RawKind::Connected);
    for (const auto& m : msgs) f.msg(m);
    CHECK(f.p->stats.gaps == 1);
    CHECK(f.count(Kind::Book) == books_before + 17);
}

TEST_CASE("Coinbase Exchange: matches become trades; a skipped trade_id is a gap") {
    auto msgs = lines("cb_ex.jsonl");
    Feed ok("cb_ex");
    ok.rec(RawKind::Connected);
    for (const auto& m : msgs) ok.msg(m);
    CHECK(ok.p->stats.gaps == 0);
    CHECK(ok.count(Kind::Trade) == 20);  // last_match is history and isn't emitted

    Feed gap("cb_ex");
    gap.rec(RawKind::Connected);
    for (size_t i = 0; i < msgs.size(); ++i)
        if (i != 6) gap.msg(msgs[i]);
    CHECK(gap.p->stats.gaps == 1);
    CHECK(gap.count(Kind::Trade) == 19);
}

TEST_CASE("Malformed JSON is counted and skipped, never thrown") {
    Feed f("cb_ex");
    f.msg("{\"type\":\"match\",\"trade_id\":");
    f.msg("not json");
    CHECK(f.p->stats.parse_errors == 2);
    CHECK(f.p->out.empty());
}
