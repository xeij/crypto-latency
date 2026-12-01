// latcap: record public market data losslessly and turn it into fixed-size binary events.
//
//   latcap capture <out_dir> <seconds> [binance,cb_at,cb_ex]
//   latcap replay  <stream> <in.raw> <out.events>
//
// Per stream, two threads joined by an SPSC ring: the network thread only reads, timestamps and hands the
// message over; the processing thread writes the raw log, parses, keeps the book and fetches snapshots.
// So a slow disk write or a 1 s REST snapshot never delays the read (and receive timestamp) of the next message.
#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <curl/curl.h>

#include "net.hpp"
#include "spsc.hpp"
#include "venues.hpp"

using namespace lat;
using namespace std::chrono_literals;

namespace {

std::atomic<bool> g_stop{false};

struct StreamCfg {
    std::string name, host, port, target;
    std::vector<std::string> subscribe;
};

const std::vector<StreamCfg> kStreams = {
    {"binance", "stream.binance.com", "9443",
     "/stream?streams=btcusdt@depth@100ms/btcusdt@trade&timeUnit=MICROSECOND", {}},
    {"cb_at", "advanced-trade-ws.coinbase.com", "443", "/",
     {R"({"type":"subscribe","product_ids":["BTC-USD"],"channel":"level2"})",
      R"({"type":"subscribe","product_ids":["BTC-USD"],"channel":"market_trades"})",
      R"({"type":"subscribe","product_ids":["BTC-USD"],"channel":"heartbeats"})"}},
    {"cb_ex", "ws-feed.exchange.coinbase.com", "443", "/",
     {R"({"type":"subscribe","product_ids":["BTC-USD"],"channels":["matches","heartbeat"]})"}},
};

FILE* open_out(const std::string& path, const char magic[8]) {
    FILE* f = std::fopen(path.c_str(), "wb");
    if (!f) throw std::runtime_error("cannot open " + path);
    std::setvbuf(f, nullptr, _IOFBF, 1 << 20);
    std::fwrite(magic, 1, 8, f);
    return f;
}

class Writer {
public:
    Writer(const std::string& events_path, const std::string& raw_path)
        : evt_(open_out(events_path, "LATEVT1")), raw_(raw_path.empty() ? nullptr : open_out(raw_path, "LATRAW1")) {}
    ~Writer() {
        flush();
        std::fclose(evt_);
        if (raw_) std::fclose(raw_);
    }
    void raw(RawKind k, int64_t rt, int64_t mono, std::string_view p) {
        RawHeader h{uint32_t(p.size()), k, {}, rt, mono};
        std::fwrite(&h, sizeof h, 1, raw_);
        std::fwrite(p.data(), 1, p.size(), raw_);
    }
    void events(std::vector<Event>& v) {
        std::fwrite(v.data(), sizeof(Event), v.size(), evt_);
        v.clear();
    }
    void flush() {
        std::fflush(evt_);
        if (raw_) std::fflush(raw_);
        if (std::ferror(evt_) || (raw_ && std::ferror(raw_))) {
            std::cerr << "write error, stopping: " << std::strerror(errno) << "\n";
            g_stop = true;  // a lossless recorder that can't write must not keep pretending
        }
    }

private:
    FILE* evt_;
    FILE* raw_;
};

struct Slot {
    std::string data;
    int64_t rt = 0, mono = 0;
    RawKind kind = RawKind::Message;
};

class LiveStream {
public:
    LiveStream(const StreamCfg& cfg, const std::string& dir)
        : cfg_(cfg), proc_(make_processor(cfg.name)),
          out_(dir + "/" + cfg.name + ".events", dir + "/" + cfg.name + ".raw") {}

    void start() {
        net_ = std::thread([this] { net_loop(); });
        work_ = std::thread([this] { work_loop(); });
    }
    void stop() { ws_.interrupt(); }
    void join() {
        net_.join();
        work_.join();
    }
    const std::string& name() const { return cfg_.name; }
    uint64_t processed() const { return processed_.load(std::memory_order_relaxed); }
    void report() const {  // call after join()
        const Stats& s = proc_->stats;
        std::cerr << cfg_.name << ": messages=" << s.messages << " bytes=" << s.bytes << " gaps=" << s.gaps
                  << " snapshots=" << s.snapshots << " dropped_presync=" << s.dropped << " crossed=" << s.crossed
                  << " parse_errors=" << s.parse_errors << " connects=" << connects_
                  << " ring_full_waits=" << full_waits_ << "\n";
    }

private:
    void push(RawKind kind, std::string& data, int64_t rt, int64_t mono) {
        Slot* s;
        while (!(s = ring_->claim())) {  // never drop: wait for the consumer (counted, should stay 0)
            ++full_waits_;
            std::this_thread::yield();
        }
        s->kind = kind;
        s->rt = rt;
        s->mono = mono;
        std::swap(s->data, data);  // hand over the buffer, take back the slot's old one (keeps its capacity)
        ring_->publish();
    }
    void push_note(RawKind kind, std::string text) {
        push(kind, text, now_ns(CLOCK_REALTIME), now_ns(CLOCK_MONOTONIC));
    }

    void net_loop() {
        std::string msg;
        int64_t rt, mono;
        int backoff_s = 1;
        while (!g_stop) {
            std::string why;
            try {
                ws_.connect(cfg_.host, cfg_.port, cfg_.target);
                ++connects_;
                push_note(RawKind::Connected, "wss://" + cfg_.host + ":" + cfg_.port + cfg_.target);
                for (const auto& s : cfg_.subscribe) ws_.send_text(s);
                backoff_s = 1;
                while (!g_stop && !reconnect_.exchange(false) && ws_.read(msg, rt, mono))
                    push(RawKind::Message, msg, rt, mono);
                why = g_stop ? "stop" : ws_.error().empty() ? "resync" : ws_.error();
            } catch (const std::exception& e) {
                why = e.what();
            }
            ws_.close();
            push_note(RawKind::Disconnected, why);
            if (g_stop) break;
            std::cerr << cfg_.name << ": disconnected (" << why << ")\n";
            if (why == "resync") continue;
            for (int i = 0; i < backoff_s * 10 && !g_stop; ++i) std::this_thread::sleep_for(100ms);
            backoff_s = std::min(backoff_s * 2, 30);
        }
        net_done_.store(true, std::memory_order_release);
    }

    void process(RawKind kind, int64_t rt, int64_t mono, std::string_view payload) {
        out_.raw(kind, rt, mono, payload);
        proc_->on_record(kind, rt, mono, payload);
        out_.events(proc_->out);
        processed_.fetch_add(1, std::memory_order_relaxed);
    }

    void work_loop() {
        bool want_snapshot = false;
        int64_t last_fetch = 0, last_flush = 0;
        for (;;) {
            if (Slot* s = ring_->front()) {
                process(s->kind, s->rt, s->mono, s->data);
                ring_->pop();
                want_snapshot |= proc_->take_snapshot_request();
                if (proc_->take_reconnect_request()) reconnect_ = true;
            } else if (net_done_.load(std::memory_order_acquire)) {
                if (!ring_->front()) break;  // drained
            } else {
                std::this_thread::sleep_for(200us);
            }
            int64_t now = now_ns(CLOCK_MONOTONIC);
            if (now - last_flush > 100'000'000) {
                out_.flush();
                last_flush = now;
            }
            // Snapshots are fetched here, not on the network thread, so the stream keeps being read meanwhile.
            // At most one request per 2 s keeps a resync loop well inside Binance's REST weight limits.
            if (want_snapshot && !g_stop && now - last_fetch > 2'000'000'000) {
                last_fetch = now;
                try {
                    std::string body = https_get(proc_->snapshot_url());
                    process(RawKind::Snapshot, now_ns(CLOCK_REALTIME), now_ns(CLOCK_MONOTONIC), body);
                    want_snapshot = false;
                    want_snapshot |= proc_->take_snapshot_request();
                } catch (const std::exception& e) {
                    std::cerr << cfg_.name << ": snapshot failed: " << e.what() << "\n";
                }
            }
        }
        out_.flush();
    }

    const StreamCfg& cfg_;
    std::unique_ptr<Processor> proc_;
    Writer out_;
    std::unique_ptr<SpscRing<Slot, 1 << 14>> ring_ = std::make_unique<SpscRing<Slot, 1 << 14>>();
    WsClient ws_;
    std::atomic<bool> reconnect_{false}, net_done_{false};
    std::atomic<uint64_t> processed_{0};
    uint64_t full_waits_ = 0, connects_ = 0;  // network thread only; read after join
    std::thread net_, work_;
};

int capture(const std::string& dir, int seconds, const std::string& which) {
    std::filesystem::create_directories(dir);
    std::vector<std::unique_ptr<LiveStream>> streams;
    for (const auto& cfg : kStreams)
        if (("," + which + ",").find("," + cfg.name + ",") != std::string::npos)
            streams.push_back(std::make_unique<LiveStream>(cfg, dir));
    if (streams.empty()) throw std::runtime_error("no streams selected");
    for (auto& s : streams) s->start();

    auto t0 = std::chrono::steady_clock::now();
    auto next_status = t0 + 60s;
    while (!g_stop && std::chrono::steady_clock::now() - t0 < std::chrono::seconds(seconds)) {
        std::this_thread::sleep_for(200ms);
        if (std::chrono::steady_clock::now() >= next_status) {
            next_status += 60s;
            std::cerr << "[" << std::chrono::duration_cast<std::chrono::seconds>(next_status - t0 - 60s).count() << "s]";
            for (auto& s : streams) std::cerr << " " << s->name() << "=" << s->processed();
            std::cerr << "\n";
        }
    }
    g_stop = true;
    for (auto& s : streams) s->stop();
    for (auto& s : streams) s->join();
    for (auto& s : streams) s->report();
    return 0;
}

int replay(const std::string& stream, const std::string& in, const std::string& out_path) {
    FILE* f = std::fopen(in.c_str(), "rb");
    char magic[8];
    if (!f || std::fread(magic, 1, 8, f) != 8 || std::memcmp(magic, "LATRAW1", 8) != 0)
        throw std::runtime_error("not a raw log: " + in);
    auto proc = make_processor(stream);
    Writer out(out_path, "");
    RawHeader h;
    std::string payload;
    while (std::fread(&h, sizeof h, 1, f) == 1) {
        payload.resize(h.len);
        if (std::fread(payload.data(), 1, h.len, f) != h.len) {
            std::cerr << "truncated final record ignored\n";
            break;
        }
        proc->on_record(h.kind, h.rt_ns, h.mono_ns, payload);
        out.events(proc->out);
    }
    std::fclose(f);
    const Stats& s = proc->stats;
    std::cerr << stream << ": messages=" << s.messages << " gaps=" << s.gaps << " snapshots=" << s.snapshots
              << " parse_errors=" << s.parse_errors << "\n";
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);  // a dropped TLS socket must surface as a write error, not kill the process
    std::signal(SIGINT, [](int) { g_stop = true; });
    std::signal(SIGTERM, [](int) { g_stop = true; });
    curl_global_init(CURL_GLOBAL_DEFAULT);
    std::vector<std::string> a(argv + 1, argv + argc);
    try {
        if (a.size() >= 3 && a[0] == "capture") return capture(a[1], std::stoi(a[2]), a.size() > 3 ? a[3] : "binance,cb_at,cb_ex");
        if (a.size() == 4 && a[0] == "replay") return replay(a[1], a[2], a[3]);
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
    std::cerr << "usage:\n  latcap capture <out_dir> <seconds> [binance,cb_at,cb_ex]\n"
                 "  latcap replay <stream> <in.raw> <out.events>\n";
    return 2;
}
