// Minimal TLS websocket client (RFC 6455) over a blocking socket, plus an HTTPS GET for REST snapshots.
#pragma once
#include <atomic>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

struct ssl_st;
struct ssl_ctx_st;

namespace lat {

struct Frame {
    bool fin;
    uint8_t opcode;           // 0 continuation, 1 text, 2 binary, 8 close, 9 ping, 10 pong
    std::string_view payload; // points into the input buffer
    size_t consumed;          // header + payload bytes
};

// Decode one server->client frame from the front of buf. nullopt = need more bytes.
// Throws on a masked frame (servers must not mask) or a length that can't be real.
std::optional<Frame> parse_frame(std::string_view buf);

// Encode a client->server frame. Clients must mask every frame with a 4-byte key.
std::string encode_frame(uint8_t opcode, std::string_view payload, uint32_t mask_key);

class WsClient {
public:
    WsClient() = default;
    WsClient(const WsClient&) = delete;
    WsClient& operator=(const WsClient&) = delete;
    ~WsClient() { close(); }

    // TCP connect, TLS handshake (SNI + certificate and hostname verification), HTTP upgrade. Throws on failure.
    void connect(const std::string& host, const std::string& port, const std::string& target);

    // Blocks until the next complete text/binary message. Answers pings. rt_ns/mono_ns are taken right after the
    // socket read that completed the message. Returns false on close, timeout or error (see error()).
    bool read(std::string& out, int64_t& rt_ns, int64_t& mono_ns);

    void send_text(std::string_view s) { send_frame(1, s); }
    void close();
    // Safe from another thread: unblocks a read() in progress.
    void interrupt();
    const std::string& error() const { return error_; }

private:
    bool fill();
    void send_frame(uint8_t opcode, std::string_view payload);
    void write_all(std::string_view s);

    std::atomic<int> fd_{-1};
    ssl_ctx_st* ctx_ = nullptr;
    ssl_st* ssl_ = nullptr;
    std::string buf_;
    size_t pos_ = 0;
    int64_t rt_ = 0, mono_ = 0;
    std::string error_;
};

// HTTPS GET via libcurl; throws on transport error or HTTP status >= 400.
std::string https_get(const std::string& url);

}  // namespace lat
