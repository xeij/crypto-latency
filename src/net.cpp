#include "net.hpp"

#include <curl/curl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <stdexcept>

#include "core.hpp"

namespace lat {

std::optional<Frame> parse_frame(std::string_view buf) {
    if (buf.size() < 2) return std::nullopt;
    auto b = [&](size_t i) { return uint8_t(buf[i]); };
    Frame f{bool(b(0) & 0x80), uint8_t(b(0) & 0x0f), {}, 0};
    if (b(1) & 0x80) throw std::runtime_error("server sent a masked frame");
    uint64_t len = b(1) & 0x7f;
    size_t hdr = 2;
    if (len == 126) {
        if (buf.size() < 4) return std::nullopt;
        len = (uint64_t(b(2)) << 8) | b(3);
        hdr = 4;
    } else if (len == 127) {
        if (buf.size() < 10) return std::nullopt;
        len = 0;
        for (int i = 0; i < 8; ++i) len = (len << 8) | b(2 + i);
        hdr = 10;
        if (len > (uint64_t(1) << 32)) throw std::runtime_error("frame length too large");
    }
    if (buf.size() < hdr + len) return std::nullopt;
    f.payload = buf.substr(hdr, len);
    f.consumed = hdr + len;
    return f;
}

std::string encode_frame(uint8_t opcode, std::string_view payload, uint32_t mask_key) {
    std::string out;
    out.push_back(char(0x80 | opcode));  // FIN: we never fragment
    size_t n = payload.size();
    if (n < 126) {
        out.push_back(char(0x80 | n));
    } else if (n < 65536) {
        out.push_back(char(0x80 | 126));
        out.push_back(char(n >> 8));
        out.push_back(char(n));
    } else {
        out.push_back(char(0x80 | 127));
        for (int i = 7; i >= 0; --i) out.push_back(char(uint64_t(n) >> (8 * i)));
    }
    uint8_t mask[4] = {uint8_t(mask_key >> 24), uint8_t(mask_key >> 16), uint8_t(mask_key >> 8), uint8_t(mask_key)};
    out.append(reinterpret_cast<char*>(mask), 4);
    for (size_t i = 0; i < n; ++i) out.push_back(char(payload[i] ^ mask[i % 4]));
    return out;
}

static std::string base64(const unsigned char* p, int n) {
    std::string out(4 * ((n + 2) / 3) + 1, '\0');  // +1: EVP_EncodeBlock writes a trailing NUL
    out.resize(EVP_EncodeBlock(reinterpret_cast<unsigned char*>(out.data()), p, n));
    return out;
}

void WsClient::connect(const std::string& host, const std::string& port, const std::string& target) {
    close();
    error_.clear();

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (int rc = getaddrinfo(host.c_str(), port.c_str(), &hints, &res); rc != 0)
        throw std::runtime_error("getaddrinfo " + host + ": " + gai_strerror(rc));
    int fd = -1;
    for (addrinfo* a = res; a; a = a->ai_next) {
        fd = ::socket(a->ai_family, a->ai_socktype, a->ai_protocol);
        if (fd < 0) continue;
        if (::connect(fd, a->ai_addr, a->ai_addrlen) == 0) break;
        ::close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd < 0) throw std::runtime_error("tcp connect failed: " + host);
    fd_ = fd;

    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);  // pongs/subscribes go out immediately
    timeval tv{30, 0};                                            // no bytes for 30 s = dead connection
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    ctx_ = SSL_CTX_new(TLS_client_method());
    SSL_CTX_set_default_verify_paths(ctx_);
    SSL_CTX_set_verify(ctx_, SSL_VERIFY_PEER, nullptr);
    ssl_ = SSL_new(ctx_);
    SSL_set_fd(ssl_, fd);
    SSL_set_tlsext_host_name(ssl_, host.c_str());
    SSL_set1_host(ssl_, host.c_str());
    if (SSL_connect(ssl_) != 1) throw std::runtime_error("tls handshake failed: " + host);

    unsigned char nonce[16];
    RAND_bytes(nonce, sizeof nonce);
    std::string key = base64(nonce, sizeof nonce);
    std::string host_hdr = port == "443" ? host : host + ":" + port;
    write_all("GET " + target + " HTTP/1.1\r\nHost: " + host_hdr +
              "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + key +
              "\r\nSec-WebSocket-Version: 13\r\nUser-Agent: latcap\r\n\r\n");

    size_t end;
    while ((end = buf_.find("\r\n\r\n")) == std::string::npos)
        if (!fill() || buf_.size() > 65536) throw std::runtime_error("no upgrade response: " + error_);
    std::string head = buf_.substr(0, end);
    if (head.rfind("HTTP/1.1 101", 0) != 0) throw std::runtime_error("upgrade refused: " + head.substr(0, head.find('\r')));

    // The server proves it read our key: Accept = base64(SHA1(key + fixed GUID)).
    std::string guid = key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    unsigned char sha[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(guid.data()), guid.size(), sha);
    std::string lower = head;  // header names are case-insensitive, the base64 value is not
    std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
    size_t at = lower.find("\r\nsec-websocket-accept:");
    if (at == std::string::npos) throw std::runtime_error("missing Sec-WebSocket-Accept");
    size_t v = head.find_first_not_of(' ', at + 23);
    if (head.substr(v, head.find('\r', v) - v) != base64(sha, sizeof sha))
        throw std::runtime_error("bad Sec-WebSocket-Accept");
    pos_ = end + 4;  // anything after the headers is already websocket frames
}

bool WsClient::fill() {
    if (pos_ > 0) { buf_.erase(0, pos_); pos_ = 0; }
    size_t old = buf_.size();
    buf_.resize(old + 65536);
    int n = SSL_read(ssl_, buf_.data() + old, 65536);
    // Timestamp first, before anything else touches the CPU: this is "when the bytes reached us".
    rt_ = now_ns(CLOCK_REALTIME);
    mono_ = now_ns(CLOCK_MONOTONIC);
    if (n <= 0) {
        buf_.resize(old);
        error_ = "read failed (ssl error " + std::to_string(SSL_get_error(ssl_, n)) + ")";
        return false;
    }
    buf_.resize(old + size_t(n));
    return true;
}

bool WsClient::read(std::string& out, int64_t& rt_ns, int64_t& mono_ns) {
    out.clear();
    try {
        for (;;) {
            while (auto f = parse_frame(std::string_view(buf_).substr(pos_))) {
                pos_ += f->consumed;
                switch (f->opcode) {
                    case 9: send_frame(10, f->payload); break;  // ping -> pong with the same payload
                    case 10: break;
                    case 8: error_ = "server closed"; return false;
                    case 0: case 1: case 2:
                        out.append(f->payload);
                        if (f->fin) { rt_ns = rt_; mono_ns = mono_; return true; }
                        break;
                    default: error_ = "unknown opcode"; return false;
                }
            }
            if (!fill()) return false;
        }
    } catch (const std::exception& e) {
        error_ = e.what();
        return false;
    }
}

void WsClient::send_frame(uint8_t opcode, std::string_view payload) {
    uint32_t key;
    RAND_bytes(reinterpret_cast<unsigned char*>(&key), sizeof key);
    write_all(encode_frame(opcode, payload, key));
}

void WsClient::write_all(std::string_view s) {
    while (!s.empty()) {
        int n = SSL_write(ssl_, s.data(), int(s.size()));
        if (n <= 0) throw std::runtime_error("ssl write failed");
        s.remove_prefix(size_t(n));
    }
}

void WsClient::interrupt() {
    int fd = fd_.load();
    if (fd >= 0) ::shutdown(fd, SHUT_RDWR);
}

void WsClient::close() {
    if (ssl_) SSL_free(ssl_);
    if (ctx_) SSL_CTX_free(ctx_);
    ssl_ = nullptr;
    ctx_ = nullptr;
    int fd = fd_.exchange(-1);
    if (fd >= 0) ::close(fd);
    buf_.clear();
    pos_ = 0;
}

std::string https_get(const std::string& url) {
    CURL* c = curl_easy_init();
    if (!c) throw std::runtime_error("curl_easy_init failed");
    std::string body;
    curl_easy_setopt(c, CURLOPT_URL, url.c_str());
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, +[](char* p, size_t s, size_t n, void* u) {
        static_cast<std::string*>(u)->append(p, s * n);
        return s * n;
    });
    curl_easy_setopt(c, CURLOPT_WRITEDATA, &body);
    curl_easy_setopt(c, CURLOPT_TIMEOUT, 15L);
    curl_easy_setopt(c, CURLOPT_FAILONERROR, 1L);
    curl_easy_setopt(c, CURLOPT_ACCEPT_ENCODING, "");
    curl_easy_setopt(c, CURLOPT_USERAGENT, "latcap");
    CURLcode rc = curl_easy_perform(c);
    curl_easy_cleanup(c);
    if (rc != CURLE_OK) throw std::runtime_error(std::string("GET ") + url + ": " + curl_easy_strerror(rc));
    return body;
}

}  // namespace lat
