#include <catch2/catch_test_macros.hpp>
#include <stdexcept>
#include <string>

#include "net.hpp"

using namespace lat;

static std::string server_frame(uint8_t first_byte, const std::string& payload) {
    std::string f(1, char(first_byte));
    size_t n = payload.size();
    if (n < 126) {
        f.push_back(char(n));
    } else if (n < 65536) {
        f.push_back(char(126));
        f.push_back(char(n >> 8));
        f.push_back(char(n));
    } else {
        f.push_back(char(127));
        for (int i = 7; i >= 0; --i) f.push_back(char(uint64_t(n) >> (8 * i)));
    }
    return f + payload;
}

TEST_CASE("parse_frame: the three length encodings") {
    for (size_t n : {size_t(5), size_t(125), size_t(126), size_t(65535), size_t(65536), size_t(200000)}) {
        std::string p(n, 'x');
        std::string buf = server_frame(0x81, p);
        auto f = parse_frame(buf);
        REQUIRE(f);
        CHECK(f->fin);
        CHECK(f->opcode == 1);
        CHECK(f->payload.size() == n);
        CHECK(f->consumed == buf.size());
    }
}

TEST_CASE("parse_frame: waits for the whole frame, leaves the next one alone") {
    std::string two = server_frame(0x01, "hel") + server_frame(0x80, "lo");  // fragmented text message
    for (size_t cut = 0; cut < 5; ++cut) CHECK_FALSE(parse_frame(std::string_view(two).substr(0, cut)));
    auto a = parse_frame(two);
    REQUIRE(a);
    CHECK_FALSE(a->fin);
    CHECK(a->payload == "hel");
    auto b = parse_frame(std::string_view(two).substr(a->consumed));
    REQUIRE(b);
    CHECK(b->fin);
    CHECK(b->opcode == 0);  // continuation
    CHECK(b->payload == "lo");
}

TEST_CASE("parse_frame rejects masked server frames") {
    std::string bad = "\x81\x85" + std::string("abcd") + "hello";
    CHECK_THROWS_AS(parse_frame(bad), std::runtime_error);
}

TEST_CASE("encode_frame masks the payload (RFC 6455 section 5.7 example)") {
    std::string f = encode_frame(1, "Hello", 0x37fa213d);
    CHECK(f == std::string("\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58", 11));
    std::string big = encode_frame(9, std::string(300, 'a'), 0);
    CHECK(uint8_t(big[1]) == (0x80 | 126));
    CHECK(big.size() == 2 + 2 + 4 + 300);
}
