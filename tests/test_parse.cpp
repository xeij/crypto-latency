#include <catch2/catch_test_macros.hpp>
#include <thread>

#include "core.hpp"
#include "spsc.hpp"

using namespace lat;

TEST_CASE("parse_e8 is exact fixed point") {
    CHECK(parse_e8("61162.07000000") == 6'116'207'000'000);
    CHECK(parse_e8("61106.13") == 6'110'613'000'000);
    CHECK(parse_e8("0.00000004") == 4);
    CHECK(parse_e8("0.0000765") == 7650);
    CHECK(parse_e8("0") == 0);
    CHECK(parse_e8("12") == 1'200'000'000);
    CHECK(parse_e8("-1.5") == -150'000'000);
    CHECK(parse_e8("1.123456789") == 112'345'678);  // 9th decimal truncated
    CHECK(parse_e8("92233720367.00000000") == 9'223'372'036'700'000'000);
    CHECK_FALSE(parse_e8("92233720368"));  // would overflow int64 in 1e-8 units
    CHECK_FALSE(parse_e8(""));
    CHECK_FALSE(parse_e8("."));
    CHECK_FALSE(parse_e8("1.2.3"));
    CHECK_FALSE(parse_e8("1e5"));
}

TEST_CASE("parse_iso8601_ns handles every fraction width the feeds send") {
    // 2026-12-01T13:04:18Z = 1796130258 s since the epoch
    const int64_t base = 1'796'130'258LL * 1'000'000'000;
    CHECK(parse_iso8601_ns("2026-12-01T13:04:18Z") == base);
    CHECK(parse_iso8601_ns("2026-12-01T13:04:18.676706Z") == base + 676'706'000);      // trades: 6 digits
    CHECK(parse_iso8601_ns("2026-12-01T13:04:18.62125831Z") == base + 621'258'310);    // envelope: 8 digits
    CHECK(parse_iso8601_ns("2026-12-01T13:04:18.676706081Z") == base + 676'706'081);   // envelope: 9 digits
    CHECK(parse_iso8601_ns("1970-01-01T00:00:00Z") == 0);
    CHECK(parse_iso8601_ns("2024-02-29T00:00:00Z") == 1'709'164'800LL * 1'000'000'000);  // leap day
    CHECK_FALSE(parse_iso8601_ns("2023-02-29T00:00:00Z"));
    CHECK_FALSE(parse_iso8601_ns("2026-12-01 13:04:18Z"));
    CHECK_FALSE(parse_iso8601_ns("2026-12-01T13:04:18.5"));
    CHECK_FALSE(parse_iso8601_ns("2026-13-01T13:04:18Z"));
}

TEST_CASE("Book keeps best bid/ask and deletes zero-size levels") {
    Book b;
    b.set(true, 100, 5);
    b.set(true, 101, 1);
    b.set(false, 103, 2);
    b.set(false, 102, 2);
    CHECK(b.best_bid() == 101);
    CHECK(b.best_ask() == 102);
    b.set(true, 101, 0);
    b.set(false, 102, 0);
    CHECK(b.best_bid() == 100);
    CHECK(b.best_ask() == 103);
    b.clear();
    CHECK(b.best_bid() == 0);
}

TEST_CASE("SpscRing: FIFO, full and empty") {
    SpscRing<int, 4> r;
    CHECK(r.front() == nullptr);
    for (int i = 0; i < 4; ++i) {
        int* s = r.claim();
        REQUIRE(s);
        *s = i;
        r.publish();
    }
    CHECK(r.claim() == nullptr);
    for (int i = 0; i < 4; ++i) {
        int* s = r.front();
        REQUIRE(s);
        CHECK(*s == i);
        r.pop();
    }
    CHECK(r.front() == nullptr);
}

TEST_CASE("SpscRing: two threads, every item arrives once and in order") {
    // Run under -fsanitize=thread in CI: a missing acquire/release shows up here as a data race.
    constexpr uint64_t n = 1'000'000;
    SpscRing<uint64_t, 1024> r;
    std::thread producer([&] {
        for (uint64_t i = 0; i < n; ++i) {
            uint64_t* s;
            while (!(s = r.claim())) std::this_thread::yield();
            *s = i;
            r.publish();
        }
    });
    uint64_t expected = 0;
    bool ordered = true;
    while (expected < n) {
        if (uint64_t* s = r.front()) {
            ordered &= *s == expected++;
            r.pop();
        }
    }
    producer.join();
    CHECK(ordered);
}
