// Single-producer single-consumer ring buffer. The network thread produces, the processing thread consumes.
#pragma once
#include <array>
#include <atomic>
#include <cstddef>
#include <new>

namespace lat {

// Fixed capacity N (power of two). Slots are reused in place: the producer writes into the slot returned by
// claim() and the consumer reads the slot returned by front(), so a std::string slot keeps its heap buffer
// across laps and the steady state allocates nothing.
//
// head_ is written only by the consumer, tail_ only by the producer. Each side caches the other's index and
// re-reads it (acquire) only when the cache says the ring is full/empty. The release store that publishes a
// slot pairs with the acquire load on the other side, which is what makes the slot's contents visible.
template <class T, size_t N>
class SpscRing {
    static_assert(N >= 2 && (N & (N - 1)) == 0, "N must be a power of two");

public:
    // Producer: slot to fill, or nullptr if full.
    T* claim() {
        size_t t = tail_.load(std::memory_order_relaxed);
        if (t - head_cache_ == N) {
            head_cache_ = head_.load(std::memory_order_acquire);
            if (t - head_cache_ == N) return nullptr;
        }
        return &slots_[t & (N - 1)];
    }
    void publish() { tail_.store(tail_.load(std::memory_order_relaxed) + 1, std::memory_order_release); }

    // Consumer: oldest filled slot, or nullptr if empty.
    T* front() {
        size_t h = head_.load(std::memory_order_relaxed);
        if (h == tail_cache_) {
            tail_cache_ = tail_.load(std::memory_order_acquire);
            if (h == tail_cache_) return nullptr;
        }
        return &slots_[h & (N - 1)];
    }
    void pop() { head_.store(head_.load(std::memory_order_relaxed) + 1, std::memory_order_release); }

private:
    // Separate cache lines so the two threads don't bounce one line between cores (false sharing).
    alignas(64) std::atomic<size_t> head_{0};
    size_t tail_cache_ = 0;  // consumer's copy of tail_
    alignas(64) std::atomic<size_t> tail_{0};
    size_t head_cache_ = 0;  // producer's copy of head_
    alignas(64) std::array<T, N> slots_{};
};

}  // namespace lat
