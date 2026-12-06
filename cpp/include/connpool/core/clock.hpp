// Time abstraction so every time-dependent rule is deterministic in tests. Time is measured
// in `double` seconds (like every sibling implementation).
#ifndef CONNPOOL_CORE_CLOCK_HPP
#define CONNPOOL_CORE_CLOCK_HPP

#include <chrono>
#include <mutex>
#include <thread>

namespace connpool {

// A monotonic time source. The pool uses the injected clock for *logical* time (connection
// age, idle time, breaker recovery, retry backoff); real-time blocking in the async pool is
// driven by the timer thread, not the clock (exactly as Python's `asyncio.timeout` ignores the
// injected clock).
class Clock {
public:
    virtual ~Clock() = default;

    // Monotonically increasing time, in seconds.
    [[nodiscard]] virtual double monotonic() const = 0;

    // Blocks for the given number of seconds (no-op for `seconds <= 0`).
    virtual void sleep(double seconds) = 0;

    // Whether this is a logical (manual) clock. The async pool uses this to decide how to sleep
    // for retry backoff: a manual clock advances logical time and resumes immediately (the twin
    // of Python's `asyncio.sleep(0)` after advancing); a real clock schedules a real timer on
    // the executor. Mirrors the sibling ports' `Clock::sleep_async` split. Defaults to false.
    [[nodiscard]] virtual bool is_logical() const { return false; }

    // For a logical clock, advances time by `seconds` (used by the async pool's backoff before
    // an immediate resume). No-op on a real clock.
    virtual void advance_logical(double /*seconds*/) {}
};

// Real wall-clock time (the default). Anchored at construction so `monotonic` starts near 0.
class SystemClock : public Clock {
public:
    SystemClock() : start_(std::chrono::steady_clock::now()) {}

    [[nodiscard]] double monotonic() const override {
        std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start_;
        return elapsed.count();
    }

    void sleep(double seconds) override {
        if (seconds > 0.0) {
            std::this_thread::sleep_for(std::chrono::duration<double>(seconds));
        }
    }

private:
    std::chrono::steady_clock::time_point start_;
};

// A fake clock for tests: time moves only when you tell it to; sleeping just advances it.
// Use `1000.0` as the start to match the other languages' default.
class ManualClock : public Clock {
public:
    explicit ManualClock(double start) : now_(start) {}

    [[nodiscard]] double monotonic() const override {
        std::lock_guard<std::mutex> lock(mu_);
        return now_;
    }

    void sleep(double seconds) override { advance(seconds); }

    [[nodiscard]] bool is_logical() const override { return true; }

    void advance_logical(double seconds) override { advance(seconds); }

    // Moves the clock forward by `seconds`.
    void advance(double seconds) {
        std::lock_guard<std::mutex> lock(mu_);
        now_ += seconds;
    }

private:
    mutable std::mutex mu_;
    double now_;
};

}  // namespace connpool

#endif  // CONNPOOL_CORE_CLOCK_HPP
