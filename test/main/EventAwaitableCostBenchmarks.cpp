/*
 * SPDX-FileCopyrightText: 2026 David Brill
 * SPDX-License-Identifier: MIT
 */

#include <algorithm>
#include <boost/capy.hpp>
#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/ex/thread_pool.hpp>
#include <cassert>
#include <chrono>
#include <cinttypes>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <mutex>
#include <stop_token>
#include <system_error>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include "BrilliantESPEventAwaitable/EventAwaitable.hpp"
#include "BrilliantESPEventLoop/EventLoop.hpp"
#include "BrilliantESPRingBuffer/RingBuffer.hpp"
#include "esp_event.h"
#include "esp_event_base.h"
#include "esp_log.h"
#include "esp_pthread.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "unity.h"

ESP_EVENT_DECLARE_BASE(EventAwaitableCostBenchmarkBase);
ESP_EVENT_DEFINE_BASE(EventAwaitableCostBenchmarkBase);

struct EventAwaitableCostBenchmarkTag {};

struct EventAwaitableCostPayload {
  std::uint32_t sequence;
};

namespace brilliant::ESPEventLoop {

  template <>
  struct EventRegistry<EventAwaitableCostBenchmarkTag> {
    using IDs = std::integer_sequence<int, 1>;
  };

  template <>
  struct EventTraits<EventAwaitableCostBenchmarkTag, 1> {
    using type = EventAwaitableCostPayload;

    static auto copy(const void* event) -> type {
      return *static_cast<const type*>(event);
    }
  };

}  // namespace brilliant::ESPEventLoop

namespace {

  using BenchmarkAwaitable =
      brilliant::ESPEventLoop::EventAwaitable<EventAwaitableCostBenchmarkTag,
                                              EventAwaitableCostPayload>;
  using BenchmarkWrapper = BenchmarkAwaitable::Wrapper;
  using brilliant::ESPRingBuffer::NoSplitBuffer;
  namespace capy = boost::capy;

  constexpr std::size_t EVENT_COUNT = 1000;
  constexpr std::size_t WARMUP_ITERATIONS = 3;
  constexpr std::size_t MEASURED_ITERATIONS = 5;
  constexpr std::size_t BUFFER_BACKLOG = EVENT_COUNT + 1;
  constexpr std::size_t EVENT_QUEUE_SIZE = 20;
  // Use one explicit stack size for all pool variants and report its usage.
  constexpr std::size_t PTHREAD_STACK_SIZE = 6144;
  constexpr int EVENT_ID = 1;

  struct TimingSamples {
    std::vector<std::int64_t> post;
    std::vector<std::int64_t> complete;
    std::vector<std::int64_t> drain;
  };

  struct AwaitableResult {
    std::error_code error;
    std::size_t received = 0;
    UBaseType_t stackHighWater = 0;
  };

  class BinarySemaphore {
  public:
    BinarySemaphore() : handle(xSemaphoreCreateBinary()) {}

    ~BinarySemaphore() {
      if (handle) {
        vSemaphoreDelete(handle);
      }
    }

    BinarySemaphore(const BinarySemaphore&) = delete;
    auto operator=(const BinarySemaphore&) -> BinarySemaphore& = delete;

    auto give() const -> bool {
      return handle && xSemaphoreGive(handle) == pdTRUE;
    }

    auto take(TickType_t timeout) const -> bool {
      return handle && xSemaphoreTake(handle, timeout) == pdTRUE;
    }

    SemaphoreHandle_t handle;
  };

  // Benchmark-only mutex and executor handoff control, without buffering.
  class Signal {
  public:
    struct Awaiter {
      explicit Awaiter(Signal& signal) : signal(&signal) {}

      Awaiter(const Awaiter&) = delete;
      auto operator=(const Awaiter&) -> Awaiter& = delete;

      Awaiter(Awaiter&& other) noexcept
          : signal(other.signal),
            continuation(other.continuation),
            executor(other.executor),
            suspended(false) {
        assert(!other.suspended);
      }

      ~Awaiter() {
        if (suspended) {
          std::lock_guard lock(signal->mutex);
          if (signal->waiter == this) {
            signal->waiter = nullptr;
          }
        }
      }

      auto await_ready() -> bool {
        std::lock_guard lock(signal->mutex);
        if (signal->pending == 0) {
          return false;
        }
        --signal->pending;
        return true;
      }

      auto await_suspend(std::coroutine_handle<> handle,
                         capy::io_env const* env) -> std::coroutine_handle<> {
        continuation.h = handle;
        executor = env->executor;
        std::lock_guard lock(signal->mutex);
        if (signal->pending != 0) {
          --signal->pending;
          return handle;
        }
        signal->waiter = this;
        suspended = true;
        return std::noop_coroutine();
      }

      void await_resume() {
        if (!suspended) {
          return;
        }
        std::lock_guard lock(signal->mutex);
        if (signal->waiter == this) {
          signal->waiter = nullptr;
        }
        suspended = false;
      }

      Signal* signal;
      capy::continuation continuation;
      capy::executor_ref executor;
      bool suspended = false;
    };

    auto wait() -> Awaiter { return Awaiter{*this}; }

    void notify() {
      Awaiter* waiter = nullptr;
      {
        std::lock_guard lock(mutex);
        if (this->waiter) {
          waiter = std::exchange(this->waiter, nullptr);
          waiter->suspended = false;
        } else {
          ++pending;
        }
      }
      if (waiter) {
        waiter->executor.post(waiter->continuation);
      }
    }

  private:
    std::mutex mutex;
    Awaiter* waiter = nullptr;
    std::size_t pending = 0;
  };

  auto median(std::vector<std::int64_t> values) -> std::int64_t {
    std::sort(values.begin(), values.end());
    return values[values.size() / 2];
  }

  auto worst(const std::vector<std::int64_t>& values) -> std::int64_t {
    return *std::max_element(values.begin(), values.end());
  }

  void logSamples(const char* label, const TimingSamples& samples) {
    ESP_LOGI("event-cost",
             "%s events=%u post_median_us=%" PRId64 " post_worst_us=%" PRId64
             " complete_median_us=%" PRId64 " complete_worst_us=%" PRId64,
             label, static_cast<unsigned>(EVENT_COUNT), median(samples.post),
             worst(samples.post), median(samples.complete),
             worst(samples.complete));
    if (!samples.drain.empty()) {
      ESP_LOGI("event-cost",
               "%s drain_median_us=%" PRId64 " drain_worst_us=%" PRId64, label,
               median(samples.drain), worst(samples.drain));
    }
  }

  auto makeLoopArgs(char* name) -> esp_event_loop_args_t {
    return {static_cast<std::int32_t>(EVENT_QUEUE_SIZE), name, 20, 2048,
            tskNO_AFFINITY};
  }

  auto postEvents(brilliant::ESPEventLoop::EventLoop& loop) -> std::error_code {
    for (std::size_t i = 0; i < EVENT_COUNT; ++i) {
      const EventAwaitableCostPayload payload{static_cast<std::uint32_t>(i)};
      if (const auto error =
              loop.postEvent(EventAwaitableCostBenchmarkBase, EVENT_ID, payload,
                             std::chrono::milliseconds{100});
          error) {
        return error;
      }
    }
    return {};
  }

  auto consumeSignal(Signal& signal, BinarySemaphore& started,
                     UBaseType_t& stackHighWater,
                     std::size_t count) -> capy::io_task<> {
    started.give();
    for (std::size_t i = 0; i < count; ++i) {
      co_await signal.wait();
    }
    stackHighWater = uxTaskGetStackHighWaterMark(nullptr);
    co_return capy::io_result<>{};
  }

  auto consumeEvents(BenchmarkAwaitable& awaitable, BinarySemaphore& started,
                     AwaitableResult& result,
                     std::size_t count) -> capy::io_task<> {
    started.give();
    for (std::size_t i = 0; i < count; ++i) {
      auto [error, wrapper] = co_await awaitable.wait();
      if (error) {
        result.error = error;
        break;
      }
      if (!wrapper ||
          !std::get_if<EventAwaitableCostPayload>(&wrapper->event)) {
        result.error = std::make_error_code(std::errc::io_error);
        break;
      }
      ++result.received;
    }
    result.stackHighWater = uxTaskGetStackHighWaterMark(nullptr);
    co_return capy::io_result<>{};
  }

  auto completeImmediately() -> capy::io_task<> {
    co_return capy::io_result<>{};
  }

  void launch(capy::thread_pool& pool, std::stop_token stopToken,
              BinarySemaphore& completed, bool& threw, capy::io_task<> task) {
    auto originalConfig = esp_pthread_get_default_config();
    esp_pthread_cfg_t currentConfig{};
    const auto getConfigError = esp_pthread_get_cfg(&currentConfig);
    if (getConfigError == ESP_OK) {
      originalConfig = currentConfig;
    } else if (getConfigError != ESP_ERR_NOT_FOUND) {
      ESP_ERROR_CHECK(getConfigError);
    }
    auto benchmarkConfig = originalConfig;
    benchmarkConfig.stack_size = PTHREAD_STACK_SIZE;
    benchmarkConfig.inherit_cfg = false;
    ESP_ERROR_CHECK(esp_pthread_set_cfg(&benchmarkConfig));
    capy::run_async(
        pool.get_executor(), stopToken,
        [&completed](auto&&...) { completed.give(); },
        [&completed, &threw](std::exception_ptr) {
          threw = true;
          completed.give();
        })(std::move(task));
    ESP_ERROR_CHECK(esp_pthread_set_cfg(&originalConfig));
  }

  auto waitForPoolTurn(capy::thread_pool& pool, BinarySemaphore& completed,
                       bool& threw) -> bool {
    launch(pool, std::stop_token{}, completed, threw, completeImmediately());
    return completed.take(pdMS_TO_TICKS(1000)) && !threw;
  }

  void requestStop(std::stop_source& source) {
    std::thread requester([&source] { source.request_stop(); });
    requester.join();
  }

  void runCallbackOnly(TimingSamples& samples) {
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.complete.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "eci%u",
                    static_cast<unsigned>(iteration));
      auto args = makeLoopArgs(name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());

      BinarySemaphore completed;
      TEST_ASSERT_NOT_NULL(completed.handle);
      std::size_t received = 0;
      auto handler = (*owner)->registerHandler(
          EventAwaitableCostBenchmarkBase, EVENT_ID,
          [&received, &completed](esp_event_base_t, std::int32_t, void*) {
            if (++received == EVENT_COUNT) {
              completed.give();
            }
          });
      TEST_ASSERT_TRUE(handler.has_value());

      const auto start = esp_timer_get_time();
      const auto postError = postEvents(**owner);
      const auto postTime = esp_timer_get_time() - start;
      const bool consumed = !postError && completed.take(pdMS_TO_TICKS(10000));
      const auto completeTime = esp_timer_get_time() - start;
      const auto removeError = (*owner)->removeHandler(*handler);
      (*owner).reset();

      TEST_ASSERT_FALSE(static_cast<bool>(postError));
      TEST_ASSERT_FALSE(static_cast<bool>(removeError));
      TEST_ASSERT_TRUE(consumed);
      TEST_ASSERT_TRUE(received == EVENT_COUNT);
      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.complete.push_back(completeTime);
      }
    }
    logSamples("callback-only", samples);
  }

  template <class Item, class MakeItem>
  void runBufferPath(const char* label, MakeItem makeItem,
                     TimingSamples& samples) {
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.complete.reserve(MEASURED_ITERATIONS);
    samples.drain.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "ecb%u",
                    static_cast<unsigned>(iteration));
      auto args = makeLoopArgs(name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());
      auto bufferResult = NoSplitBuffer<Item>::create(
          BUFFER_BACKLOG, std::chrono::milliseconds{0});
      TEST_ASSERT_TRUE(bufferResult.has_value());
      auto& buffer = *bufferResult;

      BinarySemaphore completed;
      TEST_ASSERT_NOT_NULL(completed.handle);
      std::size_t received = 0;
      bool callbackFailed = false;
      auto handler = (*owner)->registerHandler(
          EventAwaitableCostBenchmarkBase, EVENT_ID,
          [&buffer, &makeItem, &received, &callbackFailed, &completed](
              esp_event_base_t base, std::int32_t id, void* event) {
            if (callbackFailed) {
              return;
            }
            const auto item = makeItem(base, id, event);
            if (buffer.push(item)) {
              callbackFailed = true;
              completed.give();
              return;
            }
            if (++received == EVENT_COUNT) {
              completed.give();
            }
          });
      TEST_ASSERT_TRUE(handler.has_value());

      const auto start = esp_timer_get_time();
      const auto postError = postEvents(**owner);
      const auto postTime = esp_timer_get_time() - start;
      const bool pushed = !postError && completed.take(pdMS_TO_TICKS(10000));
      const auto completeTime = esp_timer_get_time() - start;

      const auto drainStart = esp_timer_get_time();
      std::size_t drained = 0;
      while (auto* item = buffer.front()) {
        (void)item;
        ++drained;
        buffer.pop();
      }
      const auto drainTime = esp_timer_get_time() - drainStart;
      const auto removeError = (*owner)->removeHandler(*handler);
      (*owner).reset();

      TEST_ASSERT_FALSE(static_cast<bool>(postError));
      TEST_ASSERT_FALSE(static_cast<bool>(removeError));
      TEST_ASSERT_TRUE(pushed);
      TEST_ASSERT_FALSE(callbackFailed);
      TEST_ASSERT_TRUE(received == EVENT_COUNT);
      TEST_ASSERT_TRUE(drained == EVENT_COUNT);
      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.complete.push_back(completeTime);
        samples.drain.push_back(drainTime);
      }
    }
    logSamples(label, samples);
  }

  void runSignalHandoff(TimingSamples& samples) {
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.complete.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "ech%u",
                    static_cast<unsigned>(iteration));
      auto args = makeLoopArgs(name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());

      Signal signal;
      BinarySemaphore started;
      BinarySemaphore completed;
      BinarySemaphore poolTurnCompleted;
      TEST_ASSERT_NOT_NULL(started.handle);
      TEST_ASSERT_NOT_NULL(completed.handle);
      TEST_ASSERT_NOT_NULL(poolTurnCompleted.handle);
      bool threw = false;
      bool poolTurnThrew = false;
      UBaseType_t stackHighWater = 0;
      capy::thread_pool pool{1, "ec-pool-"};
      launch(pool, std::stop_token{}, completed, threw,
             consumeSignal(signal, started, stackHighWater, EVENT_COUNT));
      const bool consumerStarted = started.take(pdMS_TO_TICKS(1000));
      const bool consumerSuspended =
          consumerStarted &&
          waitForPoolTurn(pool, poolTurnCompleted, poolTurnThrew);

      auto handler =
          (*owner)->registerHandler(EventAwaitableCostBenchmarkBase, EVENT_ID,
                                    [&signal](esp_event_base_t, std::int32_t,
                                              void*) { signal.notify(); });
      TEST_ASSERT_TRUE(handler.has_value());

      const auto start = esp_timer_get_time();
      const auto postError = postEvents(**owner);
      const auto postTime = esp_timer_get_time() - start;
      const bool consumed = !postError && completed.take(pdMS_TO_TICKS(10000));
      const auto completeTime = esp_timer_get_time() - start;
      const auto removeError = (*owner)->removeHandler(*handler);
      (*owner).reset();

      TEST_ASSERT_TRUE(consumerStarted);
      TEST_ASSERT_TRUE(consumerSuspended);
      TEST_ASSERT_FALSE(poolTurnThrew);
      TEST_ASSERT_FALSE(static_cast<bool>(postError));
      TEST_ASSERT_FALSE(static_cast<bool>(removeError));
      TEST_ASSERT_TRUE(consumed);
      TEST_ASSERT_FALSE(threw);
      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        ESP_LOGI("event-cost",
                 "executor-signal consumer stack_high_water=%u used=%u size=%u "
                 "bytes",
                 static_cast<unsigned>(stackHighWater),
                 static_cast<unsigned>(PTHREAD_STACK_SIZE - stackHighWater),
                 static_cast<unsigned>(PTHREAD_STACK_SIZE));
      }
      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.complete.push_back(completeTime);
      }
    }
    logSamples("executor-signal", samples);
  }

  void runAwaitableDelivery(bool stoppable, TimingSamples& samples) {
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.complete.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "eca%u",
                    static_cast<unsigned>(iteration));
      auto args = makeLoopArgs(name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());
      auto created = BenchmarkAwaitable::create(
          **owner, EventAwaitableCostBenchmarkBase, EVENT_ID, BUFFER_BACKLOG);
      TEST_ASSERT_TRUE(created.has_value());
      auto awaitable = std::move(*created);

      BinarySemaphore started;
      BinarySemaphore completed;
      BinarySemaphore poolTurnCompleted;
      TEST_ASSERT_NOT_NULL(started.handle);
      TEST_ASSERT_NOT_NULL(completed.handle);
      TEST_ASSERT_NOT_NULL(poolTurnCompleted.handle);
      std::stop_source stopSource;
      const auto token = stoppable ? stopSource.get_token() : std::stop_token{};
      AwaitableResult result;
      bool threw = false;
      bool poolTurnThrew = false;
      capy::thread_pool pool{1, "ec-pool-"};
      launch(pool, token, completed, threw,
             consumeEvents(awaitable, started, result, EVENT_COUNT));
      const bool consumerStarted = started.take(pdMS_TO_TICKS(1000));
      const bool consumerSuspended =
          consumerStarted &&
          waitForPoolTurn(pool, poolTurnCompleted, poolTurnThrew);

      const auto start = esp_timer_get_time();
      const auto postError =
          consumerSuspended
              ? postEvents(**owner)
              : std::make_error_code(std::errc::operation_canceled);
      const auto postTime = esp_timer_get_time() - start;
      if (postError && stoppable) {
        requestStop(stopSource);
      }
      bool consumed = completed.take(pdMS_TO_TICKS(10000));
      if (!consumed && stoppable) {
        requestStop(stopSource);
        consumed = completed.take(pdMS_TO_TICKS(2000));
      }
      const auto completeTime = esp_timer_get_time() - start;

      TEST_ASSERT_TRUE(consumerStarted);
      TEST_ASSERT_TRUE(consumerSuspended);
      TEST_ASSERT_FALSE(poolTurnThrew);
      TEST_ASSERT_FALSE(static_cast<bool>(postError));
      TEST_ASSERT_TRUE(consumed);
      TEST_ASSERT_FALSE(threw);
      TEST_ASSERT_FALSE(static_cast<bool>(result.error));
      TEST_ASSERT_TRUE(result.received == EVENT_COUNT);
      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        ESP_LOGI(
            "event-cost",
            "awaitable consumer stack_high_water=%u used=%u size=%u "
            "bytes",
            static_cast<unsigned>(result.stackHighWater),
            static_cast<unsigned>(PTHREAD_STACK_SIZE - result.stackHighWater),
            static_cast<unsigned>(PTHREAD_STACK_SIZE));
      }
      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.complete.push_back(completeTime);
      }
    }
  }

}  // namespace

TEST_CASE("EventAwaitable cost isolation benchmarks",
          "[benchmark][timing][isolation]") {
  ESP_LOGI("event-cost",
           "cost isolation warmup=%u measured=%u events=%u backlog=%u queue=%u "
           "pthread_stack=%u",
           static_cast<unsigned>(WARMUP_ITERATIONS),
           static_cast<unsigned>(MEASURED_ITERATIONS),
           static_cast<unsigned>(EVENT_COUNT),
           static_cast<unsigned>(BUFFER_BACKLOG),
           static_cast<unsigned>(EVENT_QUEUE_SIZE),
           static_cast<unsigned>(PTHREAD_STACK_SIZE));

  TimingSamples callbackOnly;
  runCallbackOnly(callbackOnly);

  TimingSamples payloadBuffer;
  runBufferPath<EventAwaitableCostPayload>(
      "payload-buffer",
      [](esp_event_base_t, std::int32_t, void* event) {
        return *static_cast<const EventAwaitableCostPayload*>(event);
      },
      payloadBuffer);

  TimingSamples wrapperBuffer;
  runBufferPath<BenchmarkWrapper>(
      "wrapper-buffer",
      [](esp_event_base_t base, std::int32_t id, void* event) {
        BenchmarkWrapper wrapper{.base = base, .id = id, .event = {}};
        wrapper.event.emplace<EventAwaitableCostPayload>(
            *static_cast<const EventAwaitableCostPayload*>(event));
        return wrapper;
      },
      wrapperBuffer);

  TimingSamples executorSignal;
  runSignalHandoff(executorSignal);

  TimingSamples noStopToken;
  ESP_LOGI("event-cost", "starting awaitable-no-stop-token");
  runAwaitableDelivery(false, noStopToken);
  logSamples("awaitable-no-stop-token", noStopToken);

  TimingSamples stopToken;
  ESP_LOGI("event-cost", "starting awaitable-stoppable-token");
  runAwaitableDelivery(true, stopToken);
  logSamples("awaitable-stoppable-token", stopToken);
}
