/*
 * SPDX-FileCopyrightText: 2026 David Brill
 * SPDX-License-Identifier: MIT
 */

#include <algorithm>
#include <array>
#include <atomic>
#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/ex/thread_pool.hpp>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <stop_token>
#include <system_error>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include "BrilliantESPEventAwaitable/EventAwaitable.hpp"
#include "BrilliantESPEventLoop/EventLoop.hpp"
#include "esp_event.h"
#include "esp_event_base.h"
#include "esp_heap_caps.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "unity.h"

ESP_EVENT_DECLARE_BASE(EventAwaitableBenchmarkBase);
ESP_EVENT_DEFINE_BASE(EventAwaitableBenchmarkBase);

struct EventAwaitableBenchmarkTag {};

struct EventAwaitableBenchmarkPayload {
  std::uint32_t sequence;
};

namespace brilliant::ESPEventLoop {

  template <>
  struct EventRegistry<EventAwaitableBenchmarkTag> {
    using IDs = std::integer_sequence<int, 1>;
  };

  template <>
  struct EventTraits<EventAwaitableBenchmarkTag, 1> {
    using type = EventAwaitableBenchmarkPayload;

    static auto copy(const void* event) -> type {
      return *static_cast<const type*>(event);
    }
  };

}  // namespace brilliant::ESPEventLoop

namespace {

  using BenchmarkAwaitable =
      brilliant::ESPEventLoop::EventAwaitable<EventAwaitableBenchmarkTag,
                                              EventAwaitableBenchmarkPayload>;
  namespace capy = boost::capy;

  constexpr std::array<std::size_t, 4> HANDLER_COUNTS = {1, 10, 32, 100};
  constexpr std::array<std::size_t, 3> QUEUE_SIZES = {5, 20, 100};
  constexpr std::size_t WARMUP_ITERATIONS = 3;
  constexpr std::size_t MEASURED_ITERATIONS = 5;
  constexpr std::size_t POST_COUNT = 1000;
  constexpr std::size_t AWAITABLE_BACKLOG = POST_COUNT + 1;
  constexpr int EVENT_ID = 1;
  constexpr TickType_t POST_TIMEOUT = pdMS_TO_TICKS(100);

  struct HeapSnapshot {
    std::uint32_t free8;
    std::uint32_t internal;
    std::uint32_t largestInternal;
    std::uint32_t minimumFree8;
  };

  struct TimingSamples {
    std::vector<std::int64_t> post;
    std::vector<std::int64_t> endToEnd;
  };

  struct RegistrationSamples {
    std::vector<std::int64_t> registration;
    std::vector<std::int64_t> removal;
  };

  struct EventCounter {
    explicit EventCounter(std::size_t count, SemaphoreHandle_t semaphore)
        : target(count), completed(semaphore) {}

    std::atomic<std::size_t> received{0};
    std::size_t target;
    SemaphoreHandle_t completed;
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

  auto snapshot() -> HeapSnapshot {
    return {
        static_cast<std::uint32_t>(heap_caps_get_free_size(MALLOC_CAP_8BIT)),
        static_cast<std::uint32_t>(
            heap_caps_get_free_size(MALLOC_CAP_INTERNAL)),
        static_cast<std::uint32_t>(
            heap_caps_get_largest_free_block(MALLOC_CAP_INTERNAL)),
        static_cast<std::uint32_t>(
            heap_caps_get_minimum_free_size(MALLOC_CAP_8BIT))};
  }

  void printHeapDelta(const char* label, std::size_t handlers,
                      HeapSnapshot before, HeapSnapshot after) {
    const auto consumed = static_cast<std::int32_t>(before.free8) -
                          static_cast<std::int32_t>(after.free8);
    ESP_LOGI("event-bench",
             "%s handlers=%u heap_consumed=%" PRId32 " per_handler=%" PRId32
             " free8=%" PRIu32 " internal=%" PRIu32 " largest=%" PRIu32
             " min_free=%" PRIu32,
             label, static_cast<unsigned>(handlers), consumed,
             consumed / static_cast<std::int32_t>(handlers), after.free8,
             after.internal, after.largestInternal, after.minimumFree8);
  }

  void printTaskStack(const char* label, const char* taskName) {
    const auto task = xTaskGetHandle(taskName);
    if (!task) {
      ESP_LOGI("event-bench", "%s task unavailable", label);
      return;
    }
    ESP_LOGI("event-bench", "%s stack_high_water=%u bytes", label,
             static_cast<unsigned>(uxTaskGetStackHighWaterMark(task)));
  }

  auto loopArgs(std::int32_t queueSize,
                const char* name) -> esp_event_loop_args_t {
    return {queueSize, name, 20, 2048, tskNO_AFFINITY};
  }

  auto median(std::vector<std::int64_t> values) -> std::int64_t {
    std::sort(values.begin(), values.end());
    return values[values.size() / 2];
  }

  auto worst(const std::vector<std::int64_t>& values) -> std::int64_t {
    return *std::max_element(values.begin(), values.end());
  }

  void logRegistration(const char* label, std::size_t handlers,
                       const RegistrationSamples& samples) {
    ESP_LOGI("event-bench",
             "%s handlers=%u register_median_us=%" PRId64
             " register_worst_us=%" PRId64 " remove_median_us=%" PRId64
             " remove_worst_us=%" PRId64,
             label, static_cast<unsigned>(handlers),
             median(samples.registration), worst(samples.registration),
             median(samples.removal), worst(samples.removal));
  }

  void logDelivery(const char* label, std::size_t queueSize,
                   const TimingSamples& samples) {
    ESP_LOGI(
        "event-bench",
        "%s queue=%u posts=%u post_median_us=%" PRId64 " post_worst_us=%" PRId64
        " end_to_end_median_us=%" PRId64 " end_to_end_worst_us=%" PRId64,
        label, static_cast<unsigned>(queueSize),
        static_cast<unsigned>(POST_COUNT), median(samples.post),
        worst(samples.post), median(samples.endToEnd), worst(samples.endToEnd));
  }

  void rawNoop(void*, esp_event_base_t, std::int32_t, void*) {}

  void rawCount(void* context, esp_event_base_t, std::int32_t, void*) {
    auto& counter = *static_cast<EventCounter*>(context);
    if (counter.received.fetch_add(1, std::memory_order_relaxed) + 1 ==
        counter.target) {
      xSemaphoreGive(counter.completed);
    }
  }

  void runRawRegistration(std::size_t handlerCount) {
    RegistrationSamples samples;
    samples.registration.reserve(MEASURED_ITERATIONS);
    samples.removal.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "ebr%u_%u",
                    static_cast<unsigned>(handlerCount),
                    static_cast<unsigned>(iteration));
      auto args = loopArgs(20, name);
      esp_event_loop_handle_t loop = nullptr;
      TEST_ASSERT_TRUE(esp_event_loop_create(&args, &loop) == ESP_OK);

      std::vector<esp_event_handler_instance_t> handlers(handlerCount, nullptr);
      const auto before = snapshot();
      const auto start = esp_timer_get_time();
      for (auto& handler : handlers) {
        TEST_ASSERT_TRUE(esp_event_handler_instance_register_with(
                             loop, EventAwaitableBenchmarkBase, EVENT_ID,
                             rawNoop, nullptr, &handler) == ESP_OK);
      }
      const auto registrationTime = esp_timer_get_time() - start;
      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        printHeapDelta("raw.registration", handlerCount, before, snapshot());
        printTaskStack("raw.event-loop", name);
      }

      const auto removeStart = esp_timer_get_time();
      for (const auto handler : handlers) {
        TEST_ASSERT_TRUE(esp_event_handler_instance_unregister_with(
                             loop, EventAwaitableBenchmarkBase, EVENT_ID,
                             handler) == ESP_OK);
      }
      const auto removalTime = esp_timer_get_time() - removeStart;
      TEST_ASSERT_TRUE(esp_event_loop_delete(loop) == ESP_OK);

      if (iteration >= WARMUP_ITERATIONS) {
        samples.registration.push_back(registrationTime);
        samples.removal.push_back(removalTime);
      }
    }

    logRegistration("raw", handlerCount, samples);
  }

  void runWrapperRegistration(std::size_t handlerCount) {
    RegistrationSamples samples;
    samples.registration.reserve(MEASURED_ITERATIONS);
    samples.removal.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "ebw%u_%u",
                    static_cast<unsigned>(handlerCount),
                    static_cast<unsigned>(iteration));
      auto args = loopArgs(20, name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());

      std::vector<brilliant::ESPEventLoop::EventHandler*> handlers;
      handlers.reserve(handlerCount);
      const auto before = snapshot();
      const auto start = esp_timer_get_time();
      for (std::size_t i = 0; i < handlerCount; ++i) {
        auto handler = (*owner)->registerHandler(
            EventAwaitableBenchmarkBase, EVENT_ID,
            [](esp_event_base_t, std::int32_t, void*) {});
        TEST_ASSERT_TRUE(handler.has_value());
        handlers.push_back(*handler);
      }
      const auto registrationTime = esp_timer_get_time() - start;
      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        printHeapDelta("wrapper.registration", handlerCount, before,
                       snapshot());
        printTaskStack("wrapper.event-loop", name);
      }

      const auto removeStart = esp_timer_get_time();
      const auto removeError = (*owner)->removeAllHandlers();
      const auto removalTime = esp_timer_get_time() - removeStart;
      TEST_ASSERT_FALSE(static_cast<bool>(removeError));
      (*owner).reset();

      if (iteration >= WARMUP_ITERATIONS) {
        samples.registration.push_back(registrationTime);
        samples.removal.push_back(removalTime);
      }
    }

    logRegistration("wrapper", handlerCount, samples);
  }

  void runAwaitableRegistration(std::size_t handlerCount) {
    RegistrationSamples samples;
    samples.registration.reserve(MEASURED_ITERATIONS);
    samples.removal.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "eba%u_%u",
                    static_cast<unsigned>(handlerCount),
                    static_cast<unsigned>(iteration));
      auto args = loopArgs(20, name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());

      std::vector<BenchmarkAwaitable> awaitables;
      awaitables.reserve(handlerCount);
      const auto before = snapshot();
      const auto start = esp_timer_get_time();
      for (std::size_t i = 0; i < handlerCount; ++i) {
        auto awaitable = BenchmarkAwaitable::create(
            **owner, EventAwaitableBenchmarkBase, EVENT_ID);
        TEST_ASSERT_TRUE(awaitable.has_value());
        awaitables.push_back(std::move(*awaitable));
      }
      const auto registrationTime = esp_timer_get_time() - start;
      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        printHeapDelta("awaitable.registration", handlerCount, before,
                       snapshot());
        printTaskStack("awaitable.event-loop", name);
      }

      const auto removeStart = esp_timer_get_time();
      awaitables.clear();
      const auto removalTime = esp_timer_get_time() - removeStart;
      (*owner).reset();

      if (iteration >= WARMUP_ITERATIONS) {
        samples.registration.push_back(registrationTime);
        samples.removal.push_back(removalTime);
      }
    }

    logRegistration("awaitable", handlerCount, samples);
  }

  auto awaitEvents(BenchmarkAwaitable& awaitable, BinarySemaphore& started,
                   AwaitableResult& result,
                   std::size_t expected) -> capy::io_task<> {
    started.give();
    for (std::size_t i = 0; i < expected; ++i) {
      auto [error, wrapper] = co_await awaitable.wait();
      if (error) {
        result.error = error;
        break;
      }
      if (!wrapper ||
          !std::get_if<EventAwaitableBenchmarkPayload>(&wrapper->event)) {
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
    capy::run_async(
        pool.get_executor(), stopToken,
        [&completed](auto&&...) { completed.give(); },
        [&completed, &threw](std::exception_ptr) {
          threw = true;
          completed.give();
        })(std::move(task));
  }

  auto waitForPoolTurn(capy::thread_pool& pool, BinarySemaphore& completed,
                       bool& threw) -> bool {
    // With one worker, this marker runs only after the consumer suspends.
    launch(pool, std::stop_token{}, completed, threw, completeImmediately());
    return completed.take(pdMS_TO_TICKS(1000)) && !threw;
  }

  void requestStop(std::stop_source& source) {
    // ESP-IDF's stop-token implementation requires a pthread-registered caller.
    std::thread requester([&source] { source.request_stop(); });
    requester.join();
  }

  void runRawDelivery(std::size_t queueSize) {
    TimingSamples samples;
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.endToEnd.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "edr%u_%u",
                    static_cast<unsigned>(queueSize),
                    static_cast<unsigned>(iteration));
      auto args = loopArgs(static_cast<std::int32_t>(queueSize), name);
      esp_event_loop_handle_t loop = nullptr;
      TEST_ASSERT_TRUE(esp_event_loop_create(&args, &loop) == ESP_OK);

      BinarySemaphore completed;
      TEST_ASSERT_NOT_NULL(completed.handle);
      EventCounter counter(POST_COUNT, completed.handle);
      esp_event_handler_instance_t handler = nullptr;
      TEST_ASSERT_TRUE(esp_event_handler_instance_register_with(
                           loop, EventAwaitableBenchmarkBase, EVENT_ID,
                           rawCount, &counter, &handler) == ESP_OK);

      const auto start = esp_timer_get_time();
      esp_err_t postError = ESP_OK;
      for (std::size_t i = 0; i < POST_COUNT; ++i) {
        EventAwaitableBenchmarkPayload payload{static_cast<std::uint32_t>(i)};
        postError =
            esp_event_post_to(loop, EventAwaitableBenchmarkBase, EVENT_ID,
                              &payload, sizeof(payload), POST_TIMEOUT);
        if (postError != ESP_OK) {
          break;
        }
      }
      const auto postTime = esp_timer_get_time() - start;
      const bool consumed =
          postError == ESP_OK && completed.take(pdMS_TO_TICKS(10000));
      const auto totalTime = esp_timer_get_time() - start;

      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        printTaskStack("raw.event-loop", name);
      }
      TEST_ASSERT_TRUE(
          esp_event_handler_instance_unregister_with(
              loop, EventAwaitableBenchmarkBase, EVENT_ID, handler) == ESP_OK);
      TEST_ASSERT_TRUE(esp_event_loop_delete(loop) == ESP_OK);
      TEST_ASSERT_TRUE(postError == ESP_OK);
      TEST_ASSERT_TRUE(consumed);
      TEST_ASSERT_TRUE(counter.received.load(std::memory_order_relaxed) ==
                       POST_COUNT);

      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.endToEnd.push_back(totalTime);
      }
    }

    logDelivery("raw", queueSize, samples);
  }

  void runWrapperDelivery(std::size_t queueSize) {
    TimingSamples samples;
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.endToEnd.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "edw%u_%u",
                    static_cast<unsigned>(queueSize),
                    static_cast<unsigned>(iteration));
      auto args = loopArgs(static_cast<std::int32_t>(queueSize), name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());

      BinarySemaphore completed;
      TEST_ASSERT_NOT_NULL(completed.handle);
      EventCounter counter(POST_COUNT, completed.handle);
      auto handler = (*owner)->registerHandler(
          EventAwaitableBenchmarkBase, EVENT_ID,
          [&counter](esp_event_base_t, std::int32_t, void*) {
            if (counter.received.fetch_add(1, std::memory_order_relaxed) + 1 ==
                counter.target) {
              xSemaphoreGive(counter.completed);
            }
          });
      TEST_ASSERT_TRUE(handler.has_value());

      const auto start = esp_timer_get_time();
      std::error_code postError;
      for (std::size_t i = 0; i < POST_COUNT; ++i) {
        EventAwaitableBenchmarkPayload payload{static_cast<std::uint32_t>(i)};
        postError =
            (*owner)->postEvent(EventAwaitableBenchmarkBase, EVENT_ID, payload,
                                std::chrono::milliseconds{100});
        if (postError) {
          break;
        }
      }
      const auto postTime = esp_timer_get_time() - start;
      const bool consumed = !postError && completed.take(pdMS_TO_TICKS(10000));
      const auto totalTime = esp_timer_get_time() - start;

      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        printTaskStack("wrapper.event-loop", name);
      }
      const auto removeError = (*owner)->removeHandler(*handler);
      (*owner).reset();
      TEST_ASSERT_FALSE(static_cast<bool>(postError));
      TEST_ASSERT_FALSE(static_cast<bool>(removeError));
      TEST_ASSERT_TRUE(consumed);
      TEST_ASSERT_TRUE(counter.received.load(std::memory_order_relaxed) ==
                       POST_COUNT);

      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.endToEnd.push_back(totalTime);
      }
    }

    logDelivery("wrapper", queueSize, samples);
  }

  void runAwaitableDelivery(std::size_t queueSize) {
    TimingSamples samples;
    samples.post.reserve(MEASURED_ITERATIONS);
    samples.endToEnd.reserve(MEASURED_ITERATIONS);

    for (std::size_t iteration = 0;
         iteration < WARMUP_ITERATIONS + MEASURED_ITERATIONS; ++iteration) {
      char name[24];
      std::snprintf(name, sizeof(name), "eda%u_%u",
                    static_cast<unsigned>(queueSize),
                    static_cast<unsigned>(iteration));
      auto args = loopArgs(static_cast<std::int32_t>(queueSize), name);
      auto owner = brilliant::ESPEventLoop::EventLoop::create(args);
      TEST_ASSERT_TRUE(owner.has_value());
      auto created = BenchmarkAwaitable::create(
          **owner, EventAwaitableBenchmarkBase, EVENT_ID, AWAITABLE_BACKLOG);
      TEST_ASSERT_TRUE(created.has_value());
      auto awaitable = std::move(*created);

      BinarySemaphore started;
      BinarySemaphore completed;
      BinarySemaphore poolTurnCompleted;
      TEST_ASSERT_NOT_NULL(started.handle);
      TEST_ASSERT_NOT_NULL(completed.handle);
      TEST_ASSERT_NOT_NULL(poolTurnCompleted.handle);
      std::stop_source stopSource;
      AwaitableResult result;
      bool threw = false;
      bool poolTurnThrew = false;
      capy::thread_pool pool{1, "ea-pool-"};
      launch(pool, stopSource.get_token(), completed, threw,
             awaitEvents(awaitable, started, result, POST_COUNT));

      const bool consumerStarted = started.take(pdMS_TO_TICKS(1000));
      const bool consumerSuspended =
          consumerStarted &&
          waitForPoolTurn(pool, poolTurnCompleted, poolTurnThrew);
      std::error_code postError;
      const auto start = esp_timer_get_time();
      if (consumerSuspended) {
        for (std::size_t i = 0; i < POST_COUNT; ++i) {
          EventAwaitableBenchmarkPayload payload{static_cast<std::uint32_t>(i)};
          postError =
              (*owner)->postEvent(EventAwaitableBenchmarkBase, EVENT_ID,
                                  payload, std::chrono::milliseconds{100});
          if (postError) {
            break;
          }
        }
      }
      const auto postTime = esp_timer_get_time() - start;
      if (!consumerStarted || !consumerSuspended || postError) {
        requestStop(stopSource);
      }
      bool consumed = completed.take(pdMS_TO_TICKS(10000));
      if (!consumed) {
        requestStop(stopSource);
        consumed = completed.take(pdMS_TO_TICKS(2000));
      }
      const auto totalTime = esp_timer_get_time() - start;

      TEST_ASSERT_TRUE(consumerStarted);
      TEST_ASSERT_TRUE(consumerSuspended);
      TEST_ASSERT_FALSE(poolTurnThrew);
      TEST_ASSERT_FALSE(static_cast<bool>(postError));
      TEST_ASSERT_TRUE(consumed);
      TEST_ASSERT_FALSE(threw);
      TEST_ASSERT_FALSE(static_cast<bool>(result.error));
      TEST_ASSERT_TRUE(result.received == POST_COUNT);

      if (iteration + 1 == WARMUP_ITERATIONS + MEASURED_ITERATIONS) {
        printTaskStack("awaitable.event-loop", name);
        ESP_LOGI("event-bench", "awaitable.consumer stack_high_water=%u bytes",
                 static_cast<unsigned>(result.stackHighWater));
      }
      if (iteration >= WARMUP_ITERATIONS) {
        samples.post.push_back(postTime);
        samples.endToEnd.push_back(totalTime);
      }
    }

    logDelivery("awaitable", queueSize, samples);
  }

}  // namespace

TEST_CASE("EventAwaitable registration and removal benchmark matrix",
          "[benchmark][timing][resources]") {
  ESP_LOGI("event-bench", "registration matrix warmup=%u measured=%u",
           static_cast<unsigned>(WARMUP_ITERATIONS),
           static_cast<unsigned>(MEASURED_ITERATIONS));
  for (const auto handlers : HANDLER_COUNTS) {
    runRawRegistration(handlers);
    runWrapperRegistration(handlers);
    runAwaitableRegistration(handlers);
  }
}

TEST_CASE("EventAwaitable delivery queue-size benchmark matrix",
          "[benchmark][timing][throughput]") {
  ESP_LOGI("event-bench",
           "delivery matrix warmup=%u measured=%u posts=%u backlog=%u",
           static_cast<unsigned>(WARMUP_ITERATIONS),
           static_cast<unsigned>(MEASURED_ITERATIONS),
           static_cast<unsigned>(POST_COUNT),
           static_cast<unsigned>(AWAITABLE_BACKLOG));
  for (const auto queueSize : QUEUE_SIZES) {
    runRawDelivery(queueSize);
    runWrapperDelivery(queueSize);
    runAwaitableDelivery(queueSize);
  }
}
