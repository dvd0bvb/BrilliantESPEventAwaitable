/*
 * SPDX-FileCopyrightText: 2026 David Brill
 * SPDX-License-Identifier: MIT
 */

#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/ex/thread_pool.hpp>
#include <cstddef>
#include <exception>
#include <stop_token>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>

#include "BrilliantESPEventAwaitable/EventAwaitable.hpp"
#include "BrilliantESPEventLoop/EventLoop.hpp"
#include "esp_event.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "unity.h"

ESP_EVENT_DECLARE_BASE(TestAwaitableEventBase);
ESP_EVENT_DEFINE_BASE(TestAwaitableEventBase);

struct TestEventTag {};

enum class TestEventId : int {
  data = 1,
  barrier = 2,
};

struct TestPayload {
  int value;
};

namespace brilliant::ESPEventLoop {

  template <>
  struct EventRegistry<TestEventTag> {
    using IDs = std::integer_sequence<int, static_cast<int>(TestEventId::data)>;
  };

  template <>
  struct EventTraits<TestEventTag, static_cast<int>(TestEventId::data)> {
    using type = TestPayload;

    static auto copy(const void* event) -> type {
      return *static_cast<const type*>(event);
    }
  };

}  // namespace brilliant::ESPEventLoop

namespace {

  using TestAwaitable =
      brilliant::ESPEventLoop::EventAwaitable<TestEventTag, TestPayload>;
  namespace capy = boost::capy;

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

  struct AwaitedEvent {
    std::error_code error;
    bool hasEvent = false;
    bool hasPayload = false;
    bool baseMatches = false;
    int id = -1;
    int payload = 0;
  };

  struct OverflowResult {
    std::error_code error;
    std::size_t eventsRead = 0;
    int firstPayload = 0;
    bool firstBaseMatches = false;
    bool firstHasPayload = false;
  };

  struct HandlerRegistration {
    brilliant::ESPEventLoop::EventLoop* loop;
    brilliant::ESPEventLoop::EventHandler* handler;

    ~HandlerRegistration() {
      if (handler) {
        loop->removeHandler(handler);
      }
    }
  };

  auto awaitOneEvent(TestAwaitable& awaitable, BinarySemaphore& started,
                     AwaitedEvent& result) -> capy::io_task<> {
    started.give();
    auto [error, wrapper] = co_await awaitable.wait();
    result.error = error;
    if (wrapper) {
      result.hasEvent = true;
      result.baseMatches = wrapper->base == TestAwaitableEventBase;
      result.id = wrapper->id;
      if (auto* payload = std::get_if<TestPayload>(&wrapper->event)) {
        result.hasPayload = true;
        result.payload = payload->value;
      }
    }
    co_return capy::io_result<>{};
  }

  auto awaitUntilOverflow(TestAwaitable& awaitable,
                          OverflowResult& result) -> capy::io_task<> {
    for (std::size_t i = 0; i < 65; ++i) {
      auto [error, wrapper] = co_await awaitable.wait();
      if (error) {
        result.error = error;
        co_return capy::io_result<>{};
      }
      if (!wrapper) {
        co_return capy::io_result<>{};
      }
      if (result.eventsRead == 0) {
        result.firstBaseMatches = wrapper->base == TestAwaitableEventBase;
        if (auto* payload = std::get_if<TestPayload>(&wrapper->event)) {
          result.firstHasPayload = true;
          result.firstPayload = payload->value;
        }
      }
      ++result.eventsRead;
    }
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

  auto completeImmediately() -> capy::io_task<> {
    co_return capy::io_result<>{};
  }

  auto waitForPoolTurn(capy::thread_pool& pool, BinarySemaphore& completed,
                       bool& threw) -> bool {
    // With one worker, this marker runs only after the waiting task suspends.
    launch(pool, {}, completed, threw, completeImmediately());
    return completed.take(pdMS_TO_TICKS(1000)) && !threw;
  }

  void requestStop(std::stop_source& stopSource) {
    // ESP-IDF's stop-token implementation requires a pthread-registered caller.
    std::thread requester([&stopSource] { stopSource.request_stop(); });
    requester.join();
  }

  auto waitForCompletion(BinarySemaphore& completed,
                         std::stop_source& stopSource,
                         capy::thread_pool& pool) -> bool {
    if (completed.take(pdMS_TO_TICKS(3000))) {
      return true;
    }
    requestStop(stopSource);
    if (completed.take(pdMS_TO_TICKS(1000))) {
      return true;
    }
    pool.stop();
    return false;
  }

  auto postBarrierAndWait(brilliant::ESPEventLoop::EventLoop& loop,
                          BinarySemaphore& barrierReached) -> std::error_code {
    auto barrierHandler = loop.registerHandler(
        TestAwaitableEventBase, TestEventId::barrier,
        [semaphore = barrierReached.handle](esp_event_base_t, int, void*) {
          xSemaphoreGive(semaphore);
        });
    if (!barrierHandler) {
      return barrierHandler.error();
    }
    HandlerRegistration handlerRegistration{&loop, *barrierHandler};

    auto error = loop.postEvent(TestAwaitableEventBase, TestEventId::barrier);
    if (error) {
      return error;
    }
    if (!barrierReached.take(pdMS_TO_TICKS(2000))) {
      return std::make_error_code(std::errc::timed_out);
    }
    return {};
  }

}  // namespace

TEST_CASE("EventAwaitable factory allows one active wait",
          "[event_awaitable]") {
  static_assert(std::is_move_constructible_v<TestAwaitable>);

  auto eventLoop = brilliant::ESPEventLoop::EventLoop::getDefault();
  TEST_ASSERT_TRUE(eventLoop.has_value());

  auto created = TestAwaitable::create(**eventLoop, TestAwaitableEventBase,
                                       static_cast<int>(TestEventId::data));
  TEST_ASSERT_TRUE(created.has_value());

  auto awaiter = created->wait();
  TEST_ASSERT_FALSE(awaiter.await_ready());

  auto overlappingWait = created->wait();
  TEST_ASSERT_TRUE(overlappingWait.await_ready());
  const auto overlappingResult = overlappingWait.await_resume();
  TEST_ASSERT_TRUE(overlappingResult.ec == std::errc::operation_in_progress);
}

TEST_CASE("EventAwaitable receives an event on a Capy thread pool",
          "[event_awaitable][capy]") {
  auto eventLoop = brilliant::ESPEventLoop::EventLoop::getDefault();
  TEST_ASSERT_TRUE(eventLoop.has_value());
  auto created = TestAwaitable::create(**eventLoop, TestAwaitableEventBase,
                                       static_cast<int>(TestEventId::data));
  TEST_ASSERT_TRUE(created.has_value());

  BinarySemaphore started;
  BinarySemaphore completed;
  TEST_ASSERT_NOT_NULL(started.handle);
  TEST_ASSERT_NOT_NULL(completed.handle);

  std::stop_source stopSource;
  AwaitedEvent result;
  bool threw = false;
  capy::thread_pool pool{1};
  launch(pool, stopSource.get_token(), completed, threw,
         awaitOneEvent(*created, started, result));

  const bool coroutineStarted = started.take(pdMS_TO_TICKS(1000));
  std::error_code postError;
  if (coroutineStarted) {
    vTaskDelay(pdMS_TO_TICKS(20));
    const TestPayload payload{42};
    postError =
        (*eventLoop)
            ->postEvent(TestAwaitableEventBase, TestEventId::data, payload);
  } else {
    requestStop(stopSource);
  }
  if (postError) {
    requestStop(stopSource);
  }

  const bool coroutineCompleted =
      waitForCompletion(completed, stopSource, pool);
  TEST_ASSERT_TRUE(coroutineStarted);
  TEST_ASSERT_FALSE(static_cast<bool>(postError));
  TEST_ASSERT_TRUE(coroutineCompleted);
  TEST_ASSERT_FALSE(threw);
  TEST_ASSERT_FALSE(static_cast<bool>(result.error));
  TEST_ASSERT_TRUE(result.hasEvent);
  TEST_ASSERT_TRUE(result.hasPayload);
  TEST_ASSERT_TRUE(result.baseMatches);
  TEST_ASSERT_EQUAL(static_cast<int>(TestEventId::data), result.id);
  TEST_ASSERT_EQUAL(42, result.payload);
}

TEST_CASE("EventAwaitable reports buffered events then overflow",
          "[event_awaitable][overflow][capy]") {
  auto eventLoop = brilliant::ESPEventLoop::EventLoop::getDefault();
  TEST_ASSERT_TRUE(eventLoop.has_value());
  auto* loop = *eventLoop;
  auto created = TestAwaitable::create(*loop, TestAwaitableEventBase,
                                       static_cast<int>(TestEventId::data), 1);
  TEST_ASSERT_TRUE(created.has_value());

  BinarySemaphore barrierReached;
  TEST_ASSERT_NOT_NULL(barrierReached.handle);
  auto barrierHandler = loop->registerHandler(
      TestAwaitableEventBase, TestEventId::barrier,
      [semaphore = barrierReached.handle](esp_event_base_t, int, void*) {
        xSemaphoreGive(semaphore);
      });
  TEST_ASSERT_TRUE(barrierHandler.has_value());
  HandlerRegistration handlerRegistration{loop, *barrierHandler};

  std::error_code postError;
  for (int value = 1; value <= 16 && !postError; ++value) {
    const TestPayload payload{value};
    postError =
        loop->postEvent(TestAwaitableEventBase, TestEventId::data, payload);
  }
  if (!postError) {
    postError = loop->postEvent(TestAwaitableEventBase, TestEventId::barrier);
  }
  const bool barrierDispatched =
      !postError && barrierReached.take(pdMS_TO_TICKS(2000));
  TEST_ASSERT_FALSE(static_cast<bool>(postError));
  TEST_ASSERT_TRUE(barrierDispatched);

  BinarySemaphore completed;
  TEST_ASSERT_NOT_NULL(completed.handle);
  std::stop_source stopSource;
  OverflowResult result;
  bool threw = false;
  capy::thread_pool pool{1};
  launch(pool, stopSource.get_token(), completed, threw,
         awaitUntilOverflow(*created, result));
  const bool coroutineCompleted =
      waitForCompletion(completed, stopSource, pool);

  TEST_ASSERT_TRUE(coroutineCompleted);
  TEST_ASSERT_FALSE(threw);
  TEST_ASSERT_TRUE(result.eventsRead > 0);
  TEST_ASSERT_TRUE(result.firstBaseMatches);
  TEST_ASSERT_TRUE(result.firstHasPayload);
  TEST_ASSERT_EQUAL(1, result.firstPayload);
  TEST_ASSERT_TRUE(result.error == std::errc::io_error);
}

TEST_CASE("EventAwaitable cancellation resumes the coroutine",
          "[event_awaitable][cancellation][capy]") {
  auto eventLoop = brilliant::ESPEventLoop::EventLoop::getDefault();
  TEST_ASSERT_TRUE(eventLoop.has_value());
  auto created = TestAwaitable::create(**eventLoop, TestAwaitableEventBase,
                                       static_cast<int>(TestEventId::data));
  TEST_ASSERT_TRUE(created.has_value());

  BinarySemaphore started;
  BinarySemaphore completed;
  BinarySemaphore poolTurnCompleted;
  TEST_ASSERT_NOT_NULL(started.handle);
  TEST_ASSERT_NOT_NULL(completed.handle);
  TEST_ASSERT_NOT_NULL(poolTurnCompleted.handle);

  std::stop_source stopSource;
  AwaitedEvent result;
  bool threw = false;
  bool poolTurnThrew = false;
  capy::thread_pool pool{1};
  launch(pool, stopSource.get_token(), completed, threw,
         awaitOneEvent(*created, started, result));

  const bool coroutineStarted = started.take(pdMS_TO_TICKS(1000));
  const bool waiterSuspended =
      coroutineStarted &&
      waitForPoolTurn(pool, poolTurnCompleted, poolTurnThrew);
  requestStop(stopSource);
  const bool coroutineCompleted =
      waitForCompletion(completed, stopSource, pool);

  TEST_ASSERT_TRUE(coroutineStarted);
  TEST_ASSERT_TRUE(waiterSuspended);
  TEST_ASSERT_FALSE(poolTurnThrew);
  TEST_ASSERT_TRUE(coroutineCompleted);
  TEST_ASSERT_FALSE(threw);
  TEST_ASSERT_TRUE(result.error ==
                   capy::make_error_code(capy::error::canceled));
  TEST_ASSERT_FALSE(result.hasEvent);
}

TEST_CASE("EventAwaitable cancellation preserves a later event",
          "[event_awaitable][cancellation][capy]") {
  auto eventLoop = brilliant::ESPEventLoop::EventLoop::getDefault();
  TEST_ASSERT_TRUE(eventLoop.has_value());
  auto* loop = *eventLoop;
  auto created = TestAwaitable::create(*loop, TestAwaitableEventBase,
                                       static_cast<int>(TestEventId::data));
  TEST_ASSERT_TRUE(created.has_value());

  BinarySemaphore firstStarted;
  BinarySemaphore firstCompleted;
  BinarySemaphore poolTurnCompleted;
  BinarySemaphore barrierReached;
  BinarySemaphore secondStarted;
  BinarySemaphore secondCompleted;
  TEST_ASSERT_NOT_NULL(firstStarted.handle);
  TEST_ASSERT_NOT_NULL(firstCompleted.handle);
  TEST_ASSERT_NOT_NULL(poolTurnCompleted.handle);
  TEST_ASSERT_NOT_NULL(barrierReached.handle);
  TEST_ASSERT_NOT_NULL(secondStarted.handle);
  TEST_ASSERT_NOT_NULL(secondCompleted.handle);

  std::stop_source firstStopSource;
  AwaitedEvent firstResult;
  bool firstThrew = false;
  bool poolTurnThrew = false;
  capy::thread_pool pool{1};
  launch(pool, firstStopSource.get_token(), firstCompleted, firstThrew,
         awaitOneEvent(*created, firstStarted, firstResult));

  const bool firstStartedWaiting = firstStarted.take(pdMS_TO_TICKS(1000));
  const bool waiterSuspended =
      firstStartedWaiting &&
      waitForPoolTurn(pool, poolTurnCompleted, poolTurnThrew);
  requestStop(firstStopSource);
  const bool firstFinished =
      waitForCompletion(firstCompleted, firstStopSource, pool);
  TEST_ASSERT_TRUE(firstStartedWaiting);
  TEST_ASSERT_TRUE(waiterSuspended);
  TEST_ASSERT_FALSE(poolTurnThrew);
  TEST_ASSERT_TRUE(firstFinished);
  TEST_ASSERT_FALSE(firstThrew);
  TEST_ASSERT_TRUE(firstResult.error ==
                   capy::make_error_code(capy::error::canceled));
  TEST_ASSERT_FALSE(firstResult.hasEvent);

  const TestPayload payload{73};
  auto postError =
      loop->postEvent(TestAwaitableEventBase, TestEventId::data, payload);
  if (!postError) {
    postError = postBarrierAndWait(*loop, barrierReached);
  }
  TEST_ASSERT_FALSE(static_cast<bool>(postError));

  std::stop_source secondStopSource;
  AwaitedEvent secondResult;
  bool secondThrew = false;
  launch(pool, secondStopSource.get_token(), secondCompleted, secondThrew,
         awaitOneEvent(*created, secondStarted, secondResult));
  const bool secondFinished =
      waitForCompletion(secondCompleted, secondStopSource, pool);

  TEST_ASSERT_TRUE(secondStarted.take(pdMS_TO_TICKS(1000)));
  TEST_ASSERT_TRUE(secondFinished);
  TEST_ASSERT_FALSE(secondThrew);
  TEST_ASSERT_FALSE(static_cast<bool>(secondResult.error));
  TEST_ASSERT_TRUE(secondResult.hasEvent);
  TEST_ASSERT_TRUE(secondResult.hasPayload);
  TEST_ASSERT_EQUAL(73, secondResult.payload);
}

TEST_CASE("EventAwaitable delivers an event claimed before cancellation",
          "[event_awaitable][cancellation][capy]") {
  auto eventLoop = brilliant::ESPEventLoop::EventLoop::getDefault();
  TEST_ASSERT_TRUE(eventLoop.has_value());
  auto* loop = *eventLoop;
  auto created = TestAwaitable::create(*loop, TestAwaitableEventBase,
                                       static_cast<int>(TestEventId::data));
  TEST_ASSERT_TRUE(created.has_value());

  BinarySemaphore started;
  BinarySemaphore completed;
  BinarySemaphore poolTurnCompleted;
  BinarySemaphore barrierReached;
  TEST_ASSERT_NOT_NULL(started.handle);
  TEST_ASSERT_NOT_NULL(completed.handle);
  TEST_ASSERT_NOT_NULL(poolTurnCompleted.handle);
  TEST_ASSERT_NOT_NULL(barrierReached.handle);

  std::stop_source stopSource;
  AwaitedEvent result;
  bool threw = false;
  bool poolTurnThrew = false;
  capy::thread_pool pool{1};
  launch(pool, stopSource.get_token(), completed, threw,
         awaitOneEvent(*created, started, result));

  const bool coroutineStarted = started.take(pdMS_TO_TICKS(1000));
  const bool waiterSuspended =
      coroutineStarted &&
      waitForPoolTurn(pool, poolTurnCompleted, poolTurnThrew);
  std::error_code postError;
  if (waiterSuspended) {
    const TestPayload payload{84};
    postError =
        loop->postEvent(TestAwaitableEventBase, TestEventId::data, payload);
    if (!postError) {
      postError = postBarrierAndWait(*loop, barrierReached);
    }
  }
  requestStop(stopSource);
  const bool coroutineFinished = waitForCompletion(completed, stopSource, pool);

  TEST_ASSERT_TRUE(coroutineStarted);
  TEST_ASSERT_TRUE(waiterSuspended);
  TEST_ASSERT_FALSE(poolTurnThrew);
  TEST_ASSERT_FALSE(static_cast<bool>(postError));
  TEST_ASSERT_TRUE(coroutineFinished);
  TEST_ASSERT_FALSE(threw);
  TEST_ASSERT_FALSE(static_cast<bool>(result.error));
  TEST_ASSERT_TRUE(result.hasEvent);
  TEST_ASSERT_TRUE(result.hasPayload);
  TEST_ASSERT_EQUAL(84, result.payload);
}
