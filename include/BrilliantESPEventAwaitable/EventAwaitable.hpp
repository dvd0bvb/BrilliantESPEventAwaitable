/*
 * SPDX-FileCopyrightText: 2026 David Brill
 * SPDX-License-Identifier: MIT
 */

/**
 * @file EventAwaitable.hpp
 * @brief Adapts ESP-IDF events for use with Capy coroutines.
 */

#pragma once

#include <boost/capy.hpp>
#include <boost/capy/error.hpp>
#include <cassert>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

#include "BrilliantESPEventLoop/EventLoop.hpp"
#include "BrilliantESPRingBuffer/RingBuffer.hpp"
#include "esp_event_base.h"

namespace brilliant::ESPEventLoop {

  /**
   * @brief Maps an event identifier to its payload traits.
   * @tparam Base Event tag type.
   * @tparam ID Event identifier.
   *
   * Specialize this type for every identifier listed by EventRegistry<Base>.
   */
  template <class Base, int ID>
  struct EventTraits;

  /**
   * @brief Provides default traits for trivially copyable event payloads.
   * @tparam T Event payload type.
   */
  template <class T>
  struct DefaultEventTraits {
    using type = T;

    /**
     * @brief Copies a payload from an ESP-IDF event callback.
     * @param event Pointer to the event payload.
     * @return A copy of the payload.
     */
    static T copy(const void* event)
      requires std::is_trivially_copyable_v<T>
    {
      return *static_cast<const T*>(event);
    }
  };

  /**
   * @brief Lists the event identifiers associated with an event tag.
   * @tparam Base Event tag type.
   *
   * Specialize this type with an std::integer_sequence of event identifiers.
   */
  template <class Base>
  struct EventRegistry {
    using IDs = std::integer_sequence<int>;
  };

  /**
   * @brief Makes matching ESP-IDF events available to Capy coroutines.
   *
   * @tparam Base Event tag used by EventRegistry and EventTraits.
   * @tparam Ts Payload types that can be stored in Wrapper::event.
   *
   * The event loop copies matching events into an internal buffer. For an
   * event payload to be stored, its EventTraits<Base, ID>::type must match one
   * of Ts. The EventLoop must outlive this object, and this object must outlive
   * any suspended wait. Only one wait may be active at a time.
   */
  template <class Base, class... Ts>
  class EventAwaitable {
  public:
    /** @brief Owns a copy of an event delivered by the event loop. */
    struct Wrapper {
      /** @brief Event base identifier. */
      esp_event_base_t base;

      /** @brief Event identifier. */
      int id;

      /** @brief Copied payload, or std::monostate if no type matched. */
      std::variant<std::monostate, Ts...> event;
    };

  private:
    template <class T>
    static constexpr bool IsInPack = (std::is_same_v<T, Ts> || ...);

    struct State;

  public:
    /**
     * @brief Creates an awaitable and registers its event handler.
     *
     * @param eventLoop Event loop to observe; it must outlive the returned
     *        awaitable.
     * @param base Event base identifier to match.
     * @param id Event identifier to match. It should be listed in
     *        EventRegistry<Base>::IDs, with traits mapping its payload to one
     *        of Ts.
     * @param backlog Maximum number of pending events to buffer. The default
     *        is 5.
     * @return The awaitable, or an error if buffer allocation or handler
     *         registration fails.
     *
     * If the buffer fills, the overflow error is returned to the active waiter,
     * or retained until a later wait after buffered events are drained.
     */
    static auto create(EventLoop& eventLoop, esp_event_base_t base, int id,
                       std::size_t backlog = 5)
        -> std::expected<EventAwaitable, std::error_code> {
      auto ringbuf = ESPRingBuffer::NoSplitBuffer<Wrapper>::create(
          backlog, std::chrono::milliseconds{0});
      if (!ringbuf) {
        return std::unexpected(ringbuf.error());
      }

      auto state = std::make_unique<State>(eventLoop, std::move(*ringbuf));

      auto eventHandler = eventLoop.registerHandler(
          base, id,
          [statePtr = state.get()](esp_event_base_t base, int id, void* event) {
            Wrapper wrapper{.base = base, .id = id, .event = {}};

            using IDSequence = typename EventRegistry<Base>::IDs;
            [&]<int... IDs>(std::integer_sequence<int, IDs...>) {
              (
                  [&]() {
                    if (id == IDs) {
                      using T = typename EventTraits<Base, IDs>::type;
                      if constexpr (IsInPack<T>) {
                        wrapper.event.template emplace<T>(
                            EventTraits<Base, IDs>::copy(event));
                      }
                    }
                  }(),
                  ...);
            }(IDSequence{});

            auto pushError = statePtr->ringBuffer.push(wrapper);
            RingbufAwaiter* waiter = nullptr;
            {
              std::lock_guard lock(statePtr->mutex);
              if (pushError) {
                if (statePtr->waiter) {
                  waiter = std::exchange(statePtr->waiter, nullptr);
                  waiter->error = pushError;
                  waiter->suspended = false;
                  waiter->notified = true;
                } else if (!statePtr->pendingError) {
                  // Coalesce overflow errors until a waiter can observe one.
                  statePtr->pendingError = pushError;
                }
              } else if (statePtr->waiter) {
                waiter = std::exchange(statePtr->waiter, nullptr);
                waiter->suspended = false;
                waiter->notified = true;
              }
            }
            if (waiter) {
              waiter->ex.post(waiter->cont);
            }
          });
      if (!eventHandler) {
        return std::unexpected(eventHandler.error());
      }
      state->eventHandler = *eventHandler;
      return EventAwaitable(std::move(state));
    }

    /**
     * @brief Unregisters the event handler and releases the buffered state.
     * @warning The EventLoop must outlive this object. Do not destroy this
     *          object while a wait is suspended.
     */
    ~EventAwaitable();

    /** @brief Copying an event awaitable is not supported. */
    EventAwaitable(const EventAwaitable&) = delete;

    /** @brief Copy assignment is not supported. */
    auto operator=(const EventAwaitable&) -> EventAwaitable& = delete;

    /**
     * @brief Transfers ownership of the event handler and buffered state.
     * @param other Awaitable to move from.
     */
    EventAwaitable(EventAwaitable&& other) noexcept;

    /**
     * @brief Replaces this awaitable with another one's state.
     * @param other Awaitable to move from.
     * @return This awaitable.
     * @warning Do not move-assign while a wait on this object is suspended.
     */
    auto operator=(EventAwaitable&& other) noexcept -> EventAwaitable&;

    /** @brief Coroutine awaiter returned by wait(). */
    struct RingbufAwaiter {
      friend class EventAwaitable;

      State* state;
      boost::capy::continuation cont;
      boost::capy::executor_ref ex;
      std::error_code error;
      bool ownsWait = false;
      bool suspended = false;
      bool notified = false;

      struct CancelFn {
        RingbufAwaiter* self;

        void operator()() const noexcept;
      };

      std::optional<std::stop_callback<CancelFn>> stopCb;

      RingbufAwaiter(State* s) : state(s) {}

      ~RingbufAwaiter();

      RingbufAwaiter(RingbufAwaiter&& other) noexcept
          : state(other.state),
            cont(other.cont),
            ex(other.ex),
            error(other.error),
            ownsWait(std::exchange(other.ownsWait, false)) {
        assert(!other.suspended && !other.stopCb);
      }

      bool await_ready();

      std::coroutine_handle<> await_suspend(std::coroutine_handle<> h,
                                            boost::capy::io_env const* env);

      boost::capy::io_result<Wrapper*> await_resume();
    };

    /**
     * @brief Waits for the next buffered or newly received event.
     * @return An awaiter yielding a Capy result containing a pointer to the
     *         event wrapper, or an error.
     *
     * A second concurrent wait completes with
     * std::errc::operation_in_progress. Cancellation is reported as a Capy
     * canceled error. A buffer overflow is reported to the active wait, or
     * retained until a later wait after buffered events are drained. The
     * returned wrapper is owned by this object and is overwritten by its next
     * successful wait.
     */
    RingbufAwaiter wait() { return RingbufAwaiter{_state.get()}; }

  private:
    EventAwaitable(std::unique_ptr<State> state) : _state(std::move(state)) {}

    struct State {
      State(EventLoop& eventLoop,
            ESPRingBuffer::NoSplitBuffer<Wrapper>&& buffer)
          : loop(&eventLoop), ringBuffer(std::move(buffer)) {}

      ~State() {
        if (eventHandler) {
          loop->removeHandler(eventHandler);
        }
      }

      EventLoop* loop;
      EventHandler* eventHandler = nullptr;
      std::mutex mutex;
      ESPRingBuffer::NoSplitBuffer<Wrapper> ringBuffer;
      Wrapper wrapper{};
      RingbufAwaiter* waiter = nullptr;
      bool activeWait = false;
      std::error_code pendingError;
    };

    std::unique_ptr<State> _state;
  };

  template <class Base, class... Ts>
  EventAwaitable<Base, Ts...>::~EventAwaitable() = default;

  template <class Base, class... Ts>
  EventAwaitable<Base, Ts...>::EventAwaitable(EventAwaitable&&) noexcept =
      default;

  template <class Base, class... Ts>
  auto EventAwaitable<Base, Ts...>::operator=(EventAwaitable&&) noexcept
      -> EventAwaitable& = default;

  template <class Base, class... Ts>
  EventAwaitable<Base, Ts...>::RingbufAwaiter::~RingbufAwaiter() {
    stopCb.reset();
    if (ownsWait) {
      std::lock_guard lock(state->mutex);
      if (state->waiter == this) {
        state->waiter = nullptr;
      }
      state->activeWait = false;
    }
  }

  template <class Base, class... Ts>
  bool EventAwaitable<Base, Ts...>::RingbufAwaiter::await_ready() {
    std::lock_guard lock(state->mutex);
    if (state->activeWait) {
      error = std::make_error_code(std::errc::operation_in_progress);
      return true;
    }

    state->activeWait = true;
    ownsWait = true;
    if (state->ringBuffer.front() != nullptr) {
      return true;
    }
    if (state->pendingError) {
      error = std::exchange(state->pendingError, std::error_code{});
      return true;
    }
    return false;
  }

  template <class Base, class... Ts>
  std::coroutine_handle<>
  EventAwaitable<Base, Ts...>::RingbufAwaiter::await_suspend(
      std::coroutine_handle<> h, boost::capy::io_env const* env) {
    cont.h = h;
    ex = env->executor;
    stopCb.emplace(env->stop_token, CancelFn{this});
    {
      std::lock_guard lock(state->mutex);
      if (error) {
        return h;
      }
      if (state->ringBuffer.front() != nullptr) {
        return h;
      }
      if (state->pendingError) {
        error = std::exchange(state->pendingError, std::error_code{});
        return h;
      }
      state->waiter = this;
      suspended = true;
    }
    return std::noop_coroutine();
  }

  template <class Base, class... Ts>
  boost::capy::io_result<typename EventAwaitable<Base, Ts...>::Wrapper*>
  EventAwaitable<Base, Ts...>::RingbufAwaiter::await_resume() {
    stopCb.reset();
    if (!ownsWait) {
      return {error, nullptr};
    }

    std::error_code resultError;
    Wrapper* result = nullptr;
    {
      std::lock_guard lock(state->mutex);
      if (state->waiter == this) {
        state->waiter = nullptr;
      }
      suspended = false;

      if (error) {
        resultError = error;
      } else if (auto* item = state->ringBuffer.front()) {
        state->wrapper = std::move(*item);
        state->ringBuffer.pop();
        result = &state->wrapper;
      } else if (state->pendingError) {
        resultError = std::exchange(state->pendingError, std::error_code{});
      }

      state->activeWait = false;
      ownsWait = false;
    }
    return {resultError, result};
  }

  template <class Base, class... Ts>
  void EventAwaitable<Base, Ts...>::RingbufAwaiter::CancelFn::operator()()
      const noexcept {
    auto* const awaiter = self;
    bool shouldPost = false;
    {
      std::lock_guard lock(awaiter->state->mutex);
      if (awaiter->notified) {
        return;
      }

      awaiter->error =
          boost::capy::make_error_code(boost::capy::error::canceled);
      if (awaiter->state->waiter == awaiter) {
        awaiter->state->waiter = nullptr;
        awaiter->suspended = false;
        shouldPost = true;
      }
    }
    if (shouldPost) {
      awaiter->ex.post(awaiter->cont);
    }
  }

}  // namespace brilliant::ESPEventLoop
