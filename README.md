[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT) <a href="https://www.buymeacoffee.com/dvd0bvb" target="_blank"><img src="https://cdn.buymeacoffee.com/buttons/v2/default-yellow.png" alt="Buy Me A Coffee" style="height:20px !important;width: 80px !important;" ></a>

# BrilliantESPEventAwaitable

BrilliantESPEventAwaitable is a C++ coroutine adapter built on the Boost.Capy coroutine framework. It registers ESP-IDF event handlers, copies matching events into a bounded buffer, and makes them available through `co_await`. Coroutine continuations are posted to the executor associated with the awaiting Capy task.

## Usage

`EventRegistry` lists the event identifiers for a tag type. `EventTraits` maps each identifier to its payload type and provides a copy operation. For trivially copyable payloads, a specialization can inherit from `DefaultEventTraits`.

```cpp
#include <boost/capy.hpp>
#include <cstdint>
#include <optional>
#include <system_error>
#include <utility>
#include <variant>

#include "BrilliantESPEventAwaitable/EventAwaitable.hpp"
#include "BrilliantESPEventLoop/EventLoop.hpp"
#include "esp_event.h"

ESP_EVENT_DECLARE_BASE(AppEventsBase);
ESP_EVENT_DEFINE_BASE(AppEventsBase);

struct AppEventTag {};

enum class AppEventId : int {
  temperature_changed = 1,
};

struct TemperatureChanged {
  float celsius;
};

namespace brilliant::ESPEventLoop {

  template <>
  struct EventRegistry<AppEventTag> {
    using IDs = std::integer_sequence<
        int, static_cast<int>(AppEventId::temperature_changed)>;
  };

  template <>
  struct EventTraits<
      AppEventTag, static_cast<int>(AppEventId::temperature_changed)> {
    using type = TemperatureChanged;

    static auto copy(const void* event) -> type {
      return *static_cast<const type*>(event);
    }
  };

}  // namespace brilliant::ESPEventLoop

using TemperatureEvents =
    brilliant::ESPEventLoop::EventAwaitable<AppEventTag, TemperatureChanged>;
namespace capy = boost::capy;

auto receiveTemperature(TemperatureEvents& events, std::error_code& errorOut,
                        float& temperatureOut) -> capy::io_task<> {
  auto [error, wrapper] = co_await events.wait();
  if (error) {
    errorOut = error;
  } else if (wrapper) {
    if (const auto* temperature =
            std::get_if<TemperatureChanged>(&wrapper->event)) {
      temperatureOut = temperature->celsius;
    }
  }
  co_return capy::io_result<>{};
}

void startReceiving(brilliant::ESPEventLoop::EventLoop& loop,
                    std::optional<TemperatureEvents>& storage) {
  auto created = TemperatureEvents::create(
      loop, AppEventsBase,
      static_cast<int>(AppEventId::temperature_changed), 8);
  if (!created) {
    // Report created.error().
    return;
  }

  storage.emplace(std::move(*created));
  // Launch receiveTemperature(*storage, ...) on a Capy executor.
  // Keep storage and loop alive while the coroutine may be suspended.
}
```

For payload types that are trivially copyable, the `EventTraits` specialization can instead inherit from `DefaultEventTraits<TemperatureChanged>`. For non-trivial payloads, `copy()` must produce an owned value; the ESP-IDF event data pointer is only valid during the callback.

`create()` returns `std::expected<EventAwaitable, std::error_code>` and reports buffer-allocation or handler-registration errors. The backlog defaults to 5. If it overflows, the error is returned to the active waiter or retained until a later wait after already-buffered events are drained. Only one wait may be active at a time, and the `EventLoop` must outlive the awaitable. A successful wait returns a pointer to a wrapper owned by the awaitable; the next successful wait overwrites it.

## Resource use

The following table shows the reported heap consumed per registered handler. The single-handler figures include first-registration overhead and should not be treated as marginal per-handler costs.

| Handlers | Raw ESP-IDF | BrilliantESPEventLoop | EventAwaitable |
| ---: | ---: | ---: | ---: |
| 1 | 84 B | 104 B | 520 B |
| 10 | 37 B | 62 B | 486 B |
| 32 | 33 B | 57 B | 475 B |
| 100 | 32 B | 57 B | 474 B |

The benchmark also reported stack high-water marks (minimum remaining stack). The registration event-loop task reported 1,064 bytes. In the delivery matrix, raw and wrapper event-loop tasks reported 1,032–1,064 bytes; the awaitable event-loop task reported 736–888 bytes, and its consumer reported 1,644–1,692 bytes.

## Timing benchmarks

The following results are from optimized ESP-IDF benchmark runs (`-O2`, CPU at 160 MHz), with three warmup and five measured iterations. Times are median / worst in microseconds. Registration and removal times cover the full operation for the indicated number of handlers.

| Handlers | Raw register | Wrapper register | Awaitable register |
| ---: | ---: | ---: | ---: |
| 1 | 61 / 64 | 285 / 288 | 309 / 333 |
| 10 | 328 / 333 | 2,010 / 2,018 | 2,582 / 2,614 |
| 32 | 972 / 976 | 6,132 / 6,140 | 8,059 / 8,087 |
| 100 | 3,079 / 3,093 | 18,962 / 18,968 | 25,078 / 25,104 |

| Handlers | Raw remove | Wrapper remove | Awaitable remove |
| ---: | ---: | ---: | ---: |
| 1 | 36 / 36 | 195 / 243 | 243 / 291 |
| 10 | 217 / 217 | 433 / 480 | 1,814 / 1,862 |
| 32 | 659 / 660 | 1,052 / 1,099 | 5,706 / 5,763 |
| 100 | 2,028 / 2,028 | 3,259 / 3,303 | 18,031 / 18,086 |

Delivery measurements posted 1,000 events with an awaitable backlog of 1,001. The post time measures the posting loop; end-to-end time includes waiting until all events were consumed. The event-loop queue sizes were 5, 20, and 100.

Post time (median / worst, microseconds):

| Queue size | Raw ESP-IDF | BrilliantESPEventLoop | EventAwaitable |
| ---: | ---: | ---: | ---: |
| 5 | 35,312 / 43,591 | 27,187 / 52,099 | 116,694 / 116,744 |
| 20 | 36,695 / 46,068 | 42,970 / 52,098 | 117,748 / 117,768 |
| 100 | 28,449 / 42,038 | 50,318 / 52,094 | 108,109 / 116,441 |

End-to-end time (median / worst, microseconds):

| Queue size | Raw ESP-IDF | BrilliantESPEventLoop | EventAwaitable |
| ---: | ---: | ---: | ---: |
| 5 | 35,404 / 43,676 | 27,284 / 52,106 | 116,805 / 116,885 |
| 20 | 36,967 / 46,334 | 43,248 / 52,105 | 117,888 / 117,909 |
| 100 | 29,671 / 43,266 | 50,560 / 52,101 | 108,257 / 116,583 |

These are measurements from one ESP-IDF device configuration, not timing guarantees. Results vary with target, ESP-IDF version, compiler settings, event-loop queue size, and system load. The wrapper and raw posting results vary between queue sizes, so they should not be read as a consistent speedup.

Raw and wrapper handlers run directly on the event-loop task. EventAwaitable also copies each event into its wrapper and bounded buffer, synchronizes shared state, and posts a suspended coroutine continuation to its Capy executor. Cost-isolation analyses suggests that this executor handoff and consumer scheduling account for most of the added delivery time. Callback-only handling took about 38 ms per 1,000 events, compared with about 122 ms for an executor signal and 116 ms for EventAwaitable. Buffer-path and stop-token variations were comparatively small, so the results do not point to payload copying or cancellation handling as the primary bottleneck.
