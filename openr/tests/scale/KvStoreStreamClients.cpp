/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/KvStoreStreamClients.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

#include <fmt/format.h>
#include <folly/CancellationToken.h>
#include <folly/Random.h>
#include <folly/SocketAddress.h>
#include <folly/Synchronized.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp/util/EnumUtils.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>

#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>

namespace openr {

namespace detail {

using OpenrCtrlCppClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;

// Subscribers share a client only on this connection's event base.
struct StreamConnection {
  folly::EventBase* evb{nullptr};
  std::weak_ptr<OpenrCtrlCppClient> client;
};

using StreamSnapshot = std::variant<
    std::vector<thrift::Publication>,
    thrift::RouteDatabase,
    thrift::RouteDatabaseDetail>;

struct StreamSubscriber {
  struct Observation {
    using Spec = std::variant<
        thrift::StreamExpectation,
        thrift::StreamSequenceExpectation,
        thrift::FibStreamSequenceExpectation>;
    int64_t id;
    Spec spec;
    std::chrono::steady_clock::time_point deadline;
    thrift::StreamExpectationStatus status{
        thrift::StreamExpectationStatus::PENDING};
    size_t nextPublication{0};
  };

  /*
   * Settings that change() writes. Each change cancels `wake`, which ends
   * the current stall or read-delay wait; a reconnect also cancels
   * `reconnect`, which ends the current stream. change() replaces each
   * cancelled source with a new one.
   */
  struct Control {
    int32_t readDelayMs{0};
    int32_t bufferSize{0};
    bool stalled{false};
    folly::CancellationSource wake;
    folly::CancellationSource reconnect;
    bool suspended{false};
    bool live{false};
    thrift::StreamOverflowRecovery overflowRecovery;
    std::set<std::string> snapshotAreas;
    std::optional<thrift::StreamInitialSnapshot> initialSnapshot;
    std::optional<Observation> observation;
  };

  int32_t id{0};
  thrift::StreamSubscriberKind kind{thrift::StreamSubscriberKind::KVSTORE};
  thrift::KeyDumpParams filter;
  std::set<std::string> areas;
  int32_t reconnectDelayMs{0};
  bool retainConnectionOnOverflow{false};
  std::shared_ptr<StreamConnection> connection;
  folly::Synchronized<Control> control;
  std::atomic<int64_t> observing{0};
  folly::Synchronized<thrift::StreamSubscriberStats> stats;
};

struct StreamPoller {
  int32_t id{0};
  thrift::KeyDumpParams filter;
  std::string area;
  std::chrono::milliseconds interval{0};
  folly::EventBase* evb{nullptr};
  folly::Synchronized<thrift::StreamPollerStats> stats;
};

} // namespace detail

namespace {

using detail::OpenrCtrlCppClient;
using detail::StreamPoller;
using detail::StreamSnapshot;
using detail::StreamSubscriber;
using thrift::StreamEndReason;
using thrift::StreamEventKind;
using thrift::StreamExpectationStatus;
using thrift::StreamInitialSnapshotStatus;
using thrift::StreamOverflowRecoveryStatus;
using thrift::StreamSubscriberKind;
using thrift::StreamSubscriberState;
using Clock = std::chrono::steady_clock;
using Notify = std::function<void()>;

constexpr std::chrono::milliseconds kConnectTimeout{5000};
constexpr std::chrono::milliseconds kRpcTimeout{60000};
constexpr std::chrono::milliseconds kCountersTimeout{10000};
// Upper bound of one wait for a change, a reconnect request or a stop.
constexpr std::chrono::hours kIdleWait{1};
constexpr size_t kMaxIoThreads{8};
constexpr int64_t kMaxInitialSnapshotSubscribers{16};
constexpr size_t kMaxInitialSnapshotPublications{64};
constexpr int64_t kMaxInitialSnapshotKeys{1024};
constexpr int64_t kMaxInitialSnapshotBytes{1 << 20};
constexpr size_t kMaxExpectedPublications{128};
constexpr size_t kMaxSequenceExpectationBytes{1 << 20};
constexpr std::string_view kSenderIdToken{"{id}"};

/*
 * Substrings of the stream errors. Open/R sends the queue limit, total
 * budget and shutdown messages; the Thrift server sends the credit timeout,
 * e.g. "Stream credit timeout: chunksInMemory=1".
 */
constexpr std::array<std::pair<std::string_view, StreamEndReason>, 4>
    kEndMessages{{
        {"queue limit", StreamEndReason::OVERFLOW},
        {"total budget", StreamEndReason::BUDGET},
        {"publisher terminated", StreamEndReason::SHUTDOWN},
        {"credit timeout", StreamEndReason::CREDIT_TIMEOUT},
    }};

int64_t
elapsedMs(Clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             Clock::now() - start)
      .count();
}

template <typename Payload>
int64_t
serializedSize(const Payload& payload) {
  apache::thrift::CompactProtocolWriter writer;
  return payload.serializedSizeZC(&writer);
}

int64_t
numKeys(const thrift::Publication& pub) {
  return pub.keyVals()->size() + pub.expiredKeys()->size();
}

std::string
expandSenderId(std::string senderId, int32_t id) {
  const auto idStr = std::to_string(id);
  for (auto pos = senderId.find(kSenderIdToken); pos != std::string::npos;
       pos = senderId.find(kSenderIdToken, pos + idStr.size())) {
    senderId.replace(pos, kSenderIdToken.size(), idStr);
  }
  return senderId;
}

void
requireNonNegative(int64_t value, std::string_view name) {
  if (value < 0) {
    throw std::invalid_argument(
        fmt::format("{} must not be negative (got {})", name, value));
  }
}

void
validateConfig(const thrift::StreamClientsConfig& config) {
  const auto& dut = *config.dut();
  if (!dut.host().has_value() || dut.host()->empty()) {
    throw std::invalid_argument("dut.host must be set");
  }
  if (*dut.port() < 1 || *dut.port() > 65535) {
    throw std::invalid_argument(
        fmt::format("dut.port must be in 1-65535 (got {})", *dut.port()));
  }
  int64_t initialSnapshotSubscribers{0};
  for (const auto& group : *config.subscribers()) {
    requireNonNegative(*group.count(), "subscribers.count");
    requireNonNegative(*group.readDelayMs(), "subscribers.readDelayMs");
    requireNonNegative(*group.bufferSize(), "subscribers.bufferSize");
    if (group.filterOperator().has_value() &&
        *group.filterOperator() != thrift::FilterOperator::AND &&
        *group.filterOperator() != thrift::FilterOperator::OR) {
      throw std::invalid_argument(
          "subscribers.filterOperator must be AND or OR");
    }
    if (group.connectionGroup() && group.connectionGroup()->empty()) {
      throw std::invalid_argument(
          "subscribers.connectionGroup must be nonempty");
    }
    if (*group.kind() != StreamSubscriberKind::KVSTORE &&
        *group.kind() != StreamSubscriberKind::FIB &&
        *group.kind() != StreamSubscriberKind::FIB_DETAIL) {
      throw std::invalid_argument("Unknown subscriber kind");
    }
    if (*group.kind() != StreamSubscriberKind::KVSTORE &&
        (!group.keyPrefixes()->empty() || !group.areas()->empty() ||
         group.senderId() || !*group.ignoreTtl() ||
         !group.originatorIds()->empty() || group.filterOperator() ||
         *group.doNotPublishValue())) {
      throw std::invalid_argument(
          "KvStore filters require a KVSTORE subscriber");
    }
    if (*group.captureInitialSnapshot()) {
      initialSnapshotSubscribers += *group.count();
    }
  }
  if (initialSnapshotSubscribers > kMaxInitialSnapshotSubscribers) {
    throw std::invalid_argument(
        fmt::format(
            "captureInitialSnapshot supports at most {} subscribers",
            kMaxInitialSnapshotSubscribers));
  }
  for (const auto& group : *config.pollers()) {
    requireNonNegative(*group.count(), "pollers.count");
    requireNonNegative(*group.intervalMs(), "pollers.intervalMs");
  }
}

/*
 * Resolves the DUT host on each call, so a client can start before the DUT
 * name resolves. Throws std::system_error when the lookup fails.
 */
std::unique_ptr<OpenrCtrlCppClient>
makeClient(folly::EventBase* evb, const thrift::DutConnection& dut) {
  const folly::SocketAddress address(
      *dut.host(),
      static_cast<uint16_t>(*dut.port()),
      /*allowNameLookup=*/true);
  auto socket =
      folly::AsyncSocket::newSocket(evb, address, kConnectTimeout.count());
  return std::make_unique<OpenrCtrlCppClient>(
      apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
}

// Returns at the end of `duration` or when `token` is cancelled.
folly::coro::movable_task<void>
sleepFor(std::chrono::milliseconds duration, folly::CancellationToken token) {
  co_await folly::coro::co_withCancellation(
      std::move(token), folly::coro::sleepReturnEarlyOnCancel(duration));
}

template <typename Stats, typename Fn>
void
updateStats(folly::Synchronized<Stats>& stats, const Notify& notify, Fn&& fn) {
  stats.withWLock(std::forward<Fn>(fn));
  if (notify) {
    notify();
  }
}

void
setState(
    StreamSubscriber& sub, StreamSubscriberState state, const Notify& notify) {
  const bool changed = sub.stats.withWLock([&](auto& stats) {
    if (*stats.state() == state) {
      return false;
    }
    stats.state() = state;
    return true;
  });
  if (changed && notify) {
    notify();
  }
}

void
finishObservation(
    StreamSubscriber& sub,
    StreamSubscriber::Control& control,
    StreamExpectationStatus status) {
  if (control.observation &&
      control.observation->status == StreamExpectationStatus::PENDING) {
    control.observation->status = status;
    sub.observing.store(0, std::memory_order_release);
  }
}

void
expireObservation(StreamSubscriber& sub, StreamSubscriber::Control& control) {
  if (control.observation && Clock::now() >= control.observation->deadline) {
    const auto* event =
        std::get_if<thrift::StreamExpectation>(&control.observation->spec);
    finishObservation(
        sub,
        control,
        event && *event->absent() ? StreamExpectationStatus::SATISFIED
                                  : StreamExpectationStatus::TIMED_OUT);
  }
}

template <typename Spec>
bool
matchesValue(const Spec& spec, const thrift::Value& value) {
  return spec.hasValue().value_or(true) == value.value().has_value() &&
      (!spec.version() || *spec.version() == *value.version()) &&
      (!spec.originatorId() || *spec.originatorId() == *value.originatorId()) &&
      (!spec.ttlVersion() || *spec.ttlVersion() == *value.ttlVersion()) &&
      (!spec.value() || (value.value() && *spec.value() == *value.value()));
}

bool
matchesPublication(
    const thrift::StreamExpectation& spec, const thrift::Publication& pub) {
  if (*spec.area() != *pub.area()) {
    return false;
  }
  if (*spec.kind() == StreamEventKind::EXPIRY) {
    const auto& expired = *pub.expiredKeys();
    return std::find(expired.begin(), expired.end(), *spec.key()) !=
        expired.end();
  }
  const auto it = pub.keyVals()->find(*spec.key());
  return it != pub.keyVals()->end() && matchesValue(spec, it->second);
}

bool
matchesPublication(
    const thrift::StreamPublicationExpectation& expected,
    const thrift::Publication& actual) {
  if (*actual.area() != *expected.area() ||
      actual.keyVals()->size() != expected.keyVals()->size() ||
      actual.expiredKeys()->size() != expected.expiredKeys()->size()) {
    return false;
  }
  if (*expected.expiredKeys() !=
      std::set<std::string>(
          actual.expiredKeys()->begin(), actual.expiredKeys()->end())) {
    return false;
  }
  return std::all_of(
      expected.keyVals()->begin(),
      expected.keyVals()->end(),
      [&](const auto& entry) {
        const auto it = actual.keyVals()->find(entry.first);
        return it != actual.keyVals()->end() &&
            matchesValue(entry.second, it->second);
      });
}

template <typename Message, typename Matcher>
void
observeMessage(
    StreamSubscriber& sub, const Message& message, const Matcher& match) {
  const auto id = sub.observing.load(std::memory_order_acquire);
  if (id == 0) {
    return;
  }
  auto control = sub.control.wlock();
  auto& observation = control->observation;
  if (!observation || observation->id != id ||
      observation->status != StreamExpectationStatus::PENDING ||
      Clock::now() >= observation->deadline) {
    return;
  }
  const auto status = match(*observation, message);
  if (status != StreamExpectationStatus::PENDING) {
    finishObservation(sub, *control, status);
  }
}

StreamExpectationStatus
matchPublication(
    StreamSubscriber::Observation& observation,
    const thrift::Publication& pub) {
  if (const auto* event =
          std::get_if<thrift::StreamExpectation>(&observation.spec)) {
    if (matchesPublication(*event, pub)) {
      return *event->absent() ? StreamExpectationStatus::UNEXPECTED_EVENT
                              : StreamExpectationStatus::SATISFIED;
    }
    return StreamExpectationStatus::PENDING;
  }
  const auto& publications =
      *std::get<thrift::StreamSequenceExpectation>(observation.spec)
           .publications();
  if (!matchesPublication(publications.at(observation.nextPublication), pub)) {
    return StreamExpectationStatus::UNEXPECTED_EVENT;
  }
  return ++observation.nextPublication == publications.size()
      ? StreamExpectationStatus::SATISFIED
      : StreamExpectationStatus::PENDING;
}

bool
matchesRoute(
    const thrift::UnicastRoute& expected, const thrift::UnicastRoute& actual) {
  return *expected.dest() == *actual.dest() &&
      expected.adminDistance().to_optional() ==
      actual.adminDistance().to_optional() &&
      expected.counterID().to_optional() == actual.counterID().to_optional() &&
      std::ranges::is_permutation(*expected.nextHops(), *actual.nextHops());
}

bool
matchesRoute(
    const thrift::MplsRoute& expected, const thrift::MplsRoute& actual) {
  return *expected.topLabel() == *actual.topLabel() &&
      expected.adminDistance().to_optional() ==
      actual.adminDistance().to_optional() &&
      std::ranges::is_permutation(*expected.nextHops(), *actual.nextHops());
}

bool
matchesRoute(
    const thrift::UnicastRouteDetail& expected,
    const thrift::UnicastRouteDetail& actual) {
  return matchesRoute(*expected.unicastRoute(), *actual.unicastRoute()) &&
      expected.bestRoute().to_optional() == actual.bestRoute().to_optional();
}

bool
matchesRoute(
    const thrift::MplsRouteDetail& expected,
    const thrift::MplsRouteDetail& actual) {
  return matchesRoute(*expected.mplsRoute(), *actual.mplsRoute());
}

template <typename Delta>
StreamExpectationStatus
matchFibDelta(StreamSubscriber::Observation& observation, const Delta& actual) {
  const auto& deltas =
      *std::get<thrift::FibStreamSequenceExpectation>(observation.spec)
           .deltas();
  const auto& expectedUnion = deltas.at(observation.nextPublication);
  const auto& expected = [&]() -> const Delta& {
    if constexpr (std::is_same_v<Delta, thrift::RouteDatabaseDelta>) {
      return *expectedUnion.fib();
    } else {
      return *expectedUnion.fibDetail();
    }
  }();
  const auto sameRoute = [](const auto& l, const auto& r) {
    return matchesRoute(l, r);
  };
  if (!std::ranges::is_permutation(
          *expected.unicastRoutesToUpdate(),
          *actual.unicastRoutesToUpdate(),
          sameRoute) ||
      !std::ranges::is_permutation(
          *expected.mplsRoutesToUpdate(),
          *actual.mplsRoutesToUpdate(),
          sameRoute) ||
      !std::ranges::is_permutation(
          *expected.unicastRoutesToDelete(), *actual.unicastRoutesToDelete()) ||
      !std::ranges::is_permutation(
          *expected.mplsRoutesToDelete(), *actual.mplsRoutesToDelete())) {
    return StreamExpectationStatus::UNEXPECTED_EVENT;
  }
  return ++observation.nextPublication == deltas.size()
      ? StreamExpectationStatus::SATISFIED
      : StreamExpectationStatus::PENDING;
}

void
validateObservationTimeout(int32_t timeoutMs) {
  if (timeoutMs < 1 || timeoutMs > 300000) {
    throw std::invalid_argument("timeoutMs must be in 1..300000");
  }
}

template <typename Spec>
void
validateValueMatch(const Spec& spec) {
  if (spec.version() && *spec.version() <= 0) {
    throw std::invalid_argument("version must be positive");
  }
  if (spec.ttlVersion() && *spec.ttlVersion() < 0) {
    throw std::invalid_argument("ttlVersion must not be negative");
  }
  if (spec.value() && !spec.hasValue().value_or(true)) {
    throw std::invalid_argument("A value match requires hasValue to be true");
  }
}

template <typename Spec>
void
validateValueFilter(
    const StreamSubscriber& sub, const Spec& spec, bool absent) {
  const auto hasValue = spec.hasValue().value_or(true);
  if (hasValue && *sub.filter.doNotPublishValue()) {
    throw std::invalid_argument(
        "A present value requires a subscriber that receives values");
  }
  if (!absent && !hasValue && !*sub.filter.doNotPublishValue() &&
      *sub.filter.ignoreTtl()) {
    throw std::invalid_argument(
        "A TTL-only match requires a subscriber that receives TTL updates");
  }
}

void
validateObservationArea(
    const StreamSubscriber& sub,
    const StreamSubscriber::Control& control,
    const std::string& area) {
  if (!sub.areas.empty() && !control.snapshotAreas.contains(area)) {
    throw std::invalid_argument(
        "Subscriber snapshot does not include the area");
  }
}

int64_t
beginObservation(
    StreamSubscriber& sub,
    StreamSubscriber::Control& control,
    StreamSubscriber::Observation::Spec spec,
    int32_t timeoutMs) {
  expireObservation(sub, control);
  if (control.observation &&
      control.observation->status == StreamExpectationStatus::PENDING) {
    throw std::invalid_argument("Subscriber already has a pending expectation");
  }
  // Do not reuse ids when the stream client set is replaced.
  static std::atomic<int64_t> nextId{
      static_cast<int64_t>(folly::Random::secureRand64(1, uint64_t{1} << 62))};
  const auto id = nextId.fetch_add(1, std::memory_order_relaxed);
  control.observation.emplace(
      StreamSubscriber::Observation{
          id,
          std::move(spec),
          Clock::now() + std::chrono::milliseconds(timeoutMs)});
  sub.observing.store(id, std::memory_order_release);
  return id;
}

void
invalidateStream(StreamSubscriber& sub, StreamSubscriber::Control& control) {
  control.live = false;
  finishObservation(sub, control, StreamExpectationStatus::INTERRUPTED);
}

StreamEndReason
recordEnd(
    StreamSubscriber& sub,
    StreamEndReason reason,
    std::string error,
    const Notify& notify) {
  sub.control.withWLock([&](auto& control) { invalidateStream(sub, control); });
  XLOGF(
      INFO,
      "[STREAM-CLIENT] Subscriber {} stream ended: {} {}",
      sub.id,
      apache::thrift::util::enumNameSafe(reason),
      error);
  updateStats(sub.stats, notify, [&](auto& stats) {
    stats.lastEndReason() = reason;
    stats.lastError() = std::move(error);
    auto& endReasons = stats.endReasons().value();
    endReasons[reason] += 1;
  });
  return reason;
}

StreamEndReason
recordEnd(
    StreamSubscriber& sub,
    const folly::exception_wrapper& ew,
    const Notify& notify) {
  return recordEnd(
      sub,
      KvStoreStreamClients::classifyEnd(ew),
      ew.what().toStdString(),
      notify);
}

void
recordSnapshot(
    StreamSubscriber& sub,
    StreamSnapshot snapshot,
    int64_t latencyMs,
    const folly::CancellationToken& cancel,
    const folly::CancellationToken& reconnect,
    const std::optional<std::string>& recoveryNode,
    const Notify& notify) {
  int64_t bytes{0};
  int64_t keys{0};
  const auto* pubs = std::get_if<std::vector<thrift::Publication>>(&snapshot);
  if (pubs) {
    for (const auto& pub : *pubs) {
      bytes += serializedSize(pub);
      keys += numKeys(pub);
    }
  } else if (const auto* fib = std::get_if<thrift::RouteDatabase>(&snapshot)) {
    bytes = serializedSize(*fib);
    keys = fib->unicastRoutes()->size() + fib->mplsRoutes()->size();
  } else {
    const auto& detail = std::get<thrift::RouteDatabaseDetail>(snapshot);
    bytes = serializedSize(detail);
    keys = detail.unicastRoutes()->size() + detail.mplsRoutes()->size();
  }
  sub.control.withWLock([&](auto& control) {
    if (cancel.isCancellationRequested() ||
        reconnect != control.reconnect.getToken()) {
      return;
    }
    control.snapshotAreas.clear();
    if (pubs) {
      for (const auto& pub : *pubs) {
        control.snapshotAreas.insert(*pub.area());
      }
    }
    control.live = true;
    auto* captured =
        control.initialSnapshot ? &*control.initialSnapshot : nullptr;
    if (recoveryNode) {
      control.overflowRecovery.status() =
          StreamOverflowRecoveryStatus::SUCCEEDED;
      control.overflowRecovery.nodeName() = *recoveryNode;
      if (captured) {
        captured = &control.overflowRecovery.snapshot().emplace();
      }
    }
    if (!captured ||
        *captured->status() != StreamInitialSnapshotStatus::PENDING) {
      return;
    }
    if ((pubs && pubs->size() > kMaxInitialSnapshotPublications) ||
        keys > kMaxInitialSnapshotKeys || bytes > kMaxInitialSnapshotBytes) {
      captured->status() = StreamInitialSnapshotStatus::LIMIT_EXCEEDED;
      return;
    }
    if (pubs) {
      captured->publications() =
          std::get<std::vector<thrift::Publication>>(std::move(snapshot));
    } else if (auto* fib = std::get_if<thrift::RouteDatabase>(&snapshot)) {
      captured->fib() = std::move(*fib);
    } else {
      captured->fibDetail() =
          std::get<thrift::RouteDatabaseDetail>(std::move(snapshot));
    }
    captured->status() = StreamInitialSnapshotStatus::CAPTURED;
  });
  updateStats(sub.stats, notify, [&](auto& stats) {
    stats.subscriptions() = stats.subscriptions().value() + 1;
    stats.snapshotBytes() = bytes;
    stats.snapshotKeys() = keys;
    stats.snapshotLatencyMs() = latencyMs;
  });
}

template <typename Message>
void
recordMessage(
    StreamSubscriber& sub, const Message& message, const Notify& notify) {
  const auto bytes = serializedSize(message);
  const auto keys = [&] {
    if constexpr (std::is_same_v<Message, thrift::Publication>) {
      return numKeys(message);
    } else {
      return static_cast<int64_t>(
          message.unicastRoutesToUpdate()->size() +
          message.unicastRoutesToDelete()->size() +
          message.mplsRoutesToUpdate()->size() +
          message.mplsRoutesToDelete()->size());
    }
  }();
  updateStats(sub.stats, notify, [&](auto& stats) {
    stats.messagesReceived() = stats.messagesReceived().value() + 1;
    stats.bytesReceived() = stats.bytesReceived().value() + bytes;
    stats.keysReceived() = stats.keysReceived().value() + keys;
  });
}

/*
 * Returns true once the subscriber may read, false when `cancel` is
 * cancelled first.
 */
folly::coro::movable_task<bool>
waitWhileStalled(
    StreamSubscriber& sub,
    folly::CancellationToken cancel,
    const Notify& notify) {
  while (!cancel.isCancellationRequested()) {
    auto [stalled, wake] = sub.control.withRLock([](const auto& control) {
      return std::make_pair(control.stalled, control.wake.getToken());
    });
    setState(
        sub,
        stalled ? StreamSubscriberState::STALLED
                : StreamSubscriberState::STREAMING,
        notify);
    if (!stalled) {
      co_return true;
    }
    co_await sleepFor(
        kIdleWait, folly::cancellation_token_merge(std::move(wake), cancel));
  }
  co_return false;
}

folly::coro::movable_task<void>
waitReadDelay(StreamSubscriber& sub, folly::CancellationToken cancel) {
  auto [delayMs, wake] = sub.control.withRLock([](const auto& control) {
    return std::make_pair(control.readDelayMs, control.wake.getToken());
  });
  if (delayMs > 0) {
    co_await sleepFor(
        std::chrono::milliseconds(delayMs),
        folly::cancellation_token_merge(std::move(wake), std::move(cancel)));
  }
}

template <typename Subscribe, typename Match>
folly::coro::movable_task<StreamEndReason>
readSubscription(
    StreamSubscriber& sub,
    const Notify& notify,
    folly::CancellationToken cancel,
    const folly::CancellationToken& reconnect,
    const std::optional<std::string>& recoveryNode,
    Subscribe subscribe,
    Match match) {
  const auto start = Clock::now();
  auto response = co_await folly::coro::co_awaitTry(
      folly::coro::co_withCancellation(cancel, subscribe()));
  if (response.hasException()) {
    co_return recordEnd(sub, response.exception(), notify);
  }
  if (cancel.isCancellationRequested()) {
    co_return recordEnd(sub, StreamEndReason::CLIENT_CANCEL, "", notify);
  }
  auto stream = std::move(response->stream).toAsyncGenerator();
  recordSnapshot(
      sub,
      std::move(response->response),
      elapsedMs(start),
      cancel,
      reconnect,
      recoveryNode,
      notify);
  while (co_await waitWhileStalled(sub, cancel, notify)) {
    auto message = co_await folly::coro::co_awaitTry(
        folly::coro::co_withCancellation(cancel, stream.next()));
    if (message.hasException()) {
      co_return recordEnd(sub, message.exception(), notify);
    }
    auto& next = message.value();
    if (!next.has_value()) {
      co_return recordEnd(sub, StreamEndReason::COMPLETED, "", notify);
    }
    observeMessage(sub, *next, match);
    recordMessage(sub, *next, notify);
    co_await waitReadDelay(sub, cancel);
  }
  co_return recordEnd(sub, StreamEndReason::CLIENT_CANCEL, "", notify);
}

/*
 * One subscription: subscribe RPC, then stream reads until the stream ends,
 * the subscriber is stopped or a reconnect is requested.
 */
folly::coro::movable_task<StreamEndReason>
subscribeOnce(
    StreamSubscriber& sub,
    OpenrCtrlCppClient& client,
    const Notify& notify,
    folly::CancellationToken reconnect,
    const std::optional<std::string>& recoveryNode) {
  const auto cancel = folly::cancellation_token_merge(
      co_await folly::coro::co_current_cancellation_token, reconnect);
  if (cancel.isCancellationRequested()) {
    co_return recordEnd(sub, StreamEndReason::CLIENT_CANCEL, "", notify);
  }
  apache::thrift::RpcOptions options;
  options.setTimeout(kRpcTimeout);
  options.setChunkBufferSize(sub.control.rlock()->bufferSize);
  switch (sub.kind) {
  case StreamSubscriberKind::KVSTORE:
    co_return co_await readSubscription(
        sub,
        notify,
        cancel,
        reconnect,
        recoveryNode,
        [&] {
          return client.co_subscribeAndGetAreaKvStores(
              options, sub.filter, sub.areas);
        },
        matchPublication);
  case StreamSubscriberKind::FIB:
    co_return co_await readSubscription(
        sub,
        notify,
        cancel,
        reconnect,
        recoveryNode,
        [&] { return client.co_subscribeAndGetFib(options); },
        matchFibDelta<thrift::RouteDatabaseDelta>);
  case StreamSubscriberKind::FIB_DETAIL:
    co_return co_await readSubscription(
        sub,
        notify,
        cancel,
        reconnect,
        recoveryNode,
        [&] { return client.co_subscribeAndGetFibDetail(options); },
        matchFibDelta<thrift::RouteDatabaseDeltaDetail>);
  }
  throw std::invalid_argument("Unknown subscriber kind");
}

void
recordSubscribeAttempt(StreamSubscriber& sub, const Notify& notify) {
  updateStats(sub.stats, notify, [](auto& stats) {
    stats.state() = StreamSubscriberState::CONNECTING;
    stats.subscribeAttempts() = stats.subscribeAttempts().value() + 1;
    if (*stats.subscribeAttempts() > 1) {
      stats.reconnects() = stats.reconnects().value() + 1;
    }
  });
}

folly::coro::movable_task<bool>
waitForOverflowRecovery(
    StreamSubscriber& sub,
    folly::CancellationToken stop,
    folly::CancellationToken reconnect,
    const Notify& notify) {
  {
    auto control = sub.control.wlock();
    if (control->suspended || reconnect != control->reconnect.getToken()) {
      co_return false;
    }
    control->overflowRecovery = {};
    control->overflowRecovery.status() = StreamOverflowRecoveryStatus::READY;
  }
  setState(sub, StreamSubscriberState::AWAITING_RECOVERY, notify);
  const auto cancel = folly::cancellation_token_merge(stop, reconnect);
  while (!cancel.isCancellationRequested()) {
    const auto [pending, wake] = sub.control.withRLock([](const auto& control) {
      return std::pair{
          control.overflowRecovery.status() ==
              StreamOverflowRecoveryStatus::PENDING,
          control.wake.getToken()};
    });
    if (pending) {
      co_return true;
    }
    co_await sleepFor(kIdleWait, folly::cancellation_token_merge(wake, cancel));
  }
  co_return false;
}

void
failOverflowRecovery(
    StreamSubscriber& sub,
    const folly::CancellationToken& reconnect,
    std::string error,
    const Notify& notify) {
  {
    auto control = sub.control.wlock();
    if (reconnect != control->reconnect.getToken() ||
        control->overflowRecovery.status() !=
            StreamOverflowRecoveryStatus::PENDING) {
      return;
    }
    control->overflowRecovery.status() = StreamOverflowRecoveryStatus::FAILED;
    control->overflowRecovery.error() = std::move(error);
    control->suspended = true;
  }
  if (notify) {
    notify();
  }
}

folly::coro::movable_task<void>
runSubscriptions(
    StreamSubscriber& sub,
    const thrift::DutConnection& dut,
    const Notify& notify,
    folly::CancellationToken stop,
    folly::CancellationToken reconnect) {
  const auto cancel = folly::cancellation_token_merge(stop, reconnect);
  if (cancel.isCancellationRequested()) {
    co_return;
  }
  recordSubscribeAttempt(sub, notify);
  auto& connection = *sub.connection;
  auto client = connection.client.lock();
  if (!client) {
    auto connected =
        folly::makeTryWith([&] { return makeClient(connection.evb, dut); });
    if (connected.hasException()) {
      recordEnd(sub, connected.exception(), notify);
      co_return;
    }
    client = std::move(connected.value());
    connection.client = client;
  }

  std::optional<std::string> recoveryNode;
  while (!cancel.isCancellationRequested()) {
    auto result = co_await folly::coro::co_awaitTry(
        subscribeOnce(sub, *client, notify, reconnect, recoveryNode));
    const auto reason = result.hasException()
        ? recordEnd(sub, result.exception(), notify)
        : result.value();
    if (reason == StreamEndReason::CONNECTION &&
        connection.client.lock() == client) {
      connection.client.reset();
    }
    if (recoveryNode) {
      const auto error = sub.stats.withRLock(
          [](const auto& stats) { return std::string(*stats.lastError()); });
      failOverflowRecovery(
          sub,
          reconnect,
          error.empty() ? "Replacement subscription ended before its snapshot"
                        : error,
          notify);
    }
    if (!sub.retainConnectionOnOverflow ||
        reason != StreamEndReason::OVERFLOW ||
        !(co_await waitForOverflowRecovery(sub, stop, reconnect, notify))) {
      co_return;
    }
    apache::thrift::RpcOptions options;
    options.setTimeout(kCountersTimeout);
    auto probe = co_await folly::coro::co_awaitTry(
        folly::coro::co_withCancellation(
            cancel, client->co_getMyNodeName(options)));
    if (probe.hasException()) {
      failOverflowRecovery(
          sub, reconnect, probe.exception().what().toStdString(), notify);
      co_return;
    }
    if (probe.value().empty()) {
      failOverflowRecovery(sub, reconnect, "DUT returned no node name", notify);
      co_return;
    }
    recoveryNode = std::move(probe.value());
    if (!cancel.isCancellationRequested()) {
      recordSubscribeAttempt(sub, notify);
    }
  }
}

folly::coro::movable_task<void>
runSubscriber(
    StreamSubscriber& sub,
    const thrift::DutConnection& dut,
    const Notify& notify) {
  const auto stop = co_await folly::coro::co_current_cancellation_token;
  while (!stop.isCancellationRequested()) {
    const auto [suspended, reconnect] =
        sub.control.withRLock([](const auto& control) {
          return std::pair{control.suspended, control.reconnect.getToken()};
        });
    if (!suspended) {
      co_await runSubscriptions(sub, dut, notify, stop, reconnect);
    }
    /*
     * A reconnect request cancels `reconnect`: it ends the current stream
     * and then skips the wait below.
     */
    const auto resume = folly::cancellation_token_merge(stop, reconnect);
    if (sub.reconnectDelayMs >= 0 && !sub.control.rlock()->suspended) {
      setState(sub, StreamSubscriberState::WAITING, notify);
      co_await sleepFor(
          std::chrono::milliseconds(sub.reconnectDelayMs), resume);
      continue;
    }
    setState(sub, StreamSubscriberState::STOPPED, notify);
    while (!resume.isCancellationRequested()) {
      co_await sleepFor(kIdleWait, resume);
    }
  }
  setState(sub, StreamSubscriberState::STOPPED, notify);
}

void
recordPoll(
    StreamPoller& poller,
    const folly::Try<thrift::Publication>& pub,
    int64_t latencyMs,
    const Notify& notify) {
  updateStats(poller.stats, notify, [&](auto& stats) {
    stats.polls() = stats.polls().value() + 1;
    stats.lastLatencyMs() = latencyMs;
    stats.maxLatencyMs() = std::max(*stats.maxLatencyMs(), latencyMs);
    if (pub.hasException()) {
      stats.errors() = stats.errors().value() + 1;
      stats.lastError() = pub.exception().what().toStdString();
      return;
    }
    stats.lastBytes() = serializedSize(*pub);
    stats.lastKeys() = numKeys(*pub);
  });
}

folly::coro::movable_task<thrift::Publication>
poll(
    StreamPoller& poller,
    const thrift::DutConnection& dut,
    std::unique_ptr<OpenrCtrlCppClient>& client) {
  if (!client) {
    client = makeClient(poller.evb, dut);
  }
  apache::thrift::RpcOptions options;
  options.setTimeout(kRpcTimeout);
  co_return co_await client->co_getKvStoreKeyValsFilteredArea(
      options, poller.filter, poller.area);
}

folly::coro::movable_task<void>
runPoller(
    StreamPoller& poller,
    const thrift::DutConnection& dut,
    const Notify& notify) {
  const auto stop = co_await folly::coro::co_current_cancellation_token;
  std::unique_ptr<OpenrCtrlCppClient> client;
  while (!stop.isCancellationRequested()) {
    const auto start = Clock::now();
    auto pub = co_await folly::coro::co_awaitTry(poll(poller, dut, client));
    if (stop.isCancellationRequested()) {
      break;
    }
    recordPoll(poller, pub, elapsedMs(start), notify);
    if (pub.hasException() &&
        KvStoreStreamClients::classifyEnd(pub.exception()) ==
            StreamEndReason::CONNECTION) {
      client.reset();
    }
    co_await sleepFor(poller.interval, stop);
  }
}

std::unique_ptr<StreamSubscriber>
makeSubscriber(int32_t id, const thrift::StreamSubscriberGroup& group) {
  auto sub = std::make_unique<StreamSubscriber>();
  sub->id = id;
  sub->kind = *group.kind();
  sub->filter.keys() = *group.keyPrefixes();
  sub->filter.originatorIds() = *group.originatorIds();
  if (group.filterOperator().has_value()) {
    sub->filter.oper() = *group.filterOperator();
  }
  sub->filter.ignoreTtl() = *group.ignoreTtl();
  sub->filter.doNotPublishValue() = *group.doNotPublishValue();
  if (group.senderId().has_value()) {
    sub->filter.senderId() = expandSenderId(*group.senderId(), id);
  }
  sub->areas = *group.areas();
  sub->reconnectDelayMs = *group.reconnectDelayMs();
  sub->retainConnectionOnOverflow = *group.retainConnectionOnOverflow();
  sub->control.withWLock([&](auto& control) {
    control.readDelayMs = *group.readDelayMs();
    control.bufferSize = *group.bufferSize();
    control.stalled = *group.stalled();
    if (*group.captureInitialSnapshot()) {
      control.initialSnapshot.emplace();
    }
  });
  sub->stats.withWLock([&](auto& stats) {
    stats.id() = id;
    stats.kind() = sub->kind;
    stats.readDelayMs() = *group.readDelayMs();
    stats.bufferSize() = *group.bufferSize();
    stats.stalled() = *group.stalled();
  });
  return sub;
}

std::unique_ptr<StreamPoller>
makePoller(int32_t id, const thrift::StreamPollerGroup& group) {
  auto poller = std::make_unique<StreamPoller>();
  poller->id = id;
  poller->filter.keys() = *group.keyPrefixes();
  if (group.senderId().has_value()) {
    poller->filter.senderId() = expandSenderId(*group.senderId(), id);
  }
  poller->area = *group.area();
  poller->interval = std::chrono::milliseconds(*group.intervalMs());
  poller->stats.wlock()->id() = id;
  return poller;
}

folly::coro::movable_task<std::map<std::string, int64_t>>
readDutCounters(
    folly::EventBase* evb, thrift::DutConnection dut, std::string regex) {
  auto client = makeClient(evb, dut);
  apache::thrift::RpcOptions options;
  options.setTimeout(kCountersTimeout);
  co_return co_await client->co_getRegexCounters(options, regex);
}

} // namespace

KvStoreStreamClients::KvStoreStreamClients(
    const thrift::StreamClientsConfig& config,
    std::function<void()> onStatsChange)
    : dut_(*config.dut()), onStatsChange_(std::move(onStatsChange)) {
  validateConfig(config);
  std::map<std::string, std::shared_ptr<detail::StreamConnection>> connections;
  for (const auto& group : *config.subscribers()) {
    std::shared_ptr<detail::StreamConnection> connection;
    if (group.connectionGroup()) {
      auto& shared = connections[*group.connectionGroup()];
      if (!shared) {
        shared = std::make_shared<detail::StreamConnection>();
      }
      connection = shared;
    }
    for (int32_t i = 0; i < *group.count(); ++i) {
      auto sub =
          makeSubscriber(static_cast<int32_t>(subscribers_.size()), group);
      sub->connection = connection
          ? connection
          : std::make_shared<detail::StreamConnection>();
      subscribers_.push_back(std::move(sub));
    }
  }
  for (const auto& group : *config.pollers()) {
    for (int32_t i = 0; i < *group.count(); ++i) {
      pollers_.push_back(
          makePoller(static_cast<int32_t>(pollers_.size()), group));
    }
  }

  const auto numClients = subscribers_.size() + pollers_.size();
  ioExecutor_ = std::make_unique<folly::IOThreadPoolExecutor>(
      std::clamp<size_t>(numClients, 1, kMaxIoThreads));
  for (auto& sub : subscribers_) {
    auto& evb = sub->connection->evb;
    auto evbKeepAlive = evb ? folly::getKeepAliveToken(evb)
                            : ioExecutor_->getEventBaseKeepAlive();
    evb = evbKeepAlive.get();
    scope_.add(
        folly::coro::co_withExecutor(
            std::move(evbKeepAlive),
            runSubscriber(*sub, dut_, onStatsChange_)));
  }
  for (auto& poller : pollers_) {
    auto evbKeepAlive = ioExecutor_->getEventBaseKeepAlive();
    poller->evb = evbKeepAlive.get();
    scope_.add(
        folly::coro::co_withExecutor(
            std::move(evbKeepAlive), runPoller(*poller, dut_, onStatsChange_)));
  }
  XLOGF(
      INFO,
      "[STREAM-CLIENT] Started {} subscribers and {} pollers against {}:{}",
      subscribers_.size(),
      pollers_.size(),
      *dut_.host(),
      *dut_.port());
}

KvStoreStreamClients::~KvStoreStreamClients() {
  /*
   * Synchronous adapter: the scale test server handler and its Session are
   * synchronous. The clients finish on their IO threads, which close their
   * connections there.
   */
  folly::coro::blockingWait(scope_.cancelAndJoinAsync());
  XLOG(INFO, "[STREAM-CLIENT] Stopped all clients");
}

void
KvStoreStreamClients::change(const thrift::StreamSubscriberChange& change) {
  if (change.readDelayMs().has_value()) {
    requireNonNegative(*change.readDelayMs(), "readDelayMs");
  }
  if (change.bufferSize().has_value()) {
    requireNonNegative(*change.bufferSize(), "bufferSize");
  }
  if (*change.cancel() + *change.reconnect() +
          *change.recoverOnSameConnection() >
      1) {
    throw std::invalid_argument(
        "Choose one of cancel, reconnect, and recoverOnSameConnection");
  }
  if ((*change.cancel() || *change.recoverOnSameConnection()) &&
      change.ids()->size() != 1) {
    throw std::invalid_argument(
        "Cancel and recovery require one explicit subscriber id");
  }
  std::vector<StreamSubscriber*> targets;
  for (const auto id : *change.ids()) {
    if (id < 0 || static_cast<size_t>(id) >= subscribers_.size()) {
      throw std::invalid_argument(fmt::format("Unknown subscriber id {}", id));
    }
    targets.push_back(subscribers_.at(id).get());
  }
  if (targets.empty()) {
    for (auto& sub : subscribers_) {
      targets.push_back(sub.get());
    }
  }

  for (auto* sub : targets) {
    std::vector<folly::CancellationSource> cancelled;
    sub->control.withWLock([&](auto& control) {
      if (*change.recoverOnSameConnection()) {
        if (control.overflowRecovery.status() !=
            StreamOverflowRecoveryStatus::READY) {
          throw std::invalid_argument(
              "Subscriber is not awaiting overflow recovery");
        }
        control.overflowRecovery.status() =
            StreamOverflowRecoveryStatus::PENDING;
      }
      control.readDelayMs = change.readDelayMs().value_or(control.readDelayMs);
      control.bufferSize = change.bufferSize().value_or(control.bufferSize);
      control.stalled = change.stalled().value_or(control.stalled);
      cancelled.push_back(std::exchange(control.wake, {}));
      if (*change.reconnect() || *change.cancel()) {
        control.suspended = *change.cancel();
        if (control.overflowRecovery.status() ==
                StreamOverflowRecoveryStatus::READY ||
            control.overflowRecovery.status() ==
                StreamOverflowRecoveryStatus::PENDING) {
          control.overflowRecovery.status() =
              StreamOverflowRecoveryStatus::FAILED;
          control.overflowRecovery.error() =
              "Recovery interrupted by subscriber change";
        }
        invalidateStream(*sub, control);
        cancelled.push_back(std::exchange(control.reconnect, {}));
      } else if (control.stalled || control.readDelayMs > 0) {
        // The original key matcher requires an uninterrupted live reader.
        const auto isSingleEvent = control.observation &&
            std::holds_alternative<thrift::StreamExpectation>(
                                       control.observation->spec);
        if (isSingleEvent) {
          finishObservation(
              *sub, control, StreamExpectationStatus::INTERRUPTED);
        }
      }
      sub->stats.withWLock([&](auto& stats) {
        stats.readDelayMs() = control.readDelayMs;
        stats.bufferSize() = control.bufferSize;
        stats.stalled() = control.stalled;
      });
    });
    for (auto& source : cancelled) {
      source.requestCancellation();
    }
  }
}

detail::StreamSubscriber&
KvStoreStreamClients::getSubscriber(int32_t subscriberId) const {
  if (subscriberId < 0 ||
      static_cast<size_t>(subscriberId) >= subscribers_.size()) {
    throw std::invalid_argument(
        fmt::format("Unknown subscriber id {}", subscriberId));
  }
  return *subscribers_.at(subscriberId);
}

int64_t
KvStoreStreamClients::armExpectation(const thrift::StreamExpectation& spec) {
  auto& sub = getSubscriber(*spec.subscriberId());
  if (sub.kind != StreamSubscriberKind::KVSTORE) {
    throw std::invalid_argument("Expected a KvStore subscriber");
  }
  if (spec.area()->empty() || spec.key()->empty()) {
    throw std::invalid_argument("Expect an exact, nonempty area and key");
  }
  validateObservationTimeout(*spec.timeoutMs());
  if (*spec.kind() != StreamEventKind::UPDATE &&
      *spec.kind() != StreamEventKind::EXPIRY) {
    throw std::invalid_argument("Unknown stream event kind");
  }
  if (*spec.kind() == StreamEventKind::EXPIRY &&
      (spec.version() || spec.originatorId() || spec.value() ||
       spec.hasValue() || spec.ttlVersion())) {
    throw std::invalid_argument("An expiry carries only the key");
  }
  validateValueMatch(spec);
  auto control = sub.control.wlock();
  if (!control->live || control->stalled || control->readDelayMs != 0) {
    throw std::invalid_argument(
        "Subscriber must be streaming without a stall or read delay");
  }
  validateObservationArea(sub, *control, *spec.area());
  if (*spec.kind() == StreamEventKind::UPDATE) {
    validateValueFilter(sub, spec, *spec.absent());
  }
  if (*spec.absent() &&
      (!control->snapshotAreas.contains(*spec.area()) ||
       !sub.filter.keys()->empty() || !sub.filter.originatorIds()->empty())) {
    throw std::invalid_argument(
        "An absence check requires an area in the snapshot and no key or "
        "originator filter");
  }
  return beginObservation(sub, *control, spec, *spec.timeoutMs());
}

int64_t
KvStoreStreamClients::armSequenceExpectation(
    const thrift::StreamSequenceExpectation& spec) {
  auto& sub = getSubscriber(*spec.subscriberId());
  if (sub.kind != StreamSubscriberKind::KVSTORE) {
    throw std::invalid_argument("Expected a KvStore subscriber");
  }
  validateObservationTimeout(*spec.timeoutMs());
  const auto& publications = *spec.publications();
  if (publications.empty() || publications.size() > kMaxExpectedPublications) {
    throw std::invalid_argument(
        "An ordered expectation needs 1..128 publications");
  }
  apache::thrift::CompactProtocolWriter writer;
  if (spec.serializedSizeZC(&writer) > kMaxSequenceExpectationBytes) {
    throw std::invalid_argument("An ordered expectation must fit in 1 MiB");
  }
  for (const auto& pub : publications) {
    if (pub.area()->empty() || pub.keyVals()->contains("") ||
        pub.expiredKeys()->contains("")) {
      throw std::invalid_argument("Expect nonempty areas and keys");
    }
    for (const auto& [key, value] : *pub.keyVals()) {
      validateValueMatch(value);
      validateValueFilter(sub, value, /*absent=*/false);
    }
  }
  auto control = sub.control.wlock();
  if (!control->live) {
    throw std::invalid_argument("Subscriber has no live subscription");
  }
  for (const auto& pub : publications) {
    validateObservationArea(sub, *control, *pub.area());
  }
  return beginObservation(sub, *control, spec, *spec.timeoutMs());
}

int64_t
KvStoreStreamClients::armFibSequenceExpectation(
    const thrift::FibStreamSequenceExpectation& spec) {
  auto& sub = getSubscriber(*spec.subscriberId());
  if (sub.kind == StreamSubscriberKind::KVSTORE) {
    throw std::invalid_argument("Expected a FIB subscriber");
  }
  validateObservationTimeout(*spec.timeoutMs());
  const auto& deltas = *spec.deltas();
  if (deltas.empty() || deltas.size() > kMaxExpectedPublications) {
    throw std::invalid_argument("An ordered expectation needs 1..128 deltas");
  }
  if (serializedSize(spec) > kMaxSequenceExpectationBytes) {
    throw std::invalid_argument("An ordered expectation must fit in 1 MiB");
  }
  const auto type = sub.kind == StreamSubscriberKind::FIB
      ? thrift::FibStreamDelta::Type::fib
      : thrift::FibStreamDelta::Type::fibDetail;
  if (!std::ranges::all_of(deltas, [type](const auto& item) {
        return item.getType() == type;
      })) {
    throw std::invalid_argument("Delta type does not match subscriber kind");
  }
  auto control = sub.control.wlock();
  if (!control->live) {
    throw std::invalid_argument("Subscriber has no live subscription");
  }
  return beginObservation(sub, *control, spec, *spec.timeoutMs());
}

thrift::StreamExpectationStatus
KvStoreStreamClients::getExpectationStatus(int32_t subscriberId, int64_t id) {
  auto& sub = getSubscriber(subscriberId);
  auto control = sub.control.wlock();
  if (!control->observation || control->observation->id != id) {
    throw std::invalid_argument("Unknown or replaced stream expectation id");
  }
  expireObservation(sub, *control);
  return control->observation->status;
}

thrift::StreamClientsStats
KvStoreStreamClients::getStats() const {
  thrift::StreamClientsStats out;
  out.running() = true;
  for (const auto& sub : subscribers_) {
    out.subscribers()->push_back(sub->stats.copy());
  }
  for (const auto& poller : pollers_) {
    out.pollers()->push_back(poller->stats.copy());
  }
  return out;
}

thrift::StreamInitialSnapshot
KvStoreStreamClients::getInitialSnapshot(int32_t subscriberId) const {
  auto control = getSubscriber(subscriberId).control.rlock();
  if (!control->initialSnapshot) {
    throw std::invalid_argument("Subscriber has no initial snapshot capture");
  }
  return *control->initialSnapshot;
}

thrift::StreamOverflowRecovery
KvStoreStreamClients::getOverflowRecovery(int32_t subscriberId) const {
  auto& sub = getSubscriber(subscriberId);
  if (!sub.retainConnectionOnOverflow) {
    throw std::invalid_argument("Subscriber has no overflow recovery enabled");
  }
  return sub.control.rlock()->overflowRecovery;
}

folly::Try<std::map<std::string, int64_t>>
KvStoreStreamClients::getDutCounters(const std::string& regex) {
  auto evbKeepAlive = ioExecutor_->getEventBaseKeepAlive();
  auto* evb = evbKeepAlive.get();
  // Synchronous adapter, as the destructor.
  return folly::makeTryWith([&] {
    return folly::coro::blockingWait(
        folly::coro::co_withExecutor(
            std::move(evbKeepAlive), readDutCounters(evb, dut_, regex)));
  });
}

thrift::StreamEndReason
KvStoreStreamClients::classifyEnd(const folly::exception_wrapper& ew) {
  using apache::thrift::TApplicationException;
  if (ew.is_compatible_with<folly::OperationCancelled>()) {
    return StreamEndReason::CLIENT_CANCEL;
  }
  if (ew.is_compatible_with<apache::thrift::transport::TTransportException>() ||
      ew.is_compatible_with<std::system_error>()) {
    return StreamEndReason::CONNECTION;
  }
  if (const auto* ex = ew.get_exception<TApplicationException>()) {
    switch (ex->getType()) {
    case TApplicationException::LOADSHEDDING:
      return StreamEndReason::LOADSHEDDING;
    case TApplicationException::INTERRUPTION:
      return StreamEndReason::CONNECTION;
    default:
      break;
    }
  }
  const auto what = ew.what().toStdString();
  for (const auto& [text, reason] : kEndMessages) {
    if (what.find(text) != std::string::npos) {
      return reason;
    }
  }
  return StreamEndReason::OTHER;
}

} // namespace openr
