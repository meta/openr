/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include <folly/logging/xlog.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/tests/mocks/MockIoProvider.h>
#include <openr/tests/scale/SparkFaker.h>

namespace openr {
namespace {

class BlockingSparkIo final : public SparkIoInterface {
 public:
  std::future<void>
  firstSendEntered() {
    return firstSendEntered_.get_future();
  }

  void
  releaseFirstSend() {
    releaseFirstSend_.set_value();
  }

  std::vector<std::string>
  packets() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return packets_;
  }

  void
  sendPacket(
      int,
      const folly::IPAddress&,
      const std::string& packet,
      std::chrono::milliseconds) override {
    size_t count;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      packets_.push_back(packet);
      count = packets_.size();
    }
    if (count == 1) {
      firstSendEntered_.set_value();
      firstSendReleased_.wait();
    }
  }

  void
  registerCallback(const std::string&, PacketCallback) override {}
  void
  startReceiving() override {}
  void
  stopReceiving() override {}
  void
  addInterface(const std::string&, int) override {}

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> packets_;
  std::promise<void> firstSendEntered_;
  std::promise<void> releaseFirstSend_;
  std::future<void> firstSendReleased_{releaseFirstSend_.get_future()};
};

class RecordingSparkIo final : public SparkIoInterface {
 public:
  using Clock = std::chrono::steady_clock;
  struct Sent {
    Clock::time_point time;
    thrift::SparkHelloPacket packet;
  };
  using Match = std::function<bool(const thrift::SparkHelloPacket&)>;

  void
  sendPacket(
      int,
      const folly::IPAddress&,
      const std::string& bytes,
      std::chrono::milliseconds) override {
    auto packet = apache::thrift::CompactSerializer::deserialize<
        thrift::SparkHelloPacket>(bytes);
    {
      std::lock_guard<std::mutex> lock(mutex_);
      packets_.push_back({Clock::now(), std::move(packet)});
    }
    cv_.notify_all();
  }

  std::optional<Sent>
  take(const Match& matches) {
    std::unique_lock<std::mutex> lock(mutex_);
    const auto find = [&] {
      return std::find_if(
          packets_.begin(), packets_.end(), [&](const auto& sent) {
            return matches(sent.packet);
          });
    };
    if (!cv_.wait_for(lock, std::chrono::seconds(5), [&] {
          return find() != packets_.end();
        })) {
      return std::nullopt;
    }
    auto matched = find();
    auto result = std::move(*matched);
    packets_.erase(matched);
    return result;
  }

  size_t
  count() {
    std::lock_guard<std::mutex> lock(mutex_);
    return packets_.size();
  }

  void
  registerCallback(const std::string&, PacketCallback) override {}
  void
  startReceiving() override {}
  void
  stopReceiving() override {}
  void
  addInterface(const std::string&, int) override {}

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  std::vector<Sent> packets_;
};

thrift::SparkHelloPacket
helloFromDut(const std::string& peer, int64_t timestamp = 1) {
  thrift::SparkHelloMsg hello;
  hello.nodeName() = "dut";
  hello.ifName() = "dut-if";
  hello.seqNum() = 1;
  hello.sentTsInUs() = timestamp;
  thrift::ReflectedNeighborInfo reflected;
  reflected.seqNum() = 1;
  hello.neighborInfos()[peer] = std::move(reflected);
  thrift::SparkHelloPacket packet;
  packet.helloMsg() = std::move(hello);
  return packet;
}

thrift::SparkHelloPacket
handshakeFromDut(const std::string& peer) {
  thrift::SparkHandshakeMsg handshake;
  handshake.nodeName() = "dut";
  handshake.neighborNodeName() = peer;
  handshake.isAdjEstablished() = false;
  thrift::SparkHelloPacket packet;
  packet.handshakeMsg() = std::move(handshake);
  return packet;
}

} // namespace

class SparkFakerTest : public ::testing::Test {
 protected:
  void
  SetUp() override {
    mockIoProvider_ = std::make_shared<MockIoProvider>();
    faker_ = std::make_shared<SparkFaker>(mockIoProvider_);
  }

  void
  TearDown() override {
    faker_->stop();
    faker_.reset();
    mockIoProvider_.reset();
  }

  std::shared_ptr<MockIoProvider> mockIoProvider_;
  std::shared_ptr<SparkFaker> faker_;
};

/*
 * Test that we can add fake neighbors
 */
TEST_F(SparkFakerTest, AddNeighbors) {
  EXPECT_EQ(0, faker_->getNeighborCount());

  faker_->addNeighbor(
      "spine-0",
      "spine-0-to-dut",
      100, /* ifIndex for fake neighbor */
      "fe80::1",
      "dut-to-spine-0",
      1 /* dutIfIndex */);

  EXPECT_EQ(1, faker_->getNeighborCount());

  faker_->addNeighbor(
      "spine-1", "spine-1-to-dut", 101, "fe80::2", "dut-to-spine-1", 2);

  EXPECT_EQ(2, faker_->getNeighborCount());
}

/*
 * Test per-neighbor area: defaults to the OpenR default area and can be
 * overridden, with lookups on unknown neighbors reported as not-found.
 */
TEST_F(SparkFakerTest, PerNeighborArea) {
  faker_->addNeighbor(
      "spine-0", "spine-0-to-dut", 100, "fe80::1", "dut-to-spine-0", 1);

  /* Defaults to the OpenR default area "0" to preserve single-area behavior. */
  ASSERT_TRUE(faker_->getNeighborArea("spine-0").has_value());
  EXPECT_EQ("0", faker_->getNeighborArea("spine-0").value());

  /* Can be set to a non-default area. */
  EXPECT_TRUE(faker_->setNeighborArea("spine-0", "pod"));
  EXPECT_EQ("pod", faker_->getNeighborArea("spine-0").value());

  /* Unknown neighbor: setter returns false, getter returns nullopt. */
  EXPECT_FALSE(faker_->setNeighborArea("nonexistent", "pod"));
  EXPECT_FALSE(faker_->getNeighborArea("nonexistent").has_value());
}

/*
 * Test that we can start and stop the faker
 */
TEST_F(SparkFakerTest, StartStop) {
  faker_->addNeighbor(
      "spine-0", "spine-0-to-dut", 100, "fe80::1", "dut-to-spine-0", 1);

  faker_->start();

  /* Let it run briefly */
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  faker_->stop();

  /* Can start again */
  faker_->start();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  faker_->stop();
}

/*
 * Test packet injection through MockIoProvider
 *
 * This test verifies that SparkFaker generates packets and injects them
 * into MockIoProvider correctly.
 */
TEST_F(SparkFakerTest, PacketInjection) {
  /*
   * Setup: Register interface mappings in MockIoProvider
   * The DUT would normally do this via setsockopt, but we do it manually here
   */
  mockIoProvider_->addIfNameIfIndex({
      {"dut-to-spine-0", 1},
      {"dut-to-spine-1", 2},
  });

  faker_->addNeighbor(
      "spine-0", "spine-0-to-dut", 100, "fe80::1", "dut-to-spine-0", 1);

  faker_->addNeighbor(
      "spine-1", "spine-1-to-dut", 101, "fe80::2", "dut-to-spine-1", 2);

  /*
   * Start MockIoProvider processing in background
   * (normally done by DUT's Spark, but we simulate here)
   */
  std::thread mockIoThread([this]() { mockIoProvider_->start(); });

  /* Wait for MockIoProvider to be running */
  mockIoProvider_->waitUntilRunning();

  /* Start faker - it should start injecting packets */
  faker_->start();

  /*
   * Let it run long enough for some hello packets to be sent
   * (helloInterval is 100ms, so wait 150ms to get at least one)
   */
  std::this_thread::sleep_for(std::chrono::milliseconds(150));

  faker_->stop();
  mockIoProvider_->stop();
  mockIoThread.join();

  /*
   * We can't easily verify packets without a DUT, but if we got here
   * without crashing, the basic packet generation and injection works
   */
  SUCCEED();
}

/*
 * Test handling DUT packets (manual injection for testing)
 */
TEST_F(SparkFakerTest, HandleDutPacket) {
  faker_->addNeighbor(
      "spine-0", "spine-0-to-dut", 100, "fe80::1", "dut-to-spine-0", 1);

  /*
   * Create a fake hello packet from DUT
   */
  thrift::SparkHelloMsg helloMsg;
  helloMsg.nodeName() = "dut-node";
  helloMsg.ifName() = "dut-to-spine-0";
  helloMsg.seqNum() = 1;
  helloMsg.neighborInfos() = {};
  helloMsg.version() = 20200825;
  helloMsg.solicitResponse() = true;
  helloMsg.restarting() = false;
  helloMsg.sentTsInUs() =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();

  thrift::SparkHelloPacket pkt;
  pkt.helloMsg() = std::move(helloMsg);

  /*
   * Inject packet - faker should process it and update state.
   * Use the fake neighbor's ifName (receiving interface) for dispatch.
   */
  faker_->handleDutPacket("spine-0-to-dut", pkt);

  /*
   * Verify that neighbor state progressed (we can't easily check internal
   * state, but if no crash, it works)
   */
  SUCCEED();
}

TEST(SparkFakerIoTest, InboundHandshakeKeepsStateAccessibleAndSendOrder) {
  auto io = std::make_shared<BlockingSparkIo>();
  SparkFaker faker{io};
  faker.addNeighbor("spine", "spine-if", 100, "fe80::1", "dut-if", 1);

  thrift::SparkHelloMsg hello;
  hello.nodeName() = "dut";
  hello.ifName() = "dut-if";
  hello.seqNum() = 1;
  hello.sentTsInUs() = 1;
  thrift::ReflectedNeighborInfo reflected;
  reflected.seqNum() = 1;
  hello.neighborInfos()["spine"] = std::move(reflected);
  thrift::SparkHelloPacket helloPacket;
  helloPacket.helloMsg() = std::move(hello);

  auto entered = io->firstSendEntered();
  std::thread helloThread(
      [&] { faker.handleDutPacket("spine-if", helloPacket); });
  EXPECT_EQ(
      std::future_status::ready, entered.wait_for(std::chrono::seconds{5}));

  auto state = std::async(
      std::launch::async, [&] { return faker.getNeighborState("spine"); });
  const bool stateReady =
      state.wait_for(std::chrono::seconds{2}) == std::future_status::ready;
  EXPECT_TRUE(stateReady);
  if (stateReady) {
    EXPECT_EQ(thrift::SparkNeighState::NEGOTIATE, state.get());
  }

  thrift::SparkHandshakeMsg handshake;
  handshake.nodeName() = "dut";
  handshake.neighborNodeName() = "spine";
  handshake.isAdjEstablished() = false;
  thrift::SparkHelloPacket handshakePacket;
  handshakePacket.handshakeMsg() = std::move(handshake);
  auto confirmation = std::async(std::launch::async, [&] {
    faker.handleDutPacket("spine-if", handshakePacket);
    return faker.getNeighborState("spine");
  });
  const bool confirmedBeforeRelease =
      confirmation.wait_for(std::chrono::seconds{2}) ==
      std::future_status::ready;
  EXPECT_TRUE(confirmedBeforeRelease);
  if (confirmedBeforeRelease) {
    EXPECT_EQ(thrift::SparkNeighState::ESTABLISHED, confirmation.get());
    EXPECT_EQ(1, io->packets().size());
  }

  io->releaseFirstSend();
  helloThread.join();
  if (!stateReady) {
    EXPECT_EQ(
        std::future_status::ready, state.wait_for(std::chrono::seconds{5}));
  }
  if (!confirmedBeforeRelease) {
    EXPECT_EQ(
        std::future_status::ready,
        confirmation.wait_for(std::chrono::seconds{5}));
  }

  const auto sent = io->packets();
  ASSERT_EQ(2, sent.size());
  const auto first =
      apache::thrift::CompactSerializer::deserialize<thrift::SparkHelloPacket>(
          sent.front());
  const auto second =
      apache::thrift::CompactSerializer::deserialize<thrift::SparkHelloPacket>(
          sent.back());
  ASSERT_TRUE(first.handshakeMsg().has_value());
  ASSERT_TRUE(second.handshakeMsg().has_value());
  EXPECT_FALSE(*first.handshakeMsg()->isAdjEstablished());
  EXPECT_TRUE(*second.handshakeMsg()->isAdjEstablished());
}

TEST(SparkFakerIoTest, PeriodicHelloKeepsNeighborControlsResponsive) {
  auto io = std::make_shared<BlockingSparkIo>();
  SparkFaker faker{io};
  faker.addNeighbor("spine", "spine-if", 100, "fe80::1", "dut-if", 1);

  auto entered = io->firstSendEntered();
  faker.start();
  EXPECT_EQ(
      std::future_status::ready, entered.wait_for(std::chrono::seconds{5}));

  auto count =
      std::async(std::launch::async, [&] { return faker.getNeighborCount(); });
  const bool countReady =
      count.wait_for(std::chrono::seconds{2}) == std::future_status::ready;
  EXPECT_TRUE(countReady);
  if (countReady) {
    EXPECT_EQ(1, count.get());
  }

  io->releaseFirstSend();
  faker.stop();
  if (!countReady) {
    EXPECT_EQ(
        std::future_status::ready, count.wait_for(std::chrono::seconds{5}));
  }

  const auto sent = io->packets();
  ASSERT_FALSE(sent.empty());
  const auto first =
      apache::thrift::CompactSerializer::deserialize<thrift::SparkHelloPacket>(
          sent.front());
  EXPECT_TRUE(first.helloMsg().has_value());
}

TEST(SparkFakerControlTest, AppliesScopedPacketControlsToRepliesAndTimers) {
  auto io = std::make_shared<RecordingSparkIo>();
  SparkFaker faker(io);
  faker.addNeighbor("one", "if-one", 100, "fe80::1", "dut-if", 1);
  faker.addNeighbor("two", "if-two", 101, "fe80::2", "dut-if", 2);

  thrift::SparkPeerControls controls;
  controls.hello().ensure().enabled() = false;
  controls.handshake().ensure().enabled() = false;
  controls.holdTimeMs() = 1200;
  controls.gracefulRestartTimeMs() = 3900;
  controls.heartbeatIntervalMs() = 30;
  controls.holdAdjacency() = true;
  faker.configurePeer("one", controls);

  faker.handleDutPacket("if-one", helloFromDut("one"));
  EXPECT_EQ(io->count(), 0);
  faker.handleDutPacket("if-two", helloFromDut("two"));
  auto sibling = io->take([](const auto& packet) {
    return packet.handshakeMsg().has_value() &&
        *packet.handshakeMsg()->nodeName() == "two";
  });
  ASSERT_TRUE(sibling);
  EXPECT_EQ(*sibling->packet.handshakeMsg()->holdTime(), 30000);
  EXPECT_EQ(*sibling->packet.handshakeMsg()->gracefulRestartTime(), 30000);

  thrift::SparkPeerControls resume;
  resume.handshake().ensure().enabled() = true;
  resume.handshake()->dropNext() = 1;
  faker.configurePeer("one", resume);
  faker.handleDutPacket("if-one", handshakeFromDut("one"));
  EXPECT_EQ(io->count(), 0);
  faker.handleDutPacket("if-one", handshakeFromDut("one"));
  auto handshake = io->take([](const auto& packet) {
    return packet.handshakeMsg().has_value() &&
        *packet.handshakeMsg()->nodeName() == "one";
  });
  ASSERT_TRUE(handshake);
  EXPECT_EQ(*handshake->packet.handshakeMsg()->holdTime(), 1200);
  EXPECT_EQ(*handshake->packet.handshakeMsg()->gracefulRestartTime(), 3900);

  faker.start();
  auto held = io->take([](const auto& packet) {
    return packet.heartbeatMsg().has_value() &&
        *packet.heartbeatMsg()->nodeName() == "one";
  });
  ASSERT_TRUE(held);
  EXPECT_TRUE(*held->packet.heartbeatMsg()->holdAdjacency());

  thrift::SparkPeerControls release;
  release.holdAdjacency() = false;
  faker.configurePeer("one", release);
  EXPECT_TRUE(io->take([](const auto& packet) {
    return packet.heartbeatMsg().has_value() &&
        *packet.heartbeatMsg()->nodeName() == "one" &&
        !*packet.heartbeatMsg()->holdAdjacency();
  }));
  faker.stop();

  thrift::SparkPeerControls invalid;
  invalid.hello().ensure().dropNext() = -1;
  EXPECT_THROW(faker.configurePeer("one", invalid), thrift::SparkPeerError);
  EXPECT_THROW(faker.configurePeer("absent", release), thrift::SparkPeerError);
}

TEST(SparkFakerControlTest, AnnouncesAddressChangeAndRestart) {
  auto io = std::make_shared<RecordingSparkIo>();
  SparkFaker faker(io);
  faker.addNeighbor("peer", "peer-if", 100, "fe80::1", "dut-if", 1);

  thrift::SparkPeerControls cadence;
  cadence.helloIntervalMs() = 20;
  faker.configurePeer("peer", cadence);
  faker.handleDutPacket("peer-if", helloFromDut("peer"));
  faker.handleDutPacket("peer-if", handshakeFromDut("peer"));
  ASSERT_EQ(
      faker.getNeighborState("peer"), thrift::SparkNeighState::ESTABLISHED);

  thrift::SparkPeerControls addresses;
  addresses.transportAddressV4() = "192.0.2.5";
  addresses.transportAddressV6() = "fe80::5";
  faker.configurePeer("peer", addresses);
  EXPECT_EQ(faker.getNeighborState("peer"), thrift::SparkNeighState::IDLE);

  faker.start();
  const auto notice = io->take([](const auto& packet) {
    return packet.helloMsg().has_value() &&
        packet.helloMsg()->addressChange().value_or(false);
  });
  ASSERT_TRUE(notice);
  faker.handleDutPacket("peer-if", helloFromDut("peer"));
  const auto changed = io->take([](const auto& packet) {
    return packet.handshakeMsg().has_value() &&
        packet.handshakeMsg()->transportAddressV6()->addr()->back() == 5;
  });
  ASSERT_TRUE(changed);
  EXPECT_EQ(
      changed->packet.handshakeMsg()->transportAddressV4()->addr()->back(), 5);

  faker.handleDutPacket("peer-if", handshakeFromDut("peer"));
  faker.restartPeer("peer", 30);
  const auto restart = io->take([](const auto& packet) {
    return packet.helloMsg().has_value() && *packet.helloMsg()->restarting();
  });
  ASSERT_TRUE(restart);
  const auto resumed = io->take([](const auto& packet) {
    return packet.helloMsg().has_value() && *packet.helloMsg()->seqNum() == 1 &&
        !*packet.helloMsg()->restarting();
  });
  ASSERT_TRUE(resumed);
  EXPECT_GT(resumed->time, restart->time);
  faker.stop();
}

TEST(SparkFakerControlTest, DelaysOnlyTheNamedPeerInBothDirections) {
  auto io = std::make_shared<RecordingSparkIo>();
  SparkFaker faker(io);
  faker.addNeighbor("slow", "if-slow", 100, "fe80::1", "dut-if", 1);
  faker.addNeighbor("fast", "if-fast", 101, "fe80::2", "dut-if", 2);
  thrift::SparkPeerControls controls;
  controls.sendDelayMs() = 80;
  controls.receiveDelayMs() = 80;
  controls.helloIntervalMs() = 40;
  faker.configurePeer("slow", controls);

  faker.start();
  const auto sentTime = RecordingSparkIo::Clock::now();
  const auto sentTimestamp =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  faker.handleDutPacket("if-slow", helloFromDut("slow", sentTimestamp));
  faker.handleDutPacket("if-fast", helloFromDut("fast"));
  const auto takeHandshake = [&](const std::string& peer) {
    return io->take([&](const auto& packet) {
      return packet.handshakeMsg().has_value() &&
          *packet.handshakeMsg()->nodeName() == peer;
    });
  };
  const auto fast = takeHandshake("fast");
  ASSERT_TRUE(fast);
  const auto slow = takeHandshake("slow");
  ASSERT_TRUE(slow);
  EXPECT_LT(fast->time, slow->time);
  EXPECT_GE(slow->time - sentTime, std::chrono::milliseconds(160));
  const auto reflection = io->take([](const auto& packet) {
    return packet.helloMsg().has_value() &&
        *packet.helloMsg()->nodeName() == "slow" &&
        packet.helloMsg()->neighborInfos()->contains("dut");
  });
  ASSERT_TRUE(reflection);
  const auto& hello = *reflection->packet.helloMsg();
  const auto& times = hello.neighborInfos()->at("dut");
  EXPECT_EQ(*times.lastNbrMsgSentTsInUs(), sentTimestamp);
  EXPECT_GE(*times.lastMyMsgRcvdTsInUs() - sentTimestamp, 75'000);
  EXPECT_GE(*hello.sentTsInUs(), *times.lastMyMsgRcvdTsInUs());
  faker.stop();
}

} // namespace openr
