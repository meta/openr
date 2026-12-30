/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <compare>
#include <cstdint>
#include <filesystem>
#include <iterator>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include <fb303/ServiceData.h>
#include <folly/Function.h>
#include <folly/logging/xlog.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Constants.h>
#include <openr/if/gen-cpp2/Types_types.h>

extern "C" int LLVMFuzzerTestOneInput(uint8_t* Data, size_t Size);
extern "C" __attribute__((__weak__)) int LionheadFuzzerCustomInitialize(
    int* argc, char*** argv);

namespace {

/*
 * AFL++ initializes the harness, forks it, and then sends the inputs to the
 * child process. Here `inputs` stands for the child.
 */
void
expectToWorkAfterFork(folly::FunctionRef<void()> inputs) {
  if (LionheadFuzzerCustomInitialize) {
    LionheadFuzzerCustomInitialize(nullptr, nullptr);
  }

  const pid_t child = fork();
  if (child == -1) {
    FAIL() << "fork failed";
  }
  if (child == 0) {
    // An input that waits for a thread of the parent would never return
    alarm(60);
    inputs();
    _exit(0);
  }

  int status = -1;
  ASSERT_EQ(child, waitpid(child, &status, 0));
  EXPECT_EQ(0, status);
}

void
sendInput(std::string input) {
  auto* data = reinterpret_cast<uint8_t*>(input.data());
  XCHECK_EQ(
      0, LLVMFuzzerTestOneInput(input.empty() ? nullptr : data, input.size()));
}

// Zero, if Spark has not set it in this process so far
int64_t
getCounter(const std::string& name) {
  const auto counters = facebook::fb303::fbData->getCounters();
  const auto counter = counters.find(name);
  return counter == counters.end() ? 0 : counter->second;
}

int64_t
getCount(const std::string& name) {
  return getCounter(name + ".sum");
}

size_t
countEntries(const std::string& directory) {
  const std::filesystem::directory_iterator entries(directory);
  return std::distance(entries, std::filesystem::directory_iterator{});
}

// A real message of a neighbor. Spark ignores it if the version is too old.
std::string
createHello(openr::thrift::OpenrVersion version) {
  openr::thrift::SparkHelloMsg hello;
  hello.nodeName() = "node-2";
  hello.ifName() = "iface2";
  hello.version() = version;
  openr::thrift::SparkHelloPacket packet;
  packet.helloMsg() = std::move(hello);
  return apache::thrift::CompactSerializer::serialize<std::string>(packet);
}

} // namespace

TEST(OpenRSparkFuzzerTest, HandlesInputAfterFork) {
  expectToWorkAfterFork([] { sendInput("\n"); });
}

TEST(OpenRSparkFuzzerTest, HandlesInputAfterEveryFork) {
  for (int i = 0; i < 3; ++i) {
    expectToWorkAfterFork([] {
      sendInput("\n");
      XCHECK_EQ(1, getCount("spark.packet_recv"));
    });
  }
}

/*
 * An input that gets lost on the way does no harm. So the fuzzer would look
 * healthy and test nothing.
 */
TEST(OpenRSparkFuzzerTest, EveryInputReachesSpark) {
  // Spark reads 1,280 bytes at most.
  std::vector<std::string> inputs{
      "",
      "\n",
      std::string(1280, 'x'),
      std::string(1281, 'x'),
      std::string(65535, '\0'),
  };
  std::mt19937 random(20261229);
  for (int i = 0; i < 200; ++i) {
    std::string input(random() % 1500, '\0');
    std::generate(input.begin(), input.end(), [&] { return random(); });
    inputs.push_back(std::move(input));
  }

  expectToWorkAfterFork([&] {
    int64_t packets = 0;
    int64_t bytes = 0;
    for (const auto& input : inputs) {
      sendInput(input);
      ++packets;
      bytes += input.size();
      XCHECK_EQ(packets, getCount("spark.packet_recv"));
      XCHECK_EQ(bytes, getCount("spark.packet_recv_size"));
    }
    XCHECK_EQ(0, getCount("spark.packet_dropped"));
  });
}

/*
 * Spark adds its interface in its own thread. A packet that comes earlier ends
 * the process, and the fuzzer reports a crash that Spark does not have. Without
 * the wait, almost every start fails in opt mode, but none in dev mode.
 */
TEST(OpenRSparkFuzzerTest, FirstInputWaitsForTheInterface) {
  for (int i = 0; i < 10; ++i) {
    expectToWorkAfterFork([] {
      sendInput("\n");
      XCHECK_EQ(1, getCount("spark.packet_recv"));
    });
  }
}

TEST(OpenRSparkFuzzerTest, SparkReadsTheInputUnchanged) {
  expectToWorkAfterFork([] {
    sendInput(createHello(0));
    XCHECK_EQ(1, getCount("spark.hello.invalid_version"));
  });
}

TEST(OpenRSparkFuzzerTest, StartsSparkOncePerProcess) {
  const auto threadsOfTest = countEntries("/proc/self/task");
  expectToWorkAfterFork([] {
    sendInput("\n");
    const auto threads = countEntries("/proc/self/task");
    const auto files = countEntries("/proc/self/fd");
    for (int i = 0; i < 50; ++i) {
      sendInput("\n");
    }
    XCHECK_EQ(threads, countEntries("/proc/self/task"));
    XCHECK_EQ(files, countEntries("/proc/self/fd"));
  });
  // A thread that starts before the fork is missing in the child.
  EXPECT_EQ(threadsOfTest, countEntries("/proc/self/task"));
}

/*
 * Spark keeps the times of the last hello of each neighbor. It puts them into
 * its own messages, which it sends with a timer in its thread. In TSAN mode,
 * this fails if an input is handled in another thread.
 */
TEST(OpenRSparkFuzzerTest, HandlesInputsWhileSparkSendsMessages) {
  expectToWorkAfterFork([] {
    const auto input = createHello(openr::Constants::kOpenrVersion);
    // Until Spark has counted its neighbor and sent some messages
    while (getCounter("spark.num_tracked_neighbors") != 1 ||
           getCounter("spark.hello.packet_sent.sum") < 3) {
      sendInput(input);
    }
  });
}
