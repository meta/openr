/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <folly/Synchronized.h>

#include <openr/tests/scale/KvStoreStreamClients.h>
#include <openr/tests/scale/Session.h>
#include <openr/tests/scale/if/gen-cpp2/ScaleTestServer.h>

namespace openr {

/*
 * Thrift handler for ScaleTestServer.
 *
 * Owns at most one in-flight Session at a time, held in a
 * folly::Synchronized<shared_ptr<Session>>. Uses the snapshot pattern: copy the
 * shared_ptr out under session_'s read lock, release the lock, then operate on
 * the snapshot (for both reads and mutations — Session's own methods are
 * internally locked). This keeps long-running RPCs (e.g. getDutCounters) and
 * mutations from blocking startTest / stopTest, and keeps the Session alive for
 * the duration of an in-flight op even if stopTest retires it concurrently.
 */
class ScaleTestServerHandler
    : public apache::thrift::ServiceHandler<thrift::ScaleTestServer> {
 public:
  ScaleTestServerHandler() = default;

  void sync_startTest(std::unique_ptr<thrift::ScaleTestConfig> config) override;
  void sync_stopTest() override;
  void sync_getTestStatus(thrift::TestStatus& out) override;
  void sync_listNodes(std::vector<std::string>& out) override;
  int64_t sync_advertisePrefix(
      std::unique_ptr<std::string> nodeName,
      std::unique_ptr<std::string> area,
      std::unique_ptr<thrift::PrefixEntry> prefix) override;
  int64_t sync_withdrawPrefix(
      std::unique_ptr<std::string> nodeName,
      std::unique_ptr<std::string> area,
      std::unique_ptr<thrift::IpPrefix> prefix) override;
  void sync_seedFakePeerKey(
      std::unique_ptr<thrift::FakePeerKey> key,
      std::unique_ptr<thrift::Value> value) override;
  void sync_refreshFakePeerKey(
      std::unique_ptr<thrift::FakePeerKey> key,
      std::unique_ptr<thrift::FakePeerTtlRefresh> refresh) override;
  void sync_expireFakePeerKey(
      std::unique_ptr<thrift::FakePeerKey> key) override;
  void sync_armFakePeerReply(
      std::unique_ptr<thrift::FakePeerKvStoreAction> action,
      thrift::FakePeerKvStoreReply reply) override;
  void sync_releaseFakePeerReply(
      std::unique_ptr<thrift::FakePeerKvStoreAction> action) override;
  void sync_getFakePeerRequests(
      std::vector<thrift::FakePeerKvStoreRequest>& out,
      std::unique_ptr<std::string> peerName,
      std::unique_ptr<std::string> area) override;
  void sync_downNode(std::unique_ptr<std::string> nodeName) override;
  void sync_upNode(std::unique_ptr<std::string> nodeName) override;
  void sync_downLink(
      std::unique_ptr<std::string> localNode,
      std::unique_ptr<std::string> remoteNode) override;
  void sync_upLink(
      std::unique_ptr<std::string> localNode,
      std::unique_ptr<std::string> remoteNode) override;
  void sync_setLinkState(
      std::unique_ptr<thrift::LinkRef> link, bool up) override;
  void sync_flapLinkRef(
      std::unique_ptr<thrift::LinkRef> link,
      int32_t cycles,
      int32_t intervalMs) override;
  void sync_setLinkMetric(
      std::unique_ptr<thrift::LinkRef> link, int32_t metric) override;
  void sync_downNodes(
      std::unique_ptr<std::vector<std::string>> nodeNames) override;
  void sync_upNodes(
      std::unique_ptr<std::vector<std::string>> nodeNames) override;
  void sync_downLinks(
      std::unique_ptr<std::vector<thrift::LinkRef>> links) override;
  void sync_upLinks(
      std::unique_ptr<std::vector<thrift::LinkRef>> links) override;
  void sync_flapLink(
      std::unique_ptr<std::string> localNode,
      std::unique_ptr<std::string> remoteNode,
      int32_t cycles,
      int32_t intervalMs) override;
  void sync_flapLinks(
      std::unique_ptr<std::vector<thrift::LinkRef>> links,
      int32_t cycles,
      int32_t intervalMs) override;
  void sync_getDutCounters(
      std::map<std::string, int64_t>& out,
      std::unique_ptr<std::string> regexFilter) override;
  void sync_getNeighborStats(thrift::NeighborStats& out) override;
  void sync_configureSparkPeer(
      std::unique_ptr<std::string> nodeName,
      std::unique_ptr<thrift::SparkPeerControls> controls) override;
  void sync_restartSparkPeer(
      std::unique_ptr<std::string> nodeName, int32_t downtimeMs) override;
  void sync_verifyRoutes(thrift::RouteCounts& out) override;
  void sync_startStreamClients(
      std::unique_ptr<thrift::StreamClientsConfig> config) override;
  void sync_changeStreamSubscribers(
      std::unique_ptr<thrift::StreamSubscriberChange> change) override;
  void sync_stopStreamClients() override;
  void sync_getStreamClientsStats(thrift::StreamClientsStats& out) override;
  void sync_getInitialStreamSnapshot(
      thrift::StreamInitialSnapshot& out, int32_t subscriberId) override;
  void sync_getStreamOverflowRecovery(
      thrift::StreamOverflowRecovery& out, int32_t subscriberId) override;
  int64_t sync_armStreamExpectation(
      std::unique_ptr<thrift::StreamExpectation> spec) override;
  int64_t sync_armStreamSequenceExpectation(
      std::unique_ptr<thrift::StreamSequenceExpectation> spec) override;
  int64_t sync_armFibStreamSequenceExpectation(
      std::unique_ptr<thrift::FibStreamSequenceExpectation> spec) override;
  thrift::StreamExpectationStatus sync_getStreamExpectationStatus(
      int32_t subscriberId, int64_t id) override;

 private:
  // Snapshot the current session under rlock, then release.
  std::shared_ptr<Session> snapshot() const;

  // Empty `out` when no stream clients run or the read fails.
  void readStreamClientsDutCounters(
      std::map<std::string, int64_t>& out, const std::string& regex);

  /*
   * Compute how many ports a session will reserve. Conservative flat
   * advance avoids TIME_WAIT collisions across rapid stop/start cycles.
   */
  static int portsPerSession();

  folly::Synchronized<std::shared_ptr<Session>> session_;
  // At most one set of stream clients, independent of session_.
  folly::Synchronized<std::unique_ptr<KvStoreStreamClients>> streamClients_;
  std::atomic<int> nextBasePort_{16300};
};

} // namespace openr
