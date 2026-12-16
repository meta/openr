/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <memory>
#include <stdexcept>
#include <string>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/ScopeGuard.h>
#include <folly/io/async/SSLContext.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/io/async/testing/TestSSLServer.h>
#include <folly/testing/TestUtil.h>

#include <openr/common/OpenrClient.h>
#include <openr/if/gen-cpp2/KvStoreService.h>
#include <openr/tests/scale/FakeKvStoreManager.h>

namespace openr {

namespace {

using KvStoreClient = apache::thrift::Client<thrift::KvStoreService>;

std::string
testCert(const char* resource) {
  return folly::test::find_resource(resource).string();
}

/*
 * Server: the folly test server certificate. It accepts client certificates
 * signed by the folly test client CA, as the DUT's svc:openr certificate is
 * signed by the CA in the server's caPath.
 */
FakeKvStoreTls
serverTls() {
  return FakeKvStoreTls{
      .certPath = testCert(folly::test::kTestCert),
      .keyPath = testCert(folly::test::kTestKey),
      .caPath = testCert(folly::test::kClientTestCA),
  };
}

/*
 * Client context like the DUT's KvStore peer client: it verifies the server
 * certificate and presents its own certificate when withClientCert is true.
 */
std::shared_ptr<folly::SSLContext>
clientSslContext(bool withClientCert) {
  auto context = std::make_shared<folly::SSLContext>();
  context->setVerificationOption(
      folly::SSLContext::VerifyServerCertificate::IF_PRESENTED);
  context->loadTrustedCertificates(testCert(folly::test::kTestCA).c_str());
  // Thrift's Rocket transport requires an ALPN
  context->setAdvertisedNextProtocols({"rs"});
  if (withClientCert) {
    context->loadCertificate(testCert(folly::test::kClientTestCert).c_str());
    context->loadPrivateKey(testCert(folly::test::kClientTestKey).c_str());
  }
  return context;
}

thrift::KeyVals
oneKey() {
  thrift::Value value;
  value.version() = 1;
  value.originatorId() = "spine-0";
  value.value() = "test-value";
  thrift::KeyVals keyVals;
  keyVals.emplace("test-key", std::move(value));
  return keyVals;
}

} // namespace

class FakeKvStoreTlsTest : public ::testing::Test {
 protected:
  void
  SetUp() override {
    manager_ = std::make_unique<FakeKvStoreManager>(
        /*basePort=*/0, /*ioThreads=*/2, serverTls());
    manager_->addNeighbor("spine-0", oneKey());
    manager_->start();
    port_ = manager_->getBoundPort("spine-0");
    ASSERT_NE(0, port_);
  }

  void
  TearDown() override {
    manager_->stop();
  }

  /*
   * Dump the neighbor's keys over a client made in the event base thread, and
   * destroy the client there too.
   */
  thrift::Publication
  dumpOverTls(bool withClientCert) {
    std::unique_ptr<KvStoreClient> client;
    auto* evb = evbThread_.getEventBase();
    evb->runInEventBaseThreadAndWait([&] {
      client = getOpenrCtrlSecureClient<KvStoreClient>(
          *evb,
          clientSslContext(withClientCert),
          folly::IPAddress("::1"),
          port_);
    });
    return dump(std::move(client));
  }

  thrift::Publication
  dumpOverPlaintext() {
    std::unique_ptr<KvStoreClient> client;
    auto* evb = evbThread_.getEventBase();
    evb->runInEventBaseThreadAndWait([&] {
      client = getOpenrCtrlPlainTextClient<KvStoreClient>(
          *evb, folly::IPAddress("::1"), port_);
    });
    return dump(std::move(client));
  }

  std::unique_ptr<FakeKvStoreManager> manager_;
  uint16_t port_{0};
  folly::ScopedEventBaseThread evbThread_;

 private:
  thrift::Publication
  dump(std::unique_ptr<KvStoreClient> client) {
    SCOPE_EXIT {
      evbThread_.getEventBase()->runInEventBaseThreadAndWait(
          [&] { client.reset(); });
    };
    thrift::KeyDumpParams filter;
    return client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();
  }
};

TEST_F(FakeKvStoreTlsTest, ServesTlsClientWithCertificate) {
  auto publication = dumpOverTls(/*withClientCert=*/true);
  ASSERT_EQ(1, publication.keyVals()->size());
  EXPECT_EQ("test-value", *publication.keyVals()->at("test-key").value());
}

TEST_F(FakeKvStoreTlsTest, RejectsTlsClientWithoutCertificate) {
  EXPECT_ANY_THROW(dumpOverTls(/*withClientCert=*/false));
}

TEST_F(FakeKvStoreTlsTest, RejectsPlaintextClient) {
  EXPECT_ANY_THROW(dumpOverPlaintext());
}

TEST(FakeKvStoreTlsFilesTest, MissingTlsFileFailsStart) {
  auto tls = serverTls();
  tls.caPath = "/nonexistent/ca.pem";
  FakeKvStoreManager manager(/*basePort=*/0, /*ioThreads=*/2, tls);
  manager.addNeighbor("spine-0", oneKey());
  EXPECT_THAT(
      [&] { manager.start(); },
      ::testing::ThrowsMessage<std::runtime_error>(
          "FakeKvStore TLS file not found: /nonexistent/ca.pem"));
  EXPECT_FALSE(manager.isRunning());
}

} // namespace openr
