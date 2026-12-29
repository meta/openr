/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <memory>

#include <fb303/BaseService.h>
#include <openr/if/gen-cpp2/KvStoreService.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/kvstore/KvStore.h>
#include <openr/kvstore/KvStorePeerIngressLimit.h>

namespace openr {

/*
 * This is the template class to handle synchronization between multiple
 * KvStore instances. KvStore does initial FULL_SYNC and INCREMENTAL_FLOOD
 * via thrift channel I/O. Sample ClientType can be:
 *
 *  1) apache::thrift::Client<thrift::KvStoreService> - this is the general
 *     ClientType
 *  2) apache::thrift::Client<thrift::OpenrCtrlCpp> - this is the
 *     routing-protocol specific ClientType
 */
template <class ClientType>
class KvStoreServiceHandler final : public thrift::KvStoreServiceSvIf,
                                    public facebook::fb303::BaseService {
 public:
  KvStoreServiceHandler(
      const std::string& nodeName,
      KvStore<ClientType>* kvStore,
      // Set on the dedicated peer Thrift server only
      std::shared_ptr<OpenrIngressKvStoreBackpressure>
          openrIngressKvStoreBackpressure = nullptr);

  /*
   * util function to return node name
   */
  inline const std::string&
  getNodeName() {
    return nodeName_;
  }

  /*
   * API to return key-val pairs by given:
   *  - a set of string "keys"; (ATTN: this is NOT regex matching)
   *  - a specific area;
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsArea(
      std::unique_ptr<std::vector<std::string>> filterKeys,
      std::unique_ptr<std::string> area) override;

  /*
   * API to return key-val pairs by given:
   *  - thrift::KeyDumpParams;
   *  - a specific area;
   *
   * ATTN: thrift::KeyDumpParams is an advanced version of matching with:
   *  - keyPrefixList; (ATTN: this is regex matching)
   *  - originatorIds; (ATTN: this is NOT regex matching)
   *  - operator to support AND/OR condition matching;
   */
  folly::SemiFuture<std::unique_ptr<thrift::Publication>>
  semifuture_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override;

  /*
   * API to return key-val HASHes(NO binary value included) only by given:
   *  - thrift::KeyDumpParams;
   *  - a specific area;
   *
   * ATTN: same as above usage of thrift::KeyDumpParams
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreHashFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override;

  /*
   * API to set key-val pairs by given:
   *  - thrift::KeySetParams;
   *  - a specifc area;
   *
   * ATTN: set key will automatically trigger (K, V) merge operation to:
   *  1. update local kvStoreDb;
   *  2. flood the delta update to peers if any;
   */
  folly::coro::movable_task<void> co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> setParams,
      std::unique_ptr<std::string> area) override;

  /*
   * API to set key-val pairs by given:
   *  - thrift::KeySetParams;
   *  - a specifc area;
   *
   * ATTN: set key will automatically trigger (K, V) merge operation to:
   *  1. update local kvStoreDb;
   *  2. flood the delta update to peers if any;
   */
  folly::coro::movable_task<std::unique_ptr<thrift::SetKeyValsResult>>
  co_setKvStoreKeyValues(
      std::unique_ptr<thrift::KeySetParams> setParams,
      std::unique_ptr<std::string> area) override;

  /*
   * API to dump existing peers in a specified area
   */
  folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
  co_getKvStorePeersArea(std::unique_ptr<std::string> area) override;

 private:
  /*
   * Both must run before the handler's first co_await: the request context
   * is only set while the handler starts on the Thrift thread.
   */
  size_t recordPeerAndGetRequestWireBytes(
      const thrift::KeySetParams& setParams);
  std::unique_ptr<
      OpenrIngressKvStoreBackpressure::OpenrIngressKvStorePendingMergeGuard>
  trackOpenrIngressKvStorePendingMergeBytes(
      const thrift::KeySetParams& setParams);

  const std::string nodeName_;
  KvStore<ClientType>* kvStore_{nullptr};
  /*
   * Set only for the dedicated KvStore peer server; null on the OpenrCtrl
   * server, whose requests are not counted.
   */
  const std::shared_ptr<OpenrIngressKvStoreBackpressure>
      openrIngressKvStoreBackpressure_;

}; // class KvStoreServiceHandler

template <class ClientType>
std::shared_ptr<KvStoreServiceHandler<ClientType>>
createKvStoreServiceHandler(
    const std::string& nodeName,
    KvStore<ClientType>* kvStore,
    std::shared_ptr<OpenrIngressKvStoreBackpressure>
        openrIngressKvStoreBackpressure = nullptr) {
  return std::make_shared<KvStoreServiceHandler<ClientType>>(
      nodeName, kvStore, std::move(openrIngressKvStoreBackpressure));
}

} // namespace openr

#define KVSTORE_SERVICE_HANDLER_H_
#include <openr/kvstore/KvStoreServiceHandler-inl.h>
#undef KVSTORE_SERVICE_HANDLER_H_
