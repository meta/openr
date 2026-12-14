/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/FakeKvStoreHandler.h>

#include <stdexcept>

#include <folly/coro/Timeout.h>
#include <folly/logging/xlog.h>

#include <openr/common/Constants.h>
#include <openr/common/Util.h>
#include <openr/kvstore/KvStoreUtil.h>

namespace openr {
namespace {

void
validateTtl(int64_t ttl, int64_t ttlVersion) {
  if ((ttl <= 0 && ttl != Constants::kTtlInfinity) || ttlVersion < 0) {
    throw std::invalid_argument("Invalid KvStore TTL or TTL version");
  }
}

} // namespace

FakeKvStoreHandler::FakeKvStoreHandler(
    std::string neighborName, thrift::KeyVals kvStore, std::string area)
    : neighborName_(std::move(neighborName)),
      area_(std::move(area)),
      ownedStore_(std::move(kvStore)) {
  XLOGF(
      INFO,
      "[FAKE-KVSTORE] Handler created for neighbor '{}' area '{}' with {} keys",
      neighborName_,
      area_,
      ownedStore_->size());
}

FakeKvStoreHandler::FakeKvStoreHandler(
    std::string neighborName,
    std::shared_ptr<const thrift::KeyVals> sharedKvStore,
    std::string area)
    : neighborName_(std::move(neighborName)),
      area_(std::move(area)),
      sharedStore_(std::move(sharedKvStore)) {
  XLOGF(
      INFO,
      "[FAKE-KVSTORE] Handler created for neighbor '{}' area '{}' with {} keys (shared/COW)",
      neighborName_,
      area_,
      sharedStore_->size());
}

const thrift::KeyVals&
FakeKvStoreHandler::store() const {
  if (ownedStore_.has_value()) {
    return *ownedStore_;
  }
  return *sharedStore_;
}

thrift::KeyVals&
FakeKvStoreHandler::mutableStore() {
  if (!ownedStore_.has_value()) {
    ownedStore_ = *sharedStore_;
    sharedStore_.reset();
  }
  return *ownedStore_;
}

folly::coro::Task<std::unique_ptr<thrift::Publication>>
FakeKvStoreHandler::co_getKvStoreKeyValsFilteredArea(
    std::unique_ptr<thrift::KeyDumpParams> filter,
    std::unique_ptr<std::string> area) {
  if (*area == area_) {
    const thrift::KeyVals empty;
    auto held = recordRequest(
        thrift::FakePeerKvStoreOperation::SYNC_DUMP,
        filter->keyValHashes().has_value() ? *filter->keyValHashes() : empty);
    if (held) {
      co_await waitForReply(
          thrift::FakePeerKvStoreOperation::SYNC_DUMP, std::move(held));
    }
  }
  std::lock_guard<std::mutex> lock(mutex_);

  /*
   * This handler models a single-area node: it has no KvStoreDb for any other
   * area, so a query for a different area returns an empty publication, the
   * same as a real KvStore that does not participate in that area.
   */
  if (*area != area_) {
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} getKvStoreKeyValsFilteredArea: area {} != {}, returning empty",
        neighborName_,
        *area,
        area_);
    auto empty = std::make_unique<thrift::Publication>();
    empty->area() = *area;
    co_return empty;
  }

  auto pub = std::make_unique<thrift::Publication>();

  if (filter->keyValHashes().has_value()) {
    /*
     * 3-way sync: DUT sent us hashes, we compute the diff.
     * dumpDifference returns:
     *   - keyVals: keys we have that DUT doesn't, or have newer versions
     *   - tobeUpdatedKeys: keys DUT has that we want
     */
    *pub = dumpDifference(
        *area, store(), filter->keyValHashes().value(), KvStoreFilters({}, {}));
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} getKvStoreKeyValsFilteredArea: "
        "area={}, DUT sent {} hashes, returning {} keyVals, {} tobeUpdatedKeys",
        neighborName_,
        *area,
        filter->keyValHashes()->size(),
        pub->keyVals()->size(),
        pub->tobeUpdatedKeys()->size());
  } else {
    /*
     * No hashes provided — return all keys matching the filter.
     * For simplicity, we return all keys (the filter is typically empty
     * or matches everything during initial sync).
     */
    pub->keyVals() = store();
    pub->area() = *area;
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} getKvStoreKeyValsFilteredArea: "
        "area={}, no hashes, returning all {} keys",
        neighborName_,
        *area,
        store().size());
  }

  co_return pub;
}

folly::coro::Task<void>
FakeKvStoreHandler::co_setKvStoreKeyVals(
    std::unique_ptr<thrift::KeySetParams> setParams,
    std::unique_ptr<std::string> area) {
  /*
   * 3-way sync step 3: DUT sends back keys we requested.
   * In a real KvStore, we'd merge these. For fake neighbors, we just log
   * and optionally merge to keep our store in sync with DUT.
   */

  /* Ignore writes for an area this node does not participate in. */
  if (*area != area_) {
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} setKvStoreKeyVals: ignoring write for area {} != {}",
        neighborName_,
        *area,
        area_);
    co_return;
  }
  auto held = recordRequest(
      thrift::FakePeerKvStoreOperation::FLOOD_WRITE, *setParams->keyVals());
  {
    std::lock_guard<std::mutex> lock(mutex_);

    size_t numKeys = setParams->keyVals()->size();
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} setKvStoreKeyVals: area={}, received {} keys from DUT",
        neighborName_,
        *area,
        numKeys);

    /*
     * Merge incoming keys into our store (optional, but keeps stores in sync).
     */
    for (auto& [key, value] : *setParams->keyVals()) {
      auto it = mutableStore().find(key);
      if (it == mutableStore().end()) {
        mutableStore().emplace(key, std::move(value));
      } else {
        /*
         * Simple version comparison — higher version wins.
         */
        if (*value.version() > *it->second.version()) {
          it->second = std::move(value);
        }
      }
    }
  }
  if (held) {
    co_await waitForReply(
        thrift::FakePeerKvStoreOperation::FLOOD_WRITE, std::move(held));
  }

  co_return;
}

void
FakeKvStoreHandler::armReply(
    const thrift::FakePeerKvStoreAction& action,
    thrift::FakePeerKvStoreReply reply) {
  const auto op = action.operation().value();
  using thrift::FakePeerKvStoreOperation;
  using thrift::FakePeerKvStoreReply;
  if ((op != FakePeerKvStoreOperation::SYNC_DUMP &&
       op != FakePeerKvStoreOperation::FLOOD_WRITE) ||
      (reply != FakePeerKvStoreReply::HOLD &&
       reply != FakePeerKvStoreReply::FAIL) ||
      (action.key().has_value() && action.key()->empty())) {
    throw std::invalid_argument(
        "Invalid fake-peer reply operation or selector");
  }
  std::lock_guard<std::mutex> lock(mutex_);
  if (!replyRules_
           .try_emplace(op, ReplyRule{action.key().to_optional(), reply, {}})
           .second) {
    throw std::invalid_argument(
        "A reply rule is already active for this operation");
  }
  recordRequests_ = true;
}

void
FakeKvStoreHandler::releaseReply(const thrift::FakePeerKvStoreAction& action) {
  std::shared_ptr<folly::SharedPromise<folly::Unit>> held;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = replyRules_.find(action.operation().value());
    if (it == replyRules_.end() || !it->second.held ||
        it->second.key != action.key().to_optional()) {
      throw std::invalid_argument("No matching held reply");
    }
    held = std::move(it->second.held);
    replyRules_.erase(it);
  }
  held->setValue(folly::Unit{});
}

void
FakeKvStoreHandler::cancelHeldReplies() {
  decltype(replyRules_) rules;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    rules.swap(replyRules_);
    recordRequests_ = false;
  }
  for (auto& [_, rule] : rules) {
    if (rule.held) {
      rule.held->setException(std::runtime_error("Fake peer is stopping"));
    }
  }
}

std::vector<thrift::FakePeerKvStoreRequest>
FakeKvStoreHandler::getRequests() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return requests_;
}

std::shared_ptr<folly::SharedPromise<folly::Unit>>
FakeKvStoreHandler::recordRequest(
    thrift::FakePeerKvStoreOperation operation, const thrift::KeyVals& keys) {
  using thrift::FakePeerKvStoreReply;
  std::shared_ptr<folly::SharedPromise<folly::Unit>> held;
  bool fail = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!recordRequests_) {
      return nullptr;
    }
    const auto rule = replyRules_.find(operation);
    if (rule != replyRules_.end() && !rule->second.held &&
        (!rule->second.key || keys.contains(*rule->second.key))) {
      if (rule->second.reply == FakePeerKvStoreReply::FAIL) {
        fail = true;
        replyRules_.erase(rule);
      } else {
        held = std::make_shared<folly::SharedPromise<folly::Unit>>();
        rule->second.held = held;
      }
    }
    thrift::FakePeerKvStoreRequest request;
    request.operation() = operation;
    request.held() = held != nullptr;
    request.failed() = fail;
    for (const auto& [key, value] : keys) {
      if (request.keys()->size() == 64) {
        break;
      }
      request.keys()->push_back(key);
      if (value.value().value_or("").size() <= 4096) {
        request.values()->emplace(key, value);
      }
    }
    if (requests_.size() == 32) {
      requests_.erase(requests_.begin());
    }
    requests_.push_back(std::move(request));
  }
  if (fail) {
    throw std::runtime_error("Fake peer failed the selected reply");
  }
  return held;
}

folly::coro::Task<void>
FakeKvStoreHandler::waitForReply(
    thrift::FakePeerKvStoreOperation operation,
    std::shared_ptr<folly::SharedPromise<folly::Unit>> held) {
  try {
    co_await folly::coro::timeout(
        held->getSemiFuture(), std::chrono::seconds(30));
  } catch (...) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = replyRules_.find(operation);
    if (it != replyRules_.end() && it->second.held == held) {
      replyRules_.erase(it);
    }
    throw;
  }
}

folly::SemiFuture<std::unique_ptr<thrift::Publication>>
FakeKvStoreHandler::semifuture_getKvStoreKeyValsArea(
    std::unique_ptr<std::vector<std::string>> filterKeys,
    std::unique_ptr<std::string> area) {
  std::lock_guard<std::mutex> lock(mutex_);

  auto pub = std::make_unique<thrift::Publication>();
  pub->area() = *area;

  /* No KvStoreDb for a different area: return empty. */
  if (*area != area_) {
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} getKvStoreKeyValsArea: area {} != {}, returning empty",
        neighborName_,
        *area,
        area_);
    return folly::makeSemiFuture(std::move(pub));
  }

  for (const auto& key : *filterKeys) {
    auto it = store().find(key);
    if (it != store().end()) {
      pub->keyVals()->emplace(it->first, it->second);
    }
  }

  XLOGF(
      DBG2,
      "[FAKE-KVSTORE] {} getKvStoreKeyValsArea: "
      "area={}, requested {} keys, found {}",
      neighborName_,
      *area,
      filterKeys->size(),
      pub->keyVals()->size());

  return folly::makeSemiFuture(std::move(pub));
}

folly::SemiFuture<std::unique_ptr<thrift::Publication>>
FakeKvStoreHandler::semifuture_getKvStoreHashFilteredArea(
    std::unique_ptr<thrift::KeyDumpParams> /* filter */,
    std::unique_ptr<std::string> area) {
  std::lock_guard<std::mutex> lock(mutex_);

  /*
   * Return hashes only (no binary values).
   * This is used during sync to compare what keys exist.
   */
  auto pub = std::make_unique<thrift::Publication>();
  pub->area() = *area;

  /* No KvStoreDb for a different area: return no hashes. */
  if (*area != area_) {
    XLOGF(
        DBG2,
        "[FAKE-KVSTORE] {} getKvStoreHashFilteredArea: area {} != {}, returning no hashes",
        neighborName_,
        *area,
        area_);
    return folly::makeSemiFuture(std::move(pub));
  }

  for (const auto& [key, value] : store()) {
    thrift::Value hashOnly;
    hashOnly.version() = *value.version();
    hashOnly.originatorId() = *value.originatorId();
    hashOnly.ttl() = *value.ttl();
    hashOnly.ttlVersion() = *value.ttlVersion();
    hashOnly.hash() = value.hash().value_or(0);
    pub->keyVals()->emplace(key, std::move(hashOnly));
  }

  XLOGF(
      DBG2,
      "[FAKE-KVSTORE] {} getKvStoreHashFilteredArea: "
      "area={}, returning {} hashes",
      neighborName_,
      *area,
      pub->keyVals()->size());

  return folly::makeSemiFuture(std::move(pub));
}

void
FakeKvStoreHandler::updateKvStore(thrift::KeyVals newKvStore) {
  std::lock_guard<std::mutex> lock(mutex_);
  ownedStore_ = std::move(newKvStore);
  sharedStore_.reset();
  XLOGF(
      DBG1,
      "[FAKE-KVSTORE] {} KV store replaced with {} keys",
      neighborName_,
      ownedStore_->size());
}

void
FakeKvStoreHandler::updateKey(const std::string& key, thrift::Value value) {
  std::lock_guard<std::mutex> lock(mutex_);
  mutableStore()[key] = std::move(value);
  XLOGF(
      DBG2,
      "[FAKE-KVSTORE] {} key '{}' updated (version={})",
      neighborName_,
      key,
      *mutableStore()[key].version());
}

void
FakeKvStoreHandler::removeKey(const std::string& key) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (store().contains(key)) {
    mutableStore().erase(key);
    XLOGF(DBG2, "[FAKE-KVSTORE] {} key '{}' removed", neighborName_, key);
  }
}

void
FakeKvStoreHandler::seedKey(const std::string& key, thrift::Value value) {
  if (key.empty() || value.version().value() <= 0 ||
      value.originatorId()->empty() || !value.value().has_value()) {
    throw std::invalid_argument("Seed requires a key and a full KvStore value");
  }
  validateTtl(value.ttl().value(), value.ttlVersion().value());
  value.hash() = generateHash(
      value.version().value(),
      value.originatorId().value(),
      value.value().to_optional());
  updateKey(key, std::move(value));
}

void
FakeKvStoreHandler::refreshKeyTtl(
    const std::string& key, int64_t ttl, int64_t ttlVersion) {
  validateTtl(ttl, ttlVersion);
  std::lock_guard<std::mutex> lock(mutex_);
  const auto it = store().find(key);
  if (it == store().end() || ttlVersion <= it->second.ttlVersion().value()) {
    throw std::invalid_argument(
        "Refresh requires an existing key and a higher TTL version");
  }
  auto& value = mutableStore().at(key);
  value.ttl() = ttl;
  value.ttlVersion() = ttlVersion;
}

thrift::KeyVals
FakeKvStoreHandler::getKvStore() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return store();
}

std::shared_ptr<const thrift::KeyVals>
FakeKvStoreHandler::getSharedStore() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return sharedStore_;
}

void
FakeKvStoreHandler::resetToShared(
    std::shared_ptr<const thrift::KeyVals> sharedKvStore) {
  std::lock_guard<std::mutex> lock(mutex_);
  sharedStore_ = std::move(sharedKvStore);
  ownedStore_.reset();
  XLOGF(
      DBG1,
      "[FAKE-KVSTORE] {} KV store reset to shared ({} keys)",
      neighborName_,
      sharedStore_->size());
}

} // namespace openr
