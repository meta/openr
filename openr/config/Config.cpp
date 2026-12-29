/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <fb303/ServiceData.h>
#include <folly/logging/xlog.h>
#include <glog/logging.h>
#include <thrift/lib/cpp/util/EnumUtils.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <stdexcept>
#include <string_view>

#include <openr/common/Constants.h>
#include <openr/config/Config.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <re2/re2.h>

using apache::thrift::util::enumName;

namespace openr {

std::shared_ptr<re2::RE2::Set>
AreaConfiguration::compileRegexSet(std::vector<std::string> const& strings) {
  re2::RE2::Options regexOpts;
  std::string regexErr;
  regexOpts.set_case_sensitive(false);

  auto reSet =
      std::make_shared<re2::RE2::Set>(regexOpts, re2::RE2::ANCHOR_BOTH);

  if (strings.empty()) {
    // make this regex set unmatchable
    std::string const unmatchable = "a^";
    CHECK_NE(-1, reSet->Add(unmatchable, &regexErr)) << fmt::format(
        "Failed to add regex: {}. Error: {}", unmatchable, regexErr);
  }
  for (const auto& str : strings) {
    if (reSet->Add(str, &regexErr) == -1) {
      throw std::invalid_argument(
          fmt::format("Failed to add regex: {}. Error: {}", str, regexErr));
    }
  }
  CHECK(reSet->Compile()) << "Regex compilation failed";
  return reSet;
}

Config::Config(const std::string& configFile) {
  std::string contents;
  if (!FileUtil::readFileToString(configFile, contents)) {
    auto errStr = fmt::format("Could not read config file: {}", configFile);
    XLOGF(ERR, "{}", errStr);
    throw thrift::ConfigError(errStr);
  }

  auto jsonSerializer = apache::thrift::SimpleJSONSerializer();
  try {
    jsonSerializer.deserialize(contents, config_);
  } catch (const std::exception& ex) {
    auto errStr = fmt::format(
        "Could not parse OpenrConfig struct: {}", folly::exceptionStr(ex));
    XLOGF(ERR, "{}", errStr);
    throw thrift::ConfigError(errStr);
  }
  populateInternalDb();
}

std::string
Config::getRunningConfig() const {
  auto jsonSerializer = apache::thrift::SimpleJSONSerializer();
  std::string contents;
  try {
    jsonSerializer.serialize(config_, &contents);
  } catch (const std::exception& ex) {
    XLOGF(ERR, "Could not serialize config: {}", folly::exceptionStr(ex));
  }

  return contents;
}

void
Config::populateAreaConfig() {
  if (config_.areas()->empty()) {
    // TODO remove once transition to areas is complete
    thrift::AreaConfig defaultArea;
    defaultArea.area_id() = Constants::kDefaultArea.toString();
    config_.areas() = {defaultArea};
  }

  std::optional<neteng::config::routing_policy::Filters> propagationPolicy{
      std::nullopt};
  if (auto areaPolicies = getAreaPolicies()) {
    propagationPolicy =
        areaPolicies->filters()->routePropagationPolicy().to_optional();
  }

  for (auto& areaConf : *config_.areas()) {
    if (areaConf.neighbor_regexes()->empty()) {
      areaConf.neighbor_regexes() = {".*"};
    }

    if (auto importPolicyName = areaConf.import_policy_name()) {
      if (!propagationPolicy ||
          propagationPolicy->objects()->count(*importPolicyName) == 0) {
        throw std::invalid_argument(
            fmt::format(
                "No area policy definition found for {}", *importPolicyName));
      }
    }

    if (areaConf.use_latency_metric().value_or(false) &&
        *config_.link_monitor_config()->use_rtt_metric()) {
      throw std::invalid_argument(
          fmt::format(
              "use_latency_metric of area {} requires use_rtt_metric = false",
              *areaConf.area_id()));
    }

    if (auto increment = areaConf.softdrained_node_increment()) {
      if (*increment <= 0) {
        throw std::invalid_argument(
            fmt::format(
                "softdrained_node_increment ({}) of area {} should be > 0",
                *increment,
                *areaConf.area_id()));
      }
    }

    if (!areaConfigs_.emplace(*areaConf.area_id(), areaConf).second) {
      throw std::invalid_argument(
          fmt::format("Duplicate area config id: {}", *areaConf.area_id()));
    }
  }
}

void
Config::checkKvStoreConfig() const {
  auto& kvStoreConf = *config_.kvstore_config();
  if (const auto& floodRate = kvStoreConf.flood_rate()) {
    if (*floodRate->flood_msg_per_sec() <= 0) {
      throw std::out_of_range("kvstore flood_msg_per_sec should be > 0");
    }
    if (*floodRate->flood_msg_burst_size() <= 0) {
      throw std::out_of_range("kvstore flood_msg_burst_size should be > 0");
    }
  }

  if (kvStoreConf.key_ttl_ms() == Constants::kTtlInfinity) {
    throw std::out_of_range("kvstore key_ttl_ms should be a finite number");
  }

  /*
   * A non-positive budget is not "unlimited", it is a hard stop: floodPublica-
   * tion defers every publication (outstanding < 0 is never true) and
   * drainPendingFloods early-returns (outstanding >= 0 is always true), so
   * flooding latches off permanently. Reject it rather than let a config typo
   * silently blackhole the area.
   */
  if (auto floodMemBudgetBytes = kvStoreConf.flood_mem_budget_bytes()) {
    if (*floodMemBudgetBytes <= 0) {
      throw std::out_of_range("kvstore flood_mem_budget_bytes should be > 0");
    }
  }

  /*
   * Reject a threshold that would trip wedge recovery on RPCs still
   * legitimately in flight; see Constants::kMinFloodDrainReconcileThreshold.
   */
  if (auto reconcileThresholdMs =
          kvStoreConf.flood_drain_reconcile_threshold_ms()) {
    if (*reconcileThresholdMs <
        Constants::kMinFloodDrainReconcileThreshold.count()) {
      throw std::out_of_range(
          fmt::format(
              "kvstore flood_drain_reconcile_threshold_ms should be >= {}",
              Constants::kMinFloodDrainReconcileThreshold.count()));
    }
  }
}

void
Config::checkDecisionConfig() const {
  auto& decisionConf = *config_.decision_config();
  if (*decisionConf.debounce_min_ms() > *decisionConf.debounce_max_ms()) {
    throw std::invalid_argument(
        fmt::format(
            "decision_config.debounce_min_ms ({}) should be <= decision_config.debounce_max_ms ({})",
            *decisionConf.debounce_min_ms(),
            *decisionConf.debounce_max_ms()));
  }
}

void
Config::checkSparkConfig() const {
  auto& sparkConfig = *config_.spark_config();
  if (*sparkConfig.neighbor_discovery_port() <= 0 ||
      *sparkConfig.neighbor_discovery_port() > 65535) {
    throw std::out_of_range(
        fmt::format(
            "neighbor_discovery_port ({}) should be in range [0, 65535]",
            *sparkConfig.neighbor_discovery_port()));
  }

  if (*sparkConfig.hello_time_s() <= 0) {
    throw std::out_of_range(
        fmt::format(
            "hello_time_s ({}) should be > 0", *sparkConfig.hello_time_s()));
  }

  /*
   * When a node starts or a new link comes up we perform fast initial neighbor
   * discovery by sending hello packets with solicitResponse bit set to request
   * an immediate reply. This allows us to discover new neighbors in hundreds
   * of milliseconds (or as configured).
   */
  if (*sparkConfig.fastinit_hello_time_ms() <= 0) {
    throw std::out_of_range(
        fmt::format(
            "fastinit_hello_time_ms ({}) should be > 0",
            *sparkConfig.fastinit_hello_time_ms()));
  }

  if (*sparkConfig.fastinit_hello_time_ms() >
      1000 * *sparkConfig.hello_time_s()) {
    throw std::invalid_argument(
        fmt::format(
            "fastinit_hello_time_ms ({}) should be <= hold_time_s ({}) * 1000",
            *sparkConfig.fastinit_hello_time_ms(),
            *sparkConfig.hello_time_s()));
  }

  /*
   * The rate of hello packet send is defined by keepAliveTime.
   * This time must be less than the holdTime for each node.
   */
  if (*sparkConfig.keepalive_time_s() <= 0) {
    throw std::out_of_range(
        fmt::format(
            "keepalive_time_s ({}) should be > 0",
            *sparkConfig.keepalive_time_s()));
  }

  if (*sparkConfig.keepalive_time_s() > *sparkConfig.hold_time_s()) {
    throw std::invalid_argument(
        fmt::format(
            "keepalive_time_s ({}) should be <= hold_time_s ({})",
            *sparkConfig.keepalive_time_s(),
            *sparkConfig.hold_time_s()));
  }

  // Hold time tells the receiver how long to keep the information valid for.
  if (*sparkConfig.hold_time_s() <= 0) {
    throw std::out_of_range(
        fmt::format(
            "hold_time_s ({}) should be > 0", *sparkConfig.hold_time_s()));
  }

  if (*sparkConfig.graceful_restart_time_s() <= 0) {
    throw std::out_of_range(
        fmt::format(
            "graceful_restart_time_s ({}) should be > 0",
            *sparkConfig.graceful_restart_time_s()));
  }

  if (*sparkConfig.graceful_restart_time_s() <
      3 * *sparkConfig.keepalive_time_s()) {
    throw std::invalid_argument(
        fmt::format(
            "graceful_restart_time_s ({}) should be >= 3 * keepalive_time_s ({})",
            *sparkConfig.graceful_restart_time_s(),
            *sparkConfig.keepalive_time_s()));
  }

  if (*sparkConfig.step_detector_conf()->lower_threshold() < 0 ||
      *sparkConfig.step_detector_conf()->upper_threshold() < 0 ||
      *sparkConfig.step_detector_conf()->lower_threshold() >=
          *sparkConfig.step_detector_conf()->upper_threshold()) {
    throw std::invalid_argument(
        fmt::format(
            "step_detector_conf.lower_threshold ({}) should be < step_detector_conf.upper_threshold ({}), and they should be >= 0",
            *sparkConfig.step_detector_conf()->lower_threshold(),
            *sparkConfig.step_detector_conf()->upper_threshold()));
  }

  if (*sparkConfig.step_detector_conf()->fast_window_size() < 0 ||
      *sparkConfig.step_detector_conf()->slow_window_size() < 0 ||
      (*sparkConfig.step_detector_conf()->fast_window_size() >
       *sparkConfig.step_detector_conf()->slow_window_size())) {
    throw std::invalid_argument(
        fmt::format(
            "step_detector_conf.fast_window_size ({}) should be <= step_detector_conf.slow_window_size ({}), and they should be >= 0",
            *sparkConfig.step_detector_conf()->fast_window_size(),
            *sparkConfig.step_detector_conf()->slow_window_size()));
  }

  if (*sparkConfig.step_detector_conf()->lower_threshold() < 0 ||
      *sparkConfig.step_detector_conf()->upper_threshold() < 0 ||
      *sparkConfig.step_detector_conf()->lower_threshold() >=
          *sparkConfig.step_detector_conf()->upper_threshold()) {
    throw std::invalid_argument(
        fmt::format(
            "step_detector_conf.lower_threshold ({}) should be < step_detector_conf.upper_threshold ({})",
            *sparkConfig.step_detector_conf()->lower_threshold(),
            *sparkConfig.step_detector_conf()->upper_threshold()));
  }
}

void
Config::checkMonitorConfig() const {
  auto& monitorConfig = *config_.monitor_config();
  if (*monitorConfig.max_event_log() < 0) {
    throw std::out_of_range(
        fmt::format(
            "monitor_max_event_log ({}) should be >= 0",
            *monitorConfig.max_event_log()));
  }
}

void
Config::checkLinkMonitorConfig() const {
  auto& lmConf = *config_.link_monitor_config();
  // backoff validation
  if (*lmConf.linkflap_initial_backoff_ms() < 0) {
    throw std::out_of_range(
        fmt::format(
            "linkflap_initial_backoff_ms ({}) should be >= 0",
            *lmConf.linkflap_initial_backoff_ms()));
  }

  if (*lmConf.linkflap_max_backoff_ms() < 0) {
    throw std::out_of_range(
        fmt::format(
            "linkflap_max_backoff_ms ({}) should be >= 0",
            *lmConf.linkflap_max_backoff_ms()));
  }

  if (*lmConf.linkflap_initial_backoff_ms() >
      *lmConf.linkflap_max_backoff_ms()) {
    throw std::out_of_range(
        fmt::format(
            "linkflap_initial_backoff_ms ({}) should be < linkflap_max_backoff_ms ({})",
            *lmConf.linkflap_initial_backoff_ms(),
            *lmConf.linkflap_max_backoff_ms()));
  }

  for (const thrift::InterfaceMetricStatic& staticMetric :
       *lmConf.static_interface_metrics()) {
    if (*staticMetric.metric() <= 0) {
      throw std::out_of_range(
          fmt::format(
              "Static metric ({}) MUST be > 0", *staticMetric.metric()));
    }
    if (staticMetric.max_metric().has_value() &&
        *staticMetric.metric() > *staticMetric.max_metric()) {
      throw std::out_of_range(
          fmt::format(
              "Static metric ({}) MUST be <= max_metric ({})",
              *staticMetric.metric(),
              *staticMetric.max_metric()));
    }
  }
}

void
Config::checkThriftServerConfig() const {
  const auto& thriftServerConfig = getThriftServerConfig();

  // Checking the fields needed when we enable the secure thrift server
  const auto& caPath = thriftServerConfig.x509_ca_path().to_optional();
  const auto& certPath = thriftServerConfig.x509_cert_path().to_optional();
  const auto& eccCurve = thriftServerConfig.ecc_curve_name().to_optional();
  const bool& fallBackCheck =
      thriftServerConfig.substitute_x509_paths_from_env().value_or(false);

  if (!(caPath && certPath && eccCurve)) {
    throw std::invalid_argument(
        "enable_secure_thrift_server = true, but x509_ca_path, x509_cert_path or ecc_curve_name is empty.");
  }

  bool caCertPathsValid =
      fs::exists(caPath.value()) && fs::exists(certPath.value());
  if (!caCertPathsValid && fallBackCheck) {
    const char* certPathEnv = getenv("THRIFT_TLS_SRV_CERT");
    const char* caPathEnv = getenv("THRIFT_TLS_CL_CERT_PATH");
    caCertPathsValid =
        (caPathEnv != nullptr && certPathEnv != nullptr &&
         fs::exists(std::string(caPathEnv)) &&
         fs::exists(std::string(certPathEnv)));
  }
  if (!caCertPathsValid) {
    throw std::invalid_argument(
        "x509_ca_path or x509_cert_path is specified in the config or THRIFT_TLS_SRV_CERT/THRIFT_TLS_CL_CERT_PATH environment variables not found in the disk.");
  }

  /*
   * x509_key_path could be empty. If specified, need to be present in the
   * file system.
   */
  const auto& keyPath = getThriftServerConfig().x509_key_path().to_optional();
  if (!fallBackCheck && keyPath && !fs::exists(keyPath.value())) {
    throw std::invalid_argument(
        "x509_key_path is specified in the config variable not found in the disk.");
  } else if (fallBackCheck && keyPath && !fs::exists(keyPath.value())) {
    const char* keyPathEnv = getenv("THRIFT_TLS_SRV_KEY");
    if (keyPathEnv != nullptr && !fs::exists(std::string(keyPathEnv))) {
      throw std::invalid_argument(
          "x509_key_path is specified in the config or THRIFT_TLS_SRV_KEY environment variable not found in the disk.");
    }
  }
}

void
Config::populateInternalDb() {
  populateAreaConfig();

  // Populate fabric config.
  if (config_.fabric_config().has_value()) {
    fabricConfig_.emplace(*config_.fabric_config());
  }

  // validate IP-TOS
  if (const auto& ipTos = config_.ip_tos().as_const()) {
    if (*ipTos < 0 || *ipTos >= 256) {
      throw std::out_of_range(
          "ip_tos must be greater or equal to 0 and less than 256");
    }
  }

  // check watchdog has config if enabled
  if (isWatchdogEnabled() && !config_.watchdog_config()) {
    throw std::invalid_argument(
        "enable_watchdog = true, but watchdog_config is empty");
  }

  // Check Route Deletion Parameter
  if (*config_.route_delete_delay_ms() < 0) {
    throw std::invalid_argument("Route delete duration must be >= 0ms");
  }

  // validate KvStore config (e.g. ttl/flood-rate/etc.)
  checkKvStoreConfig();

  // validate Decision config (e.g. debounce)
  checkDecisionConfig();

  // validate Spark config
  checkSparkConfig();

  // validate Monitor config (e.g. event log)
  checkMonitorConfig();

  // validate Link Monitor config (e.g. backoff)
  checkLinkMonitorConfig();

  // validate thrift server config
  if (isSecureThriftServerEnabled()) {
    checkThriftServerConfig();
  }
}

/**
 * TODO: This is the util method to do a translation from:
 *
 * thrift::KvstoreConfig => if/OpenrConfig.thrift
 *
 * to:
 *
 * thrift::KvStoreConfig => if/KvStore.thrift
 *
 * to give smooth migration toward KvStore isolation.
 */
thrift::KvStoreConfig
Config::toThriftKvStoreConfig() const {
  // ATTN: oldConfig and config are defined in different thrift files
  thrift::KvStoreConfig config;

  auto oldConfig = getKvStoreConfig();
  config.node_name() = getNodeName();
  config.key_ttl_ms() = *oldConfig.key_ttl_ms();
  config.ttl_decrement_ms() = *oldConfig.ttl_decrement_ms();
  config.sync_initial_backoff_ms() = *oldConfig.sync_initial_backoff_ms();
  config.sync_max_backoff_ms() = *oldConfig.sync_max_backoff_ms();

  if (auto floodRate = oldConfig.flood_rate()) {
    thrift::KvStoreFloodRate rate;
    rate.flood_msg_per_sec() = *floodRate->flood_msg_per_sec();
    rate.flood_msg_burst_size() = *floodRate->flood_msg_burst_size();

    config.flood_rate() = std::move(rate);
  }
  if (auto keyPrefixFilters = oldConfig.key_prefix_filters()) {
    config.key_prefix_filters() = *keyPrefixFilters;
  }
  if (auto keyOriginatorIdFilters = oldConfig.key_originator_id_filters()) {
    config.key_originator_id_filters() = *keyOriginatorIdFilters;
  }
  if (auto maybeIpTos = getConfig().ip_tos()) {
    config.ip_tos() = *maybeIpTos;
  }
  if (auto thriftClientConfig = getThriftClientConfig()) {
    config.enable_secure_thrift_client() =
        *thriftClientConfig->enable_secure_thrift_client();
  }
  auto thriftServer = getThriftServerConfig();
  if (auto x509_cert_path = thriftServer.x509_cert_path()) {
    config.x509_cert_path() = this->getSSLCertPath();
  }
  if (auto x509_key_path = thriftServer.x509_key_path()) {
    config.x509_key_path() = this->getSSLKeyPath();
  }
  if (auto x509_ca_path = thriftServer.x509_ca_path()) {
    config.x509_ca_path() = this->getSSLCaPath();
  }
  if (auto selfAdjTimeoutMs = oldConfig.self_adjacency_timeout_ms()) {
    config.self_adjacency_timeout_ms() = *oldConfig.self_adjacency_timeout_ms();
  }
  config.enable_flood_pub_pre_compression() =
      oldConfig.enable_flood_pub_pre_compression().value_or(false);
  /*
   * Left unset when absent (rather than defaulted here) so KvStoreParams is the
   * single place the Constants fallback is applied.
   */
  if (auto floodMemBudgetBytes = oldConfig.flood_mem_budget_bytes()) {
    config.flood_mem_budget_bytes() = *floodMemBudgetBytes;
  }
  if (auto reconcileThresholdMs =
          oldConfig.flood_drain_reconcile_threshold_ms()) {
    config.flood_drain_reconcile_threshold_ms() = *reconcileThresholdMs;
  }
  return config;
}

FabricConfig::FabricConfig(const thrift::FabricConfig& fabricConfig)
    : fabricConfig_(fabricConfig) {
  fabricControlNameRegexSet_ = AreaConfiguration::compileRegexSet(
      *fabricConfig.fabric_control_regexes());
  fabricLeafNameRegexSet_ =
      AreaConfiguration::compileRegexSet(*fabricConfig.fabric_leaf_regexes());
  fabricSpineNameRegexSet_ =
      AreaConfiguration::compileRegexSet(*fabricConfig.fabric_spine_regexes());
  std::vector<std::string> fabricNodeNameRegexes =
      *fabricConfig.fabric_control_regexes();
  fabricNodeNameRegexes.insert(
      fabricNodeNameRegexes.end(),
      fabricConfig.fabric_leaf_regexes()->begin(),
      fabricConfig.fabric_leaf_regexes()->end());
  fabricNodeNameRegexes.insert(
      fabricNodeNameRegexes.end(),
      fabricConfig.fabric_spine_regexes()->begin(),
      fabricConfig.fabric_spine_regexes()->end());
  fabricNodeNameRegexSet_ =
      AreaConfiguration::compileRegexSet(fabricNodeNameRegexes);
  fabricInterfaceNameRegexSet_ = AreaConfiguration::compileRegexSet(
      *fabricConfig.fabric_interface_regexes());
}

std::string
FabricConfig::getFabricName() const {
  return *fabricConfig_.fabric_name();
}

std::vector<std::string>
FabricConfig::getFabricPrefixes() const {
  return *fabricConfig_.fabric_prefixes();
}

bool
FabricConfig::isFabric(const std::string& nodeName) const {
  NodeType type = getNodeType(nodeName);
  return type == NodeType::SPINE || type == NodeType::LEAF ||
      type == NodeType::CONTROL;
}

bool
FabricConfig::isControl(const std::string& nodeName) const {
  return getNodeType(nodeName) == NodeType::CONTROL;
}

bool
FabricConfig::isLeaf(const std::string& nodeName) const {
  return getNodeType(nodeName) == NodeType::LEAF;
}

bool
FabricConfig::isSpine(const std::string& nodeName) const {
  return getNodeType(nodeName) == NodeType::SPINE;
}

bool
FabricConfig::isControlAdjKey(const std::string& key) const {
  if (!key.starts_with("adj:")) {
    return false;
  }
  return isControl(key.substr(4));
}

bool
FabricConfig::isLeafAdjKey(const std::string& key) const {
  if (!key.starts_with("adj:")) {
    return false;
  }
  return isLeaf(key.substr(4));
}

bool
FabricConfig::isSpineAdjKey(const std::string& key) const {
  if (!key.starts_with("adj:")) {
    return false;
  }
  return isSpine(key.substr(4));
}

bool
FabricConfig::isFabricAdjKey(const std::string& key) const {
  if (!key.starts_with("adj:")) {
    return false;
  }
  return isFabric(key.substr(4));
}

std::string
getNodeNameFromPrefixKey(const std::string& key) {
  // Expected input: "prefix:eb01.rva1:[1.2.3.4/32]"
  folly::small_vector<std::string_view> tokens;
  folly::split(":[", key, tokens);
  // Expected: tokens[0]="prefix:eb01.rva1"
  if (!tokens[0].starts_with("prefix:")) {
    return "";
  }
  return std::string(tokens[0]).substr(7);
}

bool
FabricConfig::isControlPrefixKey(const std::string& key) const {
  return isControl(getNodeNameFromPrefixKey(key));
}

bool
FabricConfig::isLeafPrefixKey(const std::string& key) const {
  return isLeaf(getNodeNameFromPrefixKey(key));
}

bool
FabricConfig::isSpinePrefixKey(const std::string& key) const {
  return isSpine(getNodeNameFromPrefixKey(key));
}
bool
FabricConfig::isFabricPrefixKey(const std::string& key) const {
  return isFabric(getNodeNameFromPrefixKey(key));
}

bool
FabricConfig::isFabricDrainStatusKey(std::string_view key) const {
  /*
   * The fabric drain-status key is "drainStatus:<fabricName>". Match it
   * exactly. Taking std::string_view avoids allocating on every call.
   */
  if (!key.starts_with(kDrainStatusMarker)) {
    return false;
  }
  return key.substr(kDrainStatusMarker.size()) == getFabricName();
}

bool
FabricConfig::isFabricInterface(const std::string& ifName) const {
  return fabricInterfaceNameRegexSet_->Match(ifName, nullptr);
}

FabricConfig::NodeType
FabricConfig::getNodeType(const std::string& nodeName) const {
  if (fabricControlNameRegexSet_->Match(nodeName, nullptr)) {
    return NodeType::CONTROL;
  }
  if (fabricLeafNameRegexSet_->Match(nodeName, nullptr)) {
    return NodeType::LEAF;
  }
  if (fabricSpineNameRegexSet_->Match(nodeName, nullptr)) {
    return NodeType::SPINE;
  }
  return NodeType::NON_FABRIC;
}

} // namespace openr
