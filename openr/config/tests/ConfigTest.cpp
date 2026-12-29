/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <folly/FileUtil.h>
#include <folly/json/json.h>
#include <folly/testing/TestUtil.h>
#include <glog/logging.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#define Config_TEST_FRIENDS FRIEND_TEST(ConfigTest, PopulateInternalDb);

#include <openr/common/Constants.h>
#include <openr/common/MplsUtil.h>
#include <openr/config/Config.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/utils/Utils.h>

#include <thrift/lib/cpp2/protocol/Serializer.h>

namespace {

openr::thrift::KvstoreFloodRate
getFloodRate() {
  openr::thrift::KvstoreFloodRate floodrate;
  floodrate.flood_msg_per_sec() = 1;
  floodrate.flood_msg_burst_size() = 1;
  return floodrate;
}

openr::thrift::AreaConfig
getAreaConfig(const std::string& areaId) {
  openr::thrift::AreaConfig area;
  area.area_id() = areaId;
  area.include_interface_regexes()->emplace_back("fboss.*");
  area.neighbor_regexes()->emplace_back("rsw.*");
  return area;
}

const std::string myArea = "myArea";

openr::thrift::FabricConfig
makeFabricConfig(
    const std::string& fabricName = "bbf01.dfw",
    const std::vector<std::string>& leafRegexes = {"eb01-ld\\d{3}\\.dfw1"},
    const std::vector<std::string>& spineRegexes = {"eb01-sp\\d{3}\\.dfw1"},
    const std::vector<std::string>& controlRegexes = {"eb01-lc\\d{3}\\.dfw1"},
    const std::vector<std::string>& interfaceRegexes = {"port-channel10\\d{3}"},
    const std::vector<std::string>& fabricPrefixes = {"1::1/128", "2::/64"}) {
  openr::thrift::FabricConfig fabricConfig;
  fabricConfig.fabric_name() = fabricName;
  fabricConfig.fabric_prefixes() = fabricPrefixes;
  fabricConfig.fabric_leaf_regexes() = leafRegexes;
  fabricConfig.fabric_spine_regexes() = spineRegexes;
  fabricConfig.fabric_control_regexes() = controlRegexes;
  fabricConfig.fabric_interface_regexes() = interfaceRegexes;
  return fabricConfig;
}

} // namespace

namespace openr {

class ConfigTestFixture : public ::testing::Test {
 public:
  void
  SetUp() override {
    validConfig_ = getBasicOpenrConfig();

    auto jsonSerializer = apache::thrift::SimpleJSONSerializer();
    try {
      jsonSerializer.serialize(validConfig_, &validConfigStr_);
    } catch (const std::exception& ex) {
      LOG(ERROR) << "Could not serialize config: " << folly::exceptionStr(ex);
    }

    folly::writeFileAtomic(validConfigFile_.path().string(), validConfigStr_);
  }

 protected:
  thrift::OpenrConfig validConfig_;
  std::string validConfigStr_;
  folly::test::TemporaryFile validConfigFile_;
};

TEST_F(ConfigTestFixture, ConstructFromFile) {
  EXPECT_NO_THROW(Config(validConfigFile_.path().string()));

  // thrift format error
  {
    folly::dynamic invalidConfig;
    invalidConfig = folly::parseJson(validConfigStr_);
    invalidConfig["areas"] = "This should be a vector";
    LOG(INFO) << invalidConfig;

    folly::test::TemporaryFile invalidConfigFile;
    folly::writeFileAtomic(
        invalidConfigFile.path().string(), folly::toJson(invalidConfig));
    EXPECT_ANY_THROW(Config(invalidConfigFile.path().string()));
  }
}

TEST(ConfigTest, PopulateAreaConfig) {
  // area

  // duplicate area id
  {
    auto confInvalidArea = getBasicOpenrConfig();
    confInvalidArea.areas()->emplace_back(getAreaConfig("1"));
    confInvalidArea.areas()->emplace_back(getAreaConfig("1"));
    EXPECT_THROW((Config(confInvalidArea)), std::invalid_argument);
  }
  // cannot find policy definition for area policy
  {
    auto confInvalidAreaPolicy = getBasicOpenrConfig();
    auto areaConfig = getAreaConfig("1");
    areaConfig.import_policy_name() = "BLA";
    confInvalidAreaPolicy.areas()->emplace_back(std::move(areaConfig));
    EXPECT_THROW((Config(confInvalidAreaPolicy)), std::invalid_argument);
  }

  // use_latency_metric requires use_rtt_metric = false
  {
    auto areaConfig = getAreaConfig("1");
    areaConfig.use_latency_metric() = true;
    auto confLatency = getBasicOpenrConfig();
    confLatency.areas()->emplace_back(areaConfig);

    confLatency.link_monitor_config()->use_rtt_metric() = true;
    EXPECT_THROW((Config(confLatency)), std::invalid_argument);

    confLatency.link_monitor_config()->use_rtt_metric() = false;
    EXPECT_NO_THROW((Config(confLatency)));

    areaConfig.use_latency_metric() = false;
    auto confLatencyOff = getBasicOpenrConfig();
    confLatencyOff.areas()->emplace_back(areaConfig);
    confLatencyOff.link_monitor_config()->use_rtt_metric() = true;
    EXPECT_NO_THROW((Config(confLatencyOff)));
  }

  // per-area soft-drained node increment must be > 0
  {
    auto areaConfig = getAreaConfig("1");
    for (const int32_t invalidIncrement : {0, -1}) {
      areaConfig.softdrained_node_increment() = invalidIncrement;
      auto confInvalidIncrement = getBasicOpenrConfig();
      confInvalidIncrement.areas()->emplace_back(areaConfig);
      EXPECT_THROW((Config(confInvalidIncrement)), std::invalid_argument);
    }

    areaConfig.softdrained_node_increment() = 1;
    auto confValidIncrement = getBasicOpenrConfig();
    confValidIncrement.areas()->emplace_back(areaConfig);
    EXPECT_NO_THROW((Config(confValidIncrement)));
  }

  // non-empty interface regex
  {
    openr::thrift::AreaConfig areaConfig;
    areaConfig.area_id() = myArea;
    areaConfig.include_interface_regexes()->emplace_back("iface.*");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto confValidArea = getBasicOpenrConfig("node-1", vec);
    EXPECT_NO_THROW((Config(confValidArea)));
  }

  // non-empty neighbor regexes
  {
    openr::thrift::AreaConfig areaConfig;
    areaConfig.area_id() = myArea;
    areaConfig.neighbor_regexes()->emplace_back("fsw.*");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto confValidArea = getBasicOpenrConfig("node-1", vec);
    EXPECT_NO_THROW((Config(confValidArea)));
  }

  // non-empty neighbor and interface regexes
  {
    openr::thrift::AreaConfig areaConfig;
    areaConfig.area_id() = myArea;
    areaConfig.include_interface_regexes()->emplace_back("iface.*");
    areaConfig.neighbor_regexes()->emplace_back("fsw.*");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto confValidArea = getBasicOpenrConfig("node-1", vec);
    EXPECT_NO_THROW((Config(confValidArea)));
  }

  {
    openr::thrift::AreaConfig areaConfig;
    areaConfig.area_id() = myArea;
    areaConfig.include_interface_regexes()->emplace_back("iface.*");
    areaConfig.neighbor_regexes()->emplace_back("fsw.*");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto confValidArea = getBasicOpenrConfig("node-1", vec);
    Config cfg = Config(confValidArea);
    // default area and domain area
    EXPECT_EQ(cfg.getAreas().size(), 1);
    EXPECT_TRUE(cfg.getAreas().contains(myArea));
    EXPECT_FALSE(cfg.getAreas().contains("1"));
  }

  // invalid include_interface_regexes
  {
    openr::thrift::AreaConfig areaConfig;
    areaConfig.area_id() = myArea;
    areaConfig.include_interface_regexes()->emplace_back("[0-9]++");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto conf = getBasicOpenrConfig("node-1", vec);
    EXPECT_THROW(auto c = Config(conf), std::invalid_argument);
  }
  //  invalid exclude_interface_regexes
  {
    openr::thrift::AreaConfig areaConfig;
    *areaConfig.area_id() = myArea;
    areaConfig.exclude_interface_regexes()->emplace_back("boom\\");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto conf = getBasicOpenrConfig("node-1", vec);
    EXPECT_THROW(auto c = Config(conf), std::invalid_argument);
  }
  //  invalid redistribute_interface_regexes
  {
    openr::thrift::AreaConfig areaConfig;
    areaConfig.area_id() = myArea;
    areaConfig.redistribute_interface_regexes()->emplace_back("*");
    std::vector<openr::thrift::AreaConfig> vec = {areaConfig};
    auto conf = getBasicOpenrConfig("node-1", vec);
    EXPECT_THROW(auto c = Config(conf), std::invalid_argument);
  }
}

TEST(ConfigTest, AreaConfiguration) {
  openr::thrift::AreaConfig areaConfig;
  areaConfig.area_id() = "myArea";
  areaConfig.include_interface_regexes()->emplace_back("iface.*");
  areaConfig.exclude_interface_regexes()->emplace_back(".*400.*");
  areaConfig.exclude_interface_regexes()->emplace_back(".*450.*");
  areaConfig.redistribute_interface_regexes()->emplace_back("loopback1");
  areaConfig.neighbor_regexes()->emplace_back("fsw.*");
  Config cfg{getBasicOpenrConfig("node-1", {areaConfig})};

  auto const& areaConf = cfg.getAreas().at("myArea");
  EXPECT_TRUE(areaConf.shouldPeerWithNeighbor("fsw001"));
  EXPECT_FALSE(areaConf.shouldPeerWithNeighbor("rsw001"));
  EXPECT_FALSE(areaConf.shouldPeerWithNeighbor(""));

  EXPECT_TRUE(areaConf.shouldDiscoverOnIface("iface20"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("iface400"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("iface450"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("loopback1"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface(""));

  EXPECT_TRUE(areaConf.shouldRedistributeIface("loopback1"));
  EXPECT_FALSE(areaConf.shouldRedistributeIface("loopback10"));
  EXPECT_FALSE(areaConf.shouldRedistributeIface("iface450"));
  EXPECT_FALSE(areaConf.shouldRedistributeIface(""));
}

TEST(ConfigTest, EbbInterfaceConfiguration) {
  openr::thrift::AreaConfig areaConfig;
  areaConfig.area_id() = "myArea";
  areaConfig.include_interface_regexes()->emplace_back("po1000[0-9]{1}");
  areaConfig.include_interface_regexes()->emplace_back("po[0-9]{4}");
  areaConfig.include_interface_regexes()->emplace_back("po[0-9]{6}");
  Config cfg{getBasicOpenrConfig("node-1", {areaConfig})};

  auto const& areaConf = cfg.getAreas().at("myArea");

  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("po1"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("po12"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("po123"));
  EXPECT_TRUE(areaConf.shouldDiscoverOnIface("po1234"));
  for (int i = 0; i < 10; ++i) {
    std::string interfaceName = fmt::format("po1000{}", i);
    EXPECT_TRUE(areaConf.shouldDiscoverOnIface(interfaceName));
  }
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("po10010"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("po12345"));
  EXPECT_TRUE(areaConf.shouldDiscoverOnIface("po123456"));
  EXPECT_FALSE(areaConf.shouldDiscoverOnIface("po1234567"));
}

TEST(ConfigTest, PopulateInternalDb) {
  // RibPolicy
  {
    auto conf = getBasicOpenrConfig();
    conf.enable_rib_policy() = true;
    EXPECT_TRUE(Config(conf).isRibPolicyEnabled());
  }

  // kvstore

  // flood_msg_per_sec <= 0
  {
    auto confInvalidFloodMsgPerSec = getBasicOpenrConfig();
    confInvalidFloodMsgPerSec.kvstore_config()->flood_rate() = getFloodRate();
    confInvalidFloodMsgPerSec.kvstore_config()
        ->flood_rate()
        ->flood_msg_per_sec() = 0;
    EXPECT_THROW((Config(confInvalidFloodMsgPerSec)), std::out_of_range);
  }
  // flood_msg_burst_size <= 0
  {
    auto confInvalidFloodMsgPerSec = getBasicOpenrConfig();
    confInvalidFloodMsgPerSec.kvstore_config()->flood_rate() = getFloodRate();
    confInvalidFloodMsgPerSec.kvstore_config()
        ->flood_rate()
        ->flood_msg_burst_size() = 0;
    EXPECT_THROW((Config(confInvalidFloodMsgPerSec)), std::out_of_range);
  }

  // Spark

  // Exception: neighbor_discovery_port <= 0 or > 65535
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->neighbor_discovery_port() = -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::out_of_range);

    confInvalidSpark.spark_config()->neighbor_discovery_port() = 65536;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::out_of_range);
  }

  // Exception: hello_time_s <= 0
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->hello_time_s() = -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::out_of_range);
  }

  // Exception: fastinit_hello_time_ms <= 0
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->fastinit_hello_time_ms() = -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::out_of_range);
  }

  // Exception: fastinit_hello_time_ms > hello_time_s
  {
    auto confInvalidSpark2 = getBasicOpenrConfig();
    confInvalidSpark2.spark_config()->fastinit_hello_time_ms() = 10000;
    confInvalidSpark2.spark_config()->hello_time_s() = 2;
    EXPECT_THROW(auto c = Config(confInvalidSpark2), std::invalid_argument);
  }

  // Exception: keepalive_time_s <= 0
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->keepalive_time_s() = -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::out_of_range);
  }

  // Exception: keepalive_time_s > hold_time_s
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->keepalive_time_s() = 10;
    confInvalidSpark.spark_config()->hold_time_s() = 5;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
  }

  // Exception: graceful_restart_time_s < 3 * keepalive_time_s
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->keepalive_time_s() = 10;
    confInvalidSpark.spark_config()->graceful_restart_time_s() = 20;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
  }

  /*
   * Exception step_detector_fast_window_size >= 0
   *           step_detector_slow_window_size >= 0
   *           step_detector_lower_threshold >= 0
   *           step_detector_upper_threshold >= 0
   */
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->step_detector_conf()->fast_window_size() =
        -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
    confInvalidSpark.spark_config()->step_detector_conf()->slow_window_size() =
        -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
    confInvalidSpark.spark_config()->step_detector_conf()->lower_threshold() =
        -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
    confInvalidSpark.spark_config()->step_detector_conf()->upper_threshold() =
        -1;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
  }

  /*
   * Exception step_detector_fast_window_size > step_detector_slow_window_size
   *           step_detector_lower_threshold > step_detector_upper_threshold
   */
  {
    auto confInvalidSpark = getBasicOpenrConfig();
    confInvalidSpark.spark_config()->step_detector_conf()->fast_window_size() =
        10;
    confInvalidSpark.spark_config()->step_detector_conf()->slow_window_size() =
        5;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);

    confInvalidSpark.spark_config()->step_detector_conf()->upper_threshold() =
        5;
    confInvalidSpark.spark_config()->step_detector_conf()->lower_threshold() =
        10;
    EXPECT_THROW(auto c = Config(confInvalidSpark), std::invalid_argument);
  }

  // Monitor

  // Exception monitor_max_event_log >= 0
  {
    auto confInvalidMon = getBasicOpenrConfig();
    confInvalidMon.monitor_config()->max_event_log() = -1;
    EXPECT_THROW(auto c = Config(confInvalidMon), std::out_of_range);
  }

  // link monitor

  // linkflap_initial_backoff_ms < 0
  {
    auto confInvalidLm = getBasicOpenrConfig();
    confInvalidLm.link_monitor_config()->linkflap_initial_backoff_ms() = -1;
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // linkflap_max_backoff_ms < 0
  {
    auto confInvalidLm = getBasicOpenrConfig();
    confInvalidLm.link_monitor_config()->linkflap_max_backoff_ms() = -1;
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // linkflap_initial_backoff_ms > linkflap_max_backoff_ms
  {
    auto confInvalidLm = getBasicOpenrConfig();
    confInvalidLm.link_monitor_config()->linkflap_initial_backoff_ms() = 360000;
    confInvalidLm.link_monitor_config()->linkflap_max_backoff_ms() = 300000;
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // static_interface_metrics: metric == 0
  {
    auto confInvalidLm = getBasicOpenrConfig();
    openr::thrift::InterfaceMetricStatic staticMetric;
    staticMetric.interface_regexes() = {"po3.*"};
    staticMetric.metric() = 0;
    confInvalidLm.link_monitor_config()->static_interface_metrics() = {
        staticMetric};
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // static_interface_metrics: metric < 0
  {
    auto confInvalidLm = getBasicOpenrConfig();
    openr::thrift::InterfaceMetricStatic staticMetric;
    staticMetric.interface_regexes() = {"po3.*"};
    staticMetric.metric() = -1;
    confInvalidLm.link_monitor_config()->static_interface_metrics() = {
        staticMetric};
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // static_interface_metrics: valid metric > 0
  {
    auto confValidLm = getBasicOpenrConfig();
    openr::thrift::InterfaceMetricStatic staticMetric;
    staticMetric.interface_regexes() = {"po3.*"};
    staticMetric.metric() = 10;
    confValidLm.link_monitor_config()->static_interface_metrics() = {
        staticMetric};
    EXPECT_NO_THROW((Config(confValidLm)));
  }
  // static_interface_metrics: max_metric <= 0
  {
    auto confInvalidLm = getBasicOpenrConfig();
    openr::thrift::InterfaceMetricStatic staticMetric;
    staticMetric.interface_regexes() = {"po3.*"};
    staticMetric.metric() = 10;
    staticMetric.max_metric() = 0;
    confInvalidLm.link_monitor_config()->static_interface_metrics() = {
        staticMetric};
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // static_interface_metrics: metric > max_metric
  {
    auto confInvalidLm = getBasicOpenrConfig();
    openr::thrift::InterfaceMetricStatic staticMetric;
    staticMetric.interface_regexes() = {"po3.*"};
    staticMetric.metric() = 200;
    staticMetric.max_metric() = 100;
    confInvalidLm.link_monitor_config()->static_interface_metrics() = {
        staticMetric};
    EXPECT_THROW(auto c = Config(confInvalidLm), std::out_of_range);
  }
  // static_interface_metrics: valid metric and max_metric > 0
  {
    auto confValidLm = getBasicOpenrConfig();
    openr::thrift::InterfaceMetricStatic staticMetric;
    staticMetric.interface_regexes() = {"po3.*"};
    staticMetric.metric() = 10;
    staticMetric.max_metric() = 100;
    confValidLm.link_monitor_config()->static_interface_metrics() = {
        staticMetric};
    EXPECT_NO_THROW((Config(confValidLm)));
  }

  // watchdog

  // watchdog enabled with empty watchdog_config
  {
    auto confInvalid = getBasicOpenrConfig();
    confInvalid.enable_watchdog() = true;
    EXPECT_THROW((Config(confInvalid)), std::invalid_argument);
  }

  // FIB route deletion
  {
    auto conf = getBasicOpenrConfig();
    conf.route_delete_delay_ms() = -1;
    EXPECT_THROW((Config(conf)), std::invalid_argument);

    conf.route_delete_delay_ms() = 0;
    EXPECT_NO_THROW((Config(conf)));

    conf.route_delete_delay_ms() = 1000;
    EXPECT_NO_THROW((Config(conf)));
  }
}

TEST(ConfigTest, SoftdrainConfigTest) {
  auto tConfig = getBasicOpenrConfig();
  tConfig.enable_soft_drain() = true;

  // no soft-drained flag
  auto config = Config(tConfig);
  EXPECT_TRUE(config.isSoftdrainEnabled());
}

TEST(ConfigTest, GeneralGetter) {
  // config without bgp peering
  {
    auto tConfig = getBasicOpenrConfig(
        "node-1",
        {}, /* area config */
        true /* enableV4 */,
        false /* dryrun */,
        true /* enableV4OverV6Nexthop */);
    auto config = Config(tConfig);

    // getNodeName
    EXPECT_EQ("node-1", config.getNodeName());

    // getAreaIds
    EXPECT_EQ(1, config.getAreas().size());
    EXPECT_TRUE(config.getAreas().contains(kTestingAreaName.t));

    // enable_v4
    EXPECT_TRUE(config.isV4Enabled());
    // enable_best_route_selection
    EXPECT_FALSE(config.isBestRouteSelectionEnabled());
    // enable_v4_over_v6_nexthop
    EXPECT_TRUE(config.isV4OverV6NexthopEnabled());
    // enable_soft_drain
    EXPECT_TRUE(config.isSoftdrainEnabled());

    // getSparkConfig
    EXPECT_EQ(*tConfig.spark_config(), config.getSparkConfig());
  }

  // config without bgp peering and only for v4_over_v6_nexthop
  {
    auto tConfig = getBasicOpenrConfig(
        "node-1",
        {} /* area config */,
        true /* enable v4 */,
        true /* dryrun */,
        true /* enableV4OverV6Nexthop */);
    auto config = Config(tConfig);

    // enable_v4_over_v6_nexthop
    EXPECT_TRUE(config.isV4OverV6NexthopEnabled());
  }

  // config with watchdog
  {
    auto tConfig = getBasicOpenrConfig("fsw001");
    tConfig.enable_watchdog() = true;
    const auto& watchdogConf = thrift::WatchdogConfig();
    tConfig.watchdog_config() = watchdogConf;

    auto config = Config(tConfig);

    EXPECT_TRUE(config.isWatchdogEnabled());
    EXPECT_EQ(watchdogConf, config.getWatchdogConfig());
  }
}

TEST(ConfigTest, KvstoreGetter) {
  auto tConfig = getBasicOpenrConfig();
  auto config = Config(tConfig);
  const auto& kvstoreConf = thrift::KvstoreConfig();

  // getKvStoreConfig
  EXPECT_EQ(kvstoreConf, config.getKvStoreConfig());

  // getKvStoreKeyTtl
  EXPECT_EQ(std::chrono::milliseconds(300000), config.getKvStoreKeyTtl());
}

TEST(ConfigTest, LinkMonitorGetter) {
  auto tConfig = getBasicOpenrConfig();
  // set empty area list to see doamin get converted to area
  tConfig.areas().emplace();
  auto config = Config(tConfig);

  /*
   * check to see the link monitor options got converted to an area config
   * with domainName
   */
  auto const& domainNameArea =
      config.getAreas().at(Constants::kDefaultArea.toString());
  EXPECT_FALSE(domainNameArea.shouldDiscoverOnIface("eth0"));

  EXPECT_FALSE(domainNameArea.shouldRedistributeIface("eth0"));
}

TEST(ConfigTest, ToThriftKvStoreConfig) {
  auto tConfig = getBasicOpenrConfig();
  auto config = Config(tConfig);

  EXPECT_NO_THROW(config.toThriftKvStoreConfig());

  /*
   * enable_flood_pub_pre_compression is optional; when unset the effective
   * default is false (value_or(false) in Config::toThriftKvStoreConfig), and an
   * explicit value is plumbed through OpenrConfig::KvstoreConfig ->
   * KvStore.thrift KvStoreConfig.
   */
  EXPECT_FALSE(
      *config.toThriftKvStoreConfig().enable_flood_pub_pre_compression());

  auto tConfigEnabled = getBasicOpenrConfig();
  tConfigEnabled.kvstore_config()->enable_flood_pub_pre_compression() = true;
  auto configEnabled = Config(tConfigEnabled);
  EXPECT_TRUE(*configEnabled.toThriftKvStoreConfig()
                   .enable_flood_pub_pre_compression());
}

TEST(ConfigTest, FloodMemBudgetKnobs) {
  /*
   * Both knobs are optional and are deliberately left unset when absent, so
   * that KvStoreParams is the single place the Constants fallback is applied.
   */
  auto tConfig = getBasicOpenrConfig();
  auto config = Config(tConfig);
  const auto defaulted = config.toThriftKvStoreConfig();
  EXPECT_FALSE(defaulted.flood_mem_budget_bytes().has_value());
  EXPECT_FALSE(defaulted.flood_drain_reconcile_threshold_ms().has_value());

  /*
   * An explicit value is plumbed through OpenrConfig::KvstoreConfig ->
   * KvStore.thrift KvStoreConfig.
   */
  auto tConfigSet = getBasicOpenrConfig();
  tConfigSet.kvstore_config()->flood_mem_budget_bytes() = 4096;
  tConfigSet.kvstore_config()->flood_drain_reconcile_threshold_ms() = 10000;
  auto configSet = Config(tConfigSet);
  const auto plumbed = configSet.toThriftKvStoreConfig();
  EXPECT_EQ(4096, *plumbed.flood_mem_budget_bytes());
  EXPECT_EQ(10000, *plumbed.flood_drain_reconcile_threshold_ms());
}

TEST(ConfigTest, FloodMemBudgetKnobsRejectUnsafeValues) {
  /*
   * A zero/negative budget is not "unlimited" -- it latches flooding off
   * permanently (every publication defers, every drain early-returns), so the
   * config must be rejected rather than silently blackholing the area.
   */
  auto tConfigZeroBudget = getBasicOpenrConfig();
  tConfigZeroBudget.kvstore_config()->flood_mem_budget_bytes() = 0;
  EXPECT_THROW((Config(tConfigZeroBudget)), std::out_of_range);

  auto tConfigNegBudget = getBasicOpenrConfig();
  tConfigNegBudget.kvstore_config()->flood_mem_budget_bytes() = -1;
  EXPECT_THROW((Config(tConfigNegBudget)), std::out_of_range);

  /*
   * A reconcile threshold at or below the flood RPC timeout makes wedge
   * recovery fire on healthy traffic, so the floor is 2x that timeout. Reject
   * anything under it -- including a value that clears the raw RPC timeout but
   * leaves no margin for timer granularity and evb scheduling latency.
   */
  const auto minReconcileThresholdMs =
      2 * Constants::kServiceProcTimeout.count();

  auto tConfigShortThreshold = getBasicOpenrConfig();
  tConfigShortThreshold.kvstore_config()->flood_drain_reconcile_threshold_ms() =
      Constants::kServiceProcTimeout.count() + 1;
  EXPECT_THROW((Config(tConfigShortThreshold)), std::out_of_range);

  auto tConfigBelowFloor = getBasicOpenrConfig();
  tConfigBelowFloor.kvstore_config()->flood_drain_reconcile_threshold_ms() =
      minReconcileThresholdMs - 1;
  EXPECT_THROW((Config(tConfigBelowFloor)), std::out_of_range);

  // The floor itself is accepted.
  auto tConfigValid = getBasicOpenrConfig();
  tConfigValid.kvstore_config()->flood_mem_budget_bytes() = 1;
  tConfigValid.kvstore_config()->flood_drain_reconcile_threshold_ms() =
      minReconcileThresholdMs;
  EXPECT_NO_THROW((Config(tConfigValid)));
}

TEST(ConfigTest, FibRouteUpdateCoalescingKnob) {
  /*
   * Optional (no thrift default): unset unless a config explicitly sets it, so
   * the effective value is false (coalescing enabled) via value_or(false) in
   * Main.cpp.
   */
  auto tConfig = getBasicOpenrConfig();
  auto config = Config(tConfig);
  EXPECT_FALSE(
      config.getConfig().disable_fib_route_update_coalescing().has_value());

  /*
   * An explicit value is preserved verbatim for per-scope (configerator)
   * blast-radius control.
   */
  auto tConfigKnob = getBasicOpenrConfig();
  tConfigKnob.disable_fib_route_update_coalescing() = true;
  auto configDisabled = Config(tConfigKnob);
  ASSERT_TRUE(configDisabled.getConfig()
                  .disable_fib_route_update_coalescing()
                  .has_value());
  EXPECT_TRUE(
      *configDisabled.getConfig().disable_fib_route_update_coalescing());

  tConfigKnob.disable_fib_route_update_coalescing() = false;
  auto configEnabled = Config(tConfigKnob);
  EXPECT_FALSE(
      *configEnabled.getConfig().disable_fib_route_update_coalescing());
}

TEST(ConfigTest, QueueCoalescingKnob) {
  /*
   * Optional (no thrift default): unset unless a config explicitly sets it, so
   * the effective value is false -- coalescing off until a scope opts in.
   */
  auto tConfig = getBasicOpenrConfig();
  auto config = Config(tConfig);
  EXPECT_FALSE(config.getConfig().enable_openr_queue_coalescing().has_value());
  EXPECT_FALSE(config.isQueueCoalescingEnabled());

  // An explicit value is honored verbatim for per-scope (configerator) rollout.
  auto tConfigKnob = getBasicOpenrConfig();
  tConfigKnob.enable_openr_queue_coalescing() = true;
  EXPECT_TRUE(Config(tConfigKnob).isQueueCoalescingEnabled());

  // ...and an explicit false rolls it back.
  tConfigKnob.enable_openr_queue_coalescing() = false;
  EXPECT_FALSE(Config(tConfigKnob).isQueueCoalescingEnabled());
}

TEST(ConfigTest, CtrlThriftServerLimitsKnob) {
  auto tConfig = getBasicOpenrConfig();
  EXPECT_FALSE(tConfig.enable_ctrl_thrift_server_limits().has_value());
  EXPECT_FALSE(Config(tConfig).isCtrlThriftServerLimitsEnabled());

  tConfig.enable_ctrl_thrift_server_limits() = true;
  EXPECT_TRUE(Config(tConfig).isCtrlThriftServerLimitsEnabled());

  tConfig.enable_ctrl_thrift_server_limits() = false;
  EXPECT_FALSE(Config(tConfig).isCtrlThriftServerLimitsEnabled());
}

TEST(ConfigTest, HealthValidatorKnob) {
  auto tConfig = getBasicOpenrConfig();
  auto config = Config(tConfig);
  EXPECT_FALSE(config.getConfig().enable_health_validator().has_value());
  EXPECT_FALSE(config.isHealthValidatorEnabled());

  auto tConfigKnob = getBasicOpenrConfig();
  tConfigKnob.enable_health_validator() = true;
  EXPECT_TRUE(Config(tConfigKnob).isHealthValidatorEnabled());

  tConfigKnob.enable_health_validator() = false;
  EXPECT_FALSE(Config(tConfigKnob).isHealthValidatorEnabled());
}

TEST(ConfigTest, NonDefaultVrfConfigGetter) {
  std::string mgmtVrf{"mgmtVrf"};
  thrift::ThriftServerConfig thrift_server_config;
  thrift_server_config.vrf_names() = {mgmtVrf};

  auto tConfig = getBasicOpenrConfig();
  tConfig.thrift_server() = thrift_server_config;

  // no soft-drained flag
  auto config = Config(tConfig);
  const auto vrfs = config.getNonDefaultVrfNames();
  EXPECT_EQ(1, vrfs.size());
  EXPECT_EQ(mgmtVrf, vrfs.front());
}

TEST(ConfigTest, DefaultVrfConfigGetter) {
  std::string defaultVrf{"defaultVrf"};
  thrift::ThriftServerConfig thrift_server_config;
  thrift_server_config.default_vrf_name() = defaultVrf;

  auto tConfig = getBasicOpenrConfig();
  tConfig.thrift_server() = thrift_server_config;

  // no soft-drained flag
  auto config = Config(tConfig);
  const auto vrf = config.getDefaultVrfName();
  EXPECT_EQ(defaultVrf, vrf);
}

TEST(ConfigTest, DefaultVrfConfigGetterUnsetValue) {
  thrift::ThriftServerConfig thrift_server_config;

  auto tConfig = getBasicOpenrConfig();
  tConfig.thrift_server() = thrift_server_config;

  // no soft-drained flag
  auto config = Config(tConfig);
  const auto vrf = config.getDefaultVrfName();
  EXPECT_EQ("", vrf);
}

TEST(ConfigTest, KvStorePeerPortGetter) {
  auto tConfig = getBasicOpenrConfig();
  EXPECT_EQ(std::nullopt, Config(tConfig).getKvStorePeerPort());

  constexpr int32_t kConfiguredPort{12028};
  tConfig.thrift_server()->kvstore_peer_port() = kConfiguredPort;
  EXPECT_EQ(kConfiguredPort, Config(tConfig).getKvStorePeerPort());
}

TEST(ConfigTest, CheckThriftServerConfig) {
  folly::test::TemporaryFile tempFile;
  auto existing_file = tempFile.path().string();
  auto non_existent_file = "/etc/x509_non_existent_file.pem";

  // Test with populated environment variables and invalid file in thrift
  {
    auto validConfig = getSecureOpenrConfig(existing_file, non_existent_file);
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    EXPECT_EQ(config.getSSLCaPath(), existing_file);
    EXPECT_EQ(config.getSSLCertPath(), existing_file);
    EXPECT_EQ(config.getSSLKeyPath(), existing_file);
  }

  // Test with invalid environment variables and  populated file in thrift
  {
    auto validConfig = getSecureOpenrConfig(non_existent_file, existing_file);
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    EXPECT_EQ(config.getSSLCaPath(), existing_file);
    EXPECT_EQ(config.getSSLCertPath(), existing_file);
    EXPECT_EQ(config.getSSLKeyPath(), existing_file);
  }

  // Test with empty environment variables and  populated file in thrift
  {
    auto validConfig = getSecureOpenrConfig(non_existent_file, existing_file);
    unsetenv("THRIFT_TLS_SRV_KEY");
    unsetenv("THRIFT_TLS_CL_CERT_PATH");
    unsetenv("THRIFT_TLS_SRV_CERT");
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    EXPECT_EQ(config.getSSLCaPath(), existing_file);
    EXPECT_EQ(config.getSSLCertPath(), existing_file);
    EXPECT_EQ(config.getSSLKeyPath(), existing_file);
  }

  // Test with populated environment variables and  populated file in thrift
  {
    folly::test::TemporaryFile tempFileThrift;
    auto tempFileThriftPath = tempFileThrift.path().string();
    auto validConfig = getSecureOpenrConfig(existing_file, tempFileThriftPath);
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    EXPECT_EQ(config.getSSLCaPath(), tempFileThriftPath);
    EXPECT_EQ(config.getSSLCertPath(), tempFileThriftPath);
    EXPECT_EQ(config.getSSLKeyPath(), tempFileThriftPath);
  }

  // Test with invalid environment variables and invalid file in thrift
  {
    auto validConfig =
        getSecureOpenrConfig(non_existent_file, non_existent_file);
    EXPECT_THROW((Config(validConfig)), std::invalid_argument);
  }

  // Test with empty environment variables and invalid file in thrift
  {
    auto validConfig =
        getSecureOpenrConfig(non_existent_file, non_existent_file);
    unsetenv("THRIFT_TLS_SRV_KEY");
    unsetenv("THRIFT_TLS_CL_CERT_PATH");
    unsetenv("THRIFT_TLS_SRV_CERT");
    EXPECT_THROW((Config(validConfig)), std::invalid_argument);
  }

  // Test with disabled thrift server
  {
    auto validConfig = getSecureOpenrConfig(non_existent_file, existing_file);
    validConfig.thrift_server()->enable_secure_thrift_server() = false;
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    EXPECT_EQ(config.getSSLCaPath(), "");
    EXPECT_EQ(config.getSSLCertPath(), "");
    EXPECT_EQ(config.getSSLKeyPath(), "");
  }

  // Test with  disabled environment variable fallback
  {
    folly::test::TemporaryFile tempFileThrift;
    auto tempFileThriftPath = tempFileThrift.path().string();
    auto validConfig =
        getSecureOpenrConfig(tempFileThriftPath, existing_file, false);
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    EXPECT_EQ(config.getSSLCaPath(), existing_file);
    EXPECT_EQ(config.getSSLCertPath(), existing_file);
    EXPECT_EQ(config.getSSLKeyPath(), existing_file);
  }

  // Test with  disabled environment variable fallback and unset env variables
  {
    folly::test::TemporaryFile tempFileThrift;
    auto tempFileThriftPath = tempFileThrift.path().string();
    auto validConfig =
        getSecureOpenrConfig(tempFileThriftPath, existing_file, false);
    EXPECT_NO_THROW((Config(validConfig)));

    auto config = Config(validConfig);
    unsetenv("THRIFT_TLS_SRV_KEY");
    unsetenv("THRIFT_TLS_CL_CERT_PATH");
    unsetenv("THRIFT_TLS_SRV_CERT");
    EXPECT_EQ(config.getSSLCaPath(), existing_file);
    EXPECT_EQ(config.getSSLCertPath(), existing_file);
    EXPECT_EQ(config.getSSLKeyPath(), existing_file);
  }
}

TEST(ConfigTest, FabricConfigBasicGetters) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);
  EXPECT_THAT(fabricConfig.getFabricName(), ::testing::Eq("bbf01.dfw"));

  const std::vector<std::string> expectedPrefixes = {"1::1/128", "2::/64"};
  EXPECT_THAT(
      fabricConfig.getFabricPrefixes(), ::testing::Eq(expectedPrefixes));
}

TEST(ConfigTest, FabricConfigNodeTypeClassification) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);

  // Leaf nodes
  EXPECT_THAT(fabricConfig.isLeaf("eb01-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isLeaf("eb01-ld099.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isSpine("eb01-ld002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isControl("eb01-ld002.dfw1"), ::testing::IsFalse());

  // Spine nodes
  EXPECT_THAT(fabricConfig.isSpine("eb01-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isSpine("eb01-sp099.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isLeaf("eb01-sp002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isControl("eb01-sp002.dfw1"), ::testing::IsFalse());

  // Control nodes
  EXPECT_THAT(fabricConfig.isControl("eb01-lc002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isControl("eb01-lc099.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isLeaf("eb01-lc002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isSpine("eb01-lc002.dfw1"), ::testing::IsFalse());

  // isFabric returns true for spine, leaf, and control; false for non-fabric
  EXPECT_THAT(fabricConfig.isFabric("eb01-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb01-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb01-lc002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb01-lc099.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("unknown-node"), ::testing::IsFalse());

  // Non-fabric nodes
  EXPECT_THAT(fabricConfig.isLeaf("eb01.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isSpine("eb01.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isControl("eb01.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isFabric("eb01.dfw1"), ::testing::IsFalse());
}

TEST(ConfigTest, FabricConfigAdjKeys) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);

  // Leaf adj keys
  EXPECT_THAT(
      fabricConfig.isLeafAdjKey("adj:eb01-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isLeafAdjKey("adj:eb01-sp002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isLeafAdjKey("adj:eb01-lc002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isLeafAdjKey("adj:unknown"), ::testing::IsFalse());

  // Spine adj keys
  EXPECT_THAT(
      fabricConfig.isSpineAdjKey("adj:eb01-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isSpineAdjKey("adj:eb01-ld002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isSpineAdjKey("adj:eb01-lc002.dfw1"), ::testing::IsFalse());

  // Control adj keys
  EXPECT_THAT(
      fabricConfig.isControlAdjKey("adj:eb01-lc002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isControlAdjKey("adj:eb01-ld002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isControlAdjKey("adj:eb01-sp002.dfw1"),
      ::testing::IsFalse());

  // Fabric adj keys (spine, leaf, or control)
  EXPECT_THAT(
      fabricConfig.isFabricAdjKey("adj:eb01-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricAdjKey("adj:eb01-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricAdjKey("adj:eb01-lc002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabricAdjKey("adj:unknown"), ::testing::IsFalse());

  // Keys with other prefixes should not match adj key checks
  EXPECT_THAT(
      fabricConfig.isLeafAdjKey("prefix:eb01-ld002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isSpineAdjKey("prefix:eb01-sp002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isControlAdjKey("prefix:eb01-lc002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isFabricAdjKey("prefix:eb01-ld002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isLeafAdjKey("abc:eb01-ld002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isSpineAdjKey("abc:eb01-sp002.dfw1"), ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isControlAdjKey("abc:eb01-lc002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isFabricAdjKey("abc:eb01-sp002.dfw1"), ::testing::IsFalse());
}

TEST(ConfigTest, FabricConfigPrefixKeys) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);

  // Leaf prefix keys
  EXPECT_THAT(
      fabricConfig.isLeafPrefixKey("prefix:eb01-ld002.dfw1:[10.0.0.0/8]"),
      ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isLeafPrefixKey("prefix:eb01-sp002.dfw1:[10.0.0.0/8]"),
      ::testing::IsFalse());

  // Spine prefix keys
  EXPECT_THAT(
      fabricConfig.isSpinePrefixKey("prefix:eb01-sp002.dfw1:[10.0.0.0/8]"),
      ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isSpinePrefixKey("prefix:eb01-ld002.dfw1:[10.0.0.0/8]"),
      ::testing::IsFalse());

  // Control prefix keys
  EXPECT_THAT(
      fabricConfig.isControlPrefixKey("prefix:eb01-lc002.dfw1:[10.0.0.0/8]"),
      ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isControlPrefixKey("prefix:eb01-ld002.dfw1:[10.0.0.0/8]"),
      ::testing::IsFalse());

  // Fabric prefix keys (spine, leaf, or control)
  EXPECT_THAT(
      fabricConfig.isFabricPrefixKey("prefix:eb01-ld002.dfw1:[10.0.0.0/8]"),
      ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricPrefixKey("prefix:eb01-sp002.dfw1:[10.0.0.0/8]"),
      ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricPrefixKey("prefix:eb01-lc002.dfw1:[10.0.0.0/8]"),
      ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricPrefixKey("prefix:unknown:[10.0.0.0/8]"),
      ::testing::IsFalse());

  /*
   * Keys with other prefixes should not match prefix key checks
   * This tests the early return in getNodeNameFromPrefixKey
   */
  EXPECT_THAT(
      fabricConfig.isLeafPrefixKey("adj:eb01-ld002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isSpinePrefixKey("adj:eb01-sp002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isControlPrefixKey("adj:eb01-lc002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isFabricPrefixKey("adj:eb01-ld002.dfw1"),
      ::testing::IsFalse());
}

TEST(ConfigTest, FabricConfigDrainStatusKeys) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);

  // The drain-status key for this fabric ("drainStatus:<fabricName>").
  EXPECT_THAT(
      fabricConfig.isFabricDrainStatusKey("drainStatus:bbf01.dfw"),
      ::testing::IsTrue());

  // A drain-status key for a different fabric is not this fabric's key.
  EXPECT_THAT(
      fabricConfig.isFabricDrainStatusKey("drainStatus:other.fabric"),
      ::testing::IsFalse());

  // Keys with other prefixes are not drain-status keys.
  EXPECT_THAT(
      fabricConfig.isFabricDrainStatusKey("adj:eb01-ld002.dfw1"),
      ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isFabricDrainStatusKey(
          "prefix:eb01-ld002.dfw1:[10.0.0.0/8]"),
      ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isFabricDrainStatusKey(""), ::testing::IsFalse());
}

TEST(ConfigTest, FabricConfigInterface) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);

  // Fabric internal interfaces
  EXPECT_THAT(
      fabricConfig.isFabricInterface("port-channel10001"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricInterface("port-channel10999"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricInterface("port-channel10123"), ::testing::IsTrue());
  EXPECT_THAT(
      fabricConfig.isFabricInterface("port-channel1001"), ::testing::IsFalse());
  EXPECT_THAT(
      fabricConfig.isFabricInterface("port-channel20001"),
      ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isFabricInterface("lo0"), ::testing::IsFalse());
  EXPECT_THAT(fabricConfig.isFabricInterface(""), ::testing::IsFalse());
}

TEST(ConfigTest, FabricConfigMultipleRegexPatterns) {
  thrift::FabricConfig thriftConfig = makeFabricConfig(
      "bbf01.dfw",
      {"eb0\\d-ld.*", "eb1\\d-ld.*"},
      {"eb0\\d-sp.*", "eb1\\d-sp.*"},
      {"eb0\\d-lc.*", "eb1\\d-lc.*"});
  FabricConfig fabricConfig(thriftConfig);

  // Both leaf patterns match
  EXPECT_THAT(fabricConfig.isLeaf("eb01-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isLeaf("eb12-ld002.dfw1"), ::testing::IsTrue());

  // Both spine patterns match
  EXPECT_THAT(fabricConfig.isSpine("eb01-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isSpine("eb12-sp002.dfw1"), ::testing::IsTrue());

  // Both control patterns match
  EXPECT_THAT(fabricConfig.isControl("eb01-lc002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isControl("eb12-lc002.dfw1"), ::testing::IsTrue());

  // isFabric covers leaf, spine, and control patterns
  EXPECT_THAT(fabricConfig.isFabric("eb01-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb12-ld002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb01-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb12-sp002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb01-lc002.dfw1"), ::testing::IsTrue());
  EXPECT_THAT(fabricConfig.isFabric("eb12-lc002.dfw1"), ::testing::IsTrue());
}

TEST(ConfigTest, NoFabricConfigInConfig) {
  // Config without fabric_config should have no FabricConfig
  Config config(getBasicOpenrConfig());
  EXPECT_THAT(config.getFabricConfig().has_value(), ::testing::IsFalse());
}

TEST(ConfigTest, FabricConfigInConfig) {
  openr::thrift::OpenrConfig conf = getBasicOpenrConfig();
  conf.fabric_config() = makeFabricConfig();

  Config config(conf);
  ASSERT_THAT(config.getFabricConfig().has_value(), ::testing::IsTrue());
  EXPECT_THAT(
      config.getFabricConfig()->getFabricName(), ::testing::Eq("bbf01.dfw"));
}

TEST(ConfigTest, FabricConfigMalformedKey) {
  thrift::FabricConfig thriftConfig = makeFabricConfig();
  FabricConfig fabricConfig(thriftConfig);

  for (const auto& malformedKey :
       {"",
        "prefix:[123]",
        "adj:[123]",
        "adj:",
        "prefix:",
        ":eb01-ld002.dfw1",
        "adjeb01-ld002.dfw1",
        "adj::",
        "prefix::",
        "random-string"}) {
    // Malformed key should not match any prefix key checks
    EXPECT_THAT(fabricConfig.isFabric(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(fabricConfig.isControl(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(fabricConfig.isLeaf(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(fabricConfig.isSpine(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);

    EXPECT_THAT(fabricConfig.isFabricAdjKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(
        fabricConfig.isControlAdjKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(fabricConfig.isLeafAdjKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(fabricConfig.isSpineAdjKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);

    EXPECT_THAT(
        fabricConfig.isLeafPrefixKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(
        fabricConfig.isSpinePrefixKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(
        fabricConfig.isControlPrefixKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(
        fabricConfig.isFabricPrefixKey(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
    EXPECT_THAT(
        fabricConfig.isFabricInterface(malformedKey), ::testing::IsFalse())
        << fmt::format("key: {}", malformedKey);
  }
}

} // namespace openr
