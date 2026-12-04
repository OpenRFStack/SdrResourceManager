/*
========================================================================
Project: OpenRFStack
Author:  Brendan Michaud
Year:    2026
Part of OpenRFStack (https://github.com/OpenRFStack)

Licensed under the Personal Use License.
Do not use for commercial, organizational, or military purposes.
Contact author for permission: https://github.com/OpenRFStack
========================================================================
*/
// Structured fuzzing of the request path (RM-108): valid requests of every
// type are mutated (keys dropped, values replaced by other JSON types, by
// extreme / negative / non-finite numbers, huge strings and arrays) and run
// through MessageCodec::decode() and ResourceManager::tryAccept() on fake
// radios. Requests come from the broker, i.e. from any client: none may
// crash the RM, trip ASan/UBSan, or hang admission. Deterministic (fixed
// seed); SRM_FUZZ_ITERS overrides the iteration count.
#include "FakeSoapyControl.hpp"
#include "ResourceManager.hpp"
#include "sdr/MessageCodec.hpp"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <limits>
#include <random>
#include <string>
#include <vector>

using namespace sdr;
using json = nlohmann::json;
using namespace std::chrono;

namespace
{
int64_t nowMs()
{
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

AppConfig fuzzCfg()
{
    AppConfig cfg;
    cfg.policy.max_concurrent_tasks    = 32;
    cfg.policy.guard_band_hz           = 200e3;
    cfg.policy.usable_bw_fraction      = 0.80;
    cfg.policy.default_task_timeout_ms = 60'000;
    cfg.policy.udp_port_pool_start     = 48'000;
    cfg.policy.udp_port_pool_end       = 48'199;
    cfg.policy.iq_packet_samples       = 128;
    cfg.policy.heartbeat_interval_ms   = 10'000;
    for (int i = 0; i < 3; ++i)
    {
        DeviceConfig dc;
        dc.id                       = "fake-" + std::to_string(i);
        dc.driver                   = "fake";
        dc.uri                      = "fake";
        dc.label                    = dc.id;
        dc.streaming_source_ip      = "127.0.0.1";
        dc.coherency_group          = i < 2 ? "grp" : "solo";
        dc.caps.rx_channels         = 2;
        dc.caps.tx_channels         = 0;
        dc.caps.freq_min_hz         = 70e6;
        dc.caps.freq_max_hz         = 6e9;
        dc.caps.bandwidth_max_hz    = 56e6;
        dc.caps.sample_rate_max_sps = 61.44e6;
        cfg.devices.push_back(dc);
    }
    return cfg;
}

std::vector<json> seeds()
{
    const int64_t t0   = nowMs() + 300;
    json          base = {{"schema_version", "2.0"},
                          {"request_id", "fz"},
                          {"rank", 1},
                          {"streaming", {{"dest_ip", "127.0.0.1"}}}};
    auto          rf   = [](double cf, double bw, double sr, int rx)
    {
        return json{{"center_freq_hz", cf},
                    {"bandwidth_hz", bw},
                    {"sample_rate_sps", sr},
                    {"rx_count", rx}};
    };
    std::vector<json> v;
    json              j;

    j              = base;
    j["msg_type"]  = "TASK_REQUEST_CONTINUOUS";
    j["task_type"] = "NARROWBAND";
    j["schedule"]  = {{"mode", "CONTINUOUS"}};
    j["rf"]        = rf(100e6, 200e3, 1e6, 1);
    v.push_back(j);

    j              = base;
    j["msg_type"]  = "TASK_REQUEST_IMMEDIATE";
    j["task_type"] = "NARROWBAND";
    j["schedule"]  = {{"mode", "IMMEDIATE"}, {"duration_ms", 200}};
    j["rf"]        = rf(433.92e6, 1e6, 2e6, 1);
    v.push_back(j);

    j              = base;
    j["msg_type"]  = "TASK_REQUEST_SCHEDULED";
    j["task_type"] = "WIDEBAND";
    j["schedule"]  = {
        {"mode", "SCHEDULED"}, {"start_time_epoch_ms", t0}, {"end_time_epoch_ms", t0 + 300}};
    j["rf"] = rf(915e6, 4e6, 5e6, 1);
    v.push_back(j);

    j                = base;
    j["msg_type"]    = "TASK_REQUEST_SCAN";
    j["task_type"]   = "SCAN";
    j["schedule"]    = {{"mode", "CONTINUOUS"}};
    j["rf"]          = rf(100e6, 1.6e6, 2e6, 1);
    j["scan_params"] = {{"repeat", false},
                        {"entries",
                         {{{"center_freq_hz", 100e6},
                           {"bandwidth_hz", 1.6e6},
                           {"sample_rate_sps", 2e6},
                           {"dwell_ms", 5}},
                          {{"center_freq_hz", 433e6},
                           {"bandwidth_hz", 1.6e6},
                           {"sample_rate_sps", 2e6},
                           {"dwell_ms", 5}}}}};
    v.push_back(j);

    j              = base;
    j["msg_type"]  = "TASK_REQUEST_TRIGGERED";
    j["task_type"] = "TRIGGERED";
    j["schedule"]  = {{"mode", "IMMEDIATE"}, {"duration_ms", 200}};
    j["rf"]        = rf(150e6, 1e6, 2e6, 1);
    j["trigger"]   = {{"type", "POWER_THRESHOLD"},
                      {"threshold_dbfs", -60.0},
                      {"pre_trigger_ms", 5},
                      {"post_trigger_ms", 5},
                      {"max_captures", 1}};
    v.push_back(j);

    j                          = base;
    j["msg_type"]              = "TASK_REQUEST_IMMEDIATE";
    j["task_type"]             = "NARROWBAND";
    j["schedule"]              = {{"mode", "IMMEDIATE"}, {"duration_ms", 200}};
    j["rf"]                    = rf(462e6, 1e6, 2e6, 4);
    j["rf"]["coherency_group"] = "grp";
    v.push_back(j);

    v.push_back({{"schema_version", "2.0"},
                 {"msg_type", "TASK_REQUEST_CALIBRATION"},
                 {"task_type", "CALIBRATION"},
                 {"request_id", "fz"},
                 {"rank", 2},
                 {"streaming", {{"dest_ip", "127.0.0.1"}}},
                 {"calibration",
                  {{"center_freq_hz", 300e6},
                   {"bandwidth_hz", 1e6},
                   {"sample_rate_sps", 2e6},
                   {"duration_ms", 100},
                   {"rx_count_per_device", 1},
                   {"coherency_group", "grp"},
                   {"devices", {"fake-0", "fake-1"}}}}});

    v.push_back({{"schema_version", "2.0"},
                 {"msg_type", "TASK_REQUEST_SNAPSHOT"},
                 {"task_type", "SNAPSHOT"},
                 {"request_id", "fz"},
                 {"snapshot",
                  {{"center_freq_hz", 915e6},
                   {"bandwidth_hz", 1e6},
                   {"sample_rate_sps", 1e6},
                   {"fft_size", 256},
                   {"n_averages", 2}}}});
    return v;
}

// Every value in the tree with its parent (nullptr for the root).
struct Node
{
    json* v;
    json* parent;
};

void collect(json& j, json* parent, std::vector<Node>& out)
{
    out.push_back({&j, parent});
    if (j.is_object() || j.is_array())
        for (auto& c : j)
            collect(c, &j, out);
}

json nastyValue(std::mt19937_64& g)
{
    static const double nums[] = {0.0,
                                  -1.0,
                                  -1e300,
                                  1e300,
                                  1e18,
                                  -9.2e18,
                                  9.3e18,
                                  std::numeric_limits<double>::min(),
                                  std::numeric_limits<double>::denorm_min(),
                                  0.5,
                                  1.0,
                                  2147483648.0,
                                  -2147483649.0,
                                  4294967296.0,
                                  65535.0,
                                  65536.0,
                                  70e6,
                                  6e9,
                                  61.44e6,
                                  1e-9};
    switch (g() % 12)
    {
        case 0:
            return nullptr;
        case 1:
            return g() % 2 == 0;
        case 2:
            return nums[g() % std::size(nums)];
        case 3:
            return (int64_t)(g() % 2 ? INT64_MAX : INT64_MIN);
        case 4:
            return (int64_t)((int64_t)(g() % 200'001) - 100'000);
        case 5:
            return std::string(g() % 2 ? 0 : 70'000, 'A');
        case 6:
            return "";
        case 7:
            return json::array();
        case 8:
            return json::object();
        case 9:
        {
            json a = json::array();
            for (int i = 0, n = (int)(g() % 8 == 0 ? 5000 : 3); i < n; ++i)
                a.push_back(json{{"center_freq_hz", 100e6 + i}, {"dwell_ms", 0}});
            return a;
        }
        case 10:
            return "fake-" + std::to_string(g() % 5);
        default:
            return (uint64_t)UINT64_MAX;
    }
}

json mutate(json j, std::mt19937_64& g)
{
    const int n = 1 + (int)(g() % 4);
    for (int k = 0; k < n; ++k)
    {
        std::vector<Node> nodes;
        collect(j, nullptr, nodes);
        const Node t = nodes[g() % nodes.size()];
        if (!t.parent)
            continue;  // keep the root an object
        if (g() % 4 == 0)
        {  // drop a key / element
            if (t.parent->is_object())
            {
                for (auto it = t.parent->begin(); it != t.parent->end(); ++it)
                    if (&*it == t.v)
                    {
                        t.parent->erase(it);
                        break;
                    }
            }
            else
                for (size_t i = 0; i < t.parent->size(); ++i)
                    if (&(*t.parent)[i] == t.v)
                    {
                        t.parent->erase(i);
                        break;
                    }
        }
        else
            *t.v = nastyValue(g);
    }
    return j;
}
}  // namespace

TEST(Fuzz, RM108_MutatedRequestsNeverCrashOrHangAdmission)
{
    FakeSoapy::reset();
    ResourceManager rm(
        fuzzCfg(),
        [](const TaskRecord&)
        {
        },
        [](const std::string&, const std::string&)
        {
        });
    ASSERT_EQ(rm.openDevices(), 3);

    const char*     e     = std::getenv("SRM_FUZZ_ITERS");
    const int       iters = e && *e ? std::atoi(e) : 800;
    const auto      seed  = seeds();
    std::mt19937_64 g(0x5eed1234);
    int             decoded = 0, accepted = 0, slowest_ms = 0;
    json            slowest;
    for (int i = 0; i < iters; ++i)
    {
        json m                 = mutate(seed[(size_t)i % seed.size()], g);
        m["request_id"]        = "fz-" + std::to_string(i);
        const std::string body = m.dump();
        auto              req  = MessageCodec::decode(body);
        if (!req)
            continue;
        ++decoded;
        if (req->msg_type.rfind("TASK_REQUEST_", 0) != 0)
            continue;
        const auto     t0 = steady_clock::now();
        SnapshotResult snap;
        auto           fut =
            std::async(std::launch::async,
                       [&]
                       {
                           return rm.tryAccept(
                               *req, req->msg_type == "TASK_REQUEST_SNAPSHOT" ? &snap : nullptr);
                       });
        // Snapshots capture up to 2^24 samples synchronously (16 s at 1 MS/s,
        // bounded by a deadline): only a real hang counts there.
        const auto limit = req->msg_type == "TASK_REQUEST_SNAPSHOT" ? seconds(300) : seconds(10);
        if (fut.wait_for(limit) != std::future_status::ready)
        {
            ADD_FAILURE() << "tryAccept hung on: " << body.substr(0, 600);
            std::fflush(nullptr);
            std::_Exit(1);  // the hung call still references rm
        }
        const TaskResponse r  = fut.get();
        const int          ms = (int)duration_cast<milliseconds>(steady_clock::now() - t0).count();
        if (ms > slowest_ms && req->msg_type != "TASK_REQUEST_SNAPSHOT")
        {
            slowest_ms = ms;
            slowest    = m;
        }
        if (r.accepted && !r.task_id.empty())
        {
            ++accepted;
            rm.stopTask(r.task_id, "fz-stop", "fuzz", /*async=*/false);
        }
    }
    std::printf("RM-108: %d mutants, %d decoded, %d accepted; slowest tryAccept %d ms\n",
                iters,
                decoded,
                accepted,
                slowest_ms);
    if (slowest_ms > 2000)
        std::printf("  slowest: %s\n", slowest.dump().substr(0, 600).c_str());
    EXPECT_LT(slowest_ms, 5000) << slowest.dump().substr(0, 600);
}
