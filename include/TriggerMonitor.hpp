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
/**
 * @file TriggerMonitor.hpp
 * @brief Background monitor for TRIGGERED tasks — waits for power threshold then captures.
 *
 * Samples the IQ stream power in real-time. When RMS exceeds threshold_dbfs it
triggers a capture window and decrements the max_captures counter.
 */
#pragma once
#include "sdr/Types.hpp"

#include <SoapySDR/Device.hpp>

#include <atomic>
#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace sdr
{
class IQStreamer;

class TriggerMonitor
{
public:
    using DoneCb = std::function<void(const std::string& task_id, bool ok)>;

    TriggerMonitor(const std::string&       task_id,
                   const TriggerParams&     params,
                   SoapySDR::Device*        dev,
                   SoapySDR::Stream*        stream,
                   IQStreamer*              streamer,
                   double                   sample_rate_sps,
                   DoneCb                   done,
                   std::vector<IQStreamer*> also_start = {});
    ~TriggerMonitor();
    TriggerMonitor(const TriggerMonitor&)            = delete;
    TriggerMonitor& operator=(const TriggerMonitor&) = delete;

    void start();

    /// Hold the streamers for this object's lifetime (see keep_alive_).
    void keepAlive(std::vector<std::shared_ptr<IQStreamer>> s)
    {
        keep_alive_ = std::move(s);
    }

    void stop();

    bool isRunning() const
    {
        return running_.load();
    }

    int captureCount() const
    {
        return captures_.load();
    }

    /// True if any BLK-sample window of the n complex samples in b reaches
    /// threshold_dbfs; *rms gets that window's level (or the last one's).
    /// Covers the tail of a read that is not a multiple of BLK (RM-106).
    static bool crossesThreshold(const float* b, int n, float threshold_dbfs, float* rms);

private:
    std::string              task_id_;
    TriggerParams            params_;
    SoapySDR::Device*        dev_;
    SoapySDR::Stream*        stream_;
    IQStreamer*              streamer_;
    std::vector<IQStreamer*> also_;  // other streams of the task (coherent capture)
    /// Owning references to the streamers above (RM-112): released only
    /// when this object is destroyed, i.e. after its thread was joined (or
    /// on that thread). The raw pointers used to outlive their owners when
    /// two teardowns overlapped: TSan saw an IQStreamer freed by the
    /// activation thread while the executor thread had read it unjoined.
    std::vector<std::shared_ptr<IQStreamer>> keep_alive_;

    /// Rolling pre-trigger buffer of one stream (all its channels).
    struct Ring
    {
        int                             nch = 1;
        size_t                          cap = 0, head = 0, size = 0;
        std::vector<std::vector<float>> buf;
        void                            init(int channels, size_t capacity);
        void                            push(void* const* ch, size_t n);
        std::vector<std::vector<float>> take();  // oldest → newest; empties the ring
    };

    void                 drainOthers(std::vector<Ring>& rings);
    double               rate_;
    DoneCb               done_;
    std::atomic<bool>    running_{false};
    std::atomic<int>     captures_{0};
    std::thread          thread_;
    static constexpr int BLK = 256;  ///< threshold test granularity (samples)
    static constexpr int RD =
        4096;  ///< samples per monitor read (was BLK: ~39 k reads/s at 10 MS/s)
    void         loop();
    static float rmsDbfs(const float* b, int n);
};
}  // namespace sdr

/*
========================================================================
End of file — OpenRFStack
Subject to Personal Use License
https://github.com/OpenRFStack
========================================================================
*/
