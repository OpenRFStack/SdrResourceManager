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
 * @file ScanExecutor.hpp
 * @brief Background executor for SCAN tasks — tunes through a frequency step list.
 *
 * Runs in a dedicated thread. At each step it signals ResourceManager to retune,
collects the dwell, then advances. Calls on_done() when all steps are complete
or the task is cancelled.
 */
#pragma once
#include "sdr/Types.hpp"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace sdr
{
class IQStreamer;

class ScanExecutor
{
public:
    // Called by ScanExecutor to retune before each dwell.
    // Returns true on success. Signature: (center_freq_hz, sample_rate_sps).
    using RetuneFn = std::function<bool(double cf_hz, double sr_sps)>;
    using DoneCb   = std::function<void(const std::string& task_id, bool ok)>;

    ScanExecutor(const std::string&       task_id,
                 const ScanParams&        params,
                 RetuneFn                 retune,
                 std::vector<IQStreamer*> streamers,
                 DoneCb                   done,
                 int                      settle_reads   = 2,
                 int64_t                  settle_samples = 0);  ///< > 0: drop samples, not reads
    ~ScanExecutor();
    ScanExecutor(const ScanExecutor&)            = delete;
    ScanExecutor& operator=(const ScanExecutor&) = delete;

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

    int currentStep() const
    {
        return step_.load();
    }

private:
    std::string              task_id_;
    ScanParams               params_;
    RetuneFn                 retune_;
    std::vector<IQStreamer*> streamers_;
    /// Owning references to the streamers above (RM-112): released only
    /// when this object is destroyed, i.e. after its thread was joined (or
    /// on that thread). The raw pointers used to outlive their owners when
    /// two teardowns overlapped: TSan saw an IQStreamer freed by the
    /// activation thread while the executor thread had read it unjoined.
    std::vector<std::shared_ptr<IQStreamer>> keep_alive_;
    DoneCb                                   done_;
    int                     settle_reads_   = 2;  ///< reads drained per retune (RM-65)
    int64_t                 settle_samples_ = 0;  ///< or samples (RM-77)
    std::atomic<bool>       running_{false};
    std::atomic<int>        step_{0};
    std::thread             thread_;
    std::mutex              wait_mu_;  // dwell wait; stop() notifies
    std::condition_variable wait_cv_;
    void                    loop();
};
}  // namespace sdr

/*
========================================================================
End of file — OpenRFStack
Subject to Personal Use License
https://github.com/OpenRFStack
========================================================================
*/
