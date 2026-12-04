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
#pragma once
/**
 * @file Controller.hpp
 * @brief Top-level orchestrator for the SDR Resource Manager.
 *
 * Controller owns the ResourceManager and AmqpClient.  It:
 * - Starts the AMQP subscription loop (receives task requests).
 * - Dispatches each message to the appropriate handler.
 * - Runs the scheduler tick (starts SCHEDULED tasks on time) and watchdog
 *   (expires tasks whose end time has passed) in background threads.
 * - Publishes TASK_STATUS heartbeats on state changes.
 *
 * ## Lifecycle
 * ```
 * Controller ctrl(cfg);
 * ctrl.run();   // blocks until stop() is called (e.g. SIGTERM handler)
 * ```
 */
#include "AmqpClient.hpp"
#include "ConfigParser.hpp"
#include "ResourceManager.hpp"
#include "sdr/MessageCodec.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

namespace sdr
{

/**
 * @brief Top-level controller: AMQP dispatcher + scheduler + watchdog.
 *
 * Non-copyable.  Exactly one instance per process.
 */
class Controller
{
public:
    /**
     * @brief Construct the controller.
     * @param cfg Fully populated application configuration from ConfigParser.
     */
    explicit Controller(const AppConfig& cfg);
    ~Controller();
    Controller(const Controller&)            = delete;
    Controller& operator=(const Controller&) = delete;

    /**
     * @brief Open all devices, connect to AMQP, and run until stop().
     *
     * Blocks the calling thread.  Call stop() from a signal handler or
     * another thread to exit.
     */
    void run();

    /// @brief Signal run() to return.  Thread-safe.
    void stop();

private:
    AppConfig                        cfg_;
    std::unique_ptr<ResourceManager> rm_;
    std::unique_ptr<AmqpClient>      amqp_;

    std::atomic<bool> running_{false};
    std::thread       scheduler_thread_;  ///< Calls rm_->schedulerTick() periodically.
    std::thread       watchdog_thread_;   ///< Calls rm_->watchdogTick() periodically.
    std::thread       heartbeat_thread_;  ///< Publishes TASK_STATUS heartbeats.

    /// Task requests are admitted on this thread, in arrival order. Admission
    /// can block on hardware (preemption teardown, combined-window retune,
    /// waiting for a teardown in flight): on an RTL-SDR that held the AMQP
    /// thread up to ~0.9 s, delaying every HEALTH_QUERY / STOP behind it.
    std::thread                                     admission_thread_;
    std::mutex                                      admission_mu_;
    std::condition_variable                         admission_cv_;
    std::deque<std::pair<TaskRequest, std::string>> admission_q_;
    static constexpr size_t                         kMaxAdmissionQueue = 4096;
    void                                            admissionLoop();

    std::mutex snapshot_mu_;

    /// In-flight snapshot threads. Finished ones are joined when the next
    /// snapshot arrives (they used to accumulate until stop() — CTRL-01).
    struct SnapshotThread
    {
        std::thread                        t;
        std::shared_ptr<std::atomic<bool>> done;
    };

    std::vector<SnapshotThread> snapshot_threads_;

    std::chrono::steady_clock::time_point start_time_;

    /// Counts for the once-a-minute task summary (routine per-task lines are
    /// at debug).
    struct Summary
    {
        std::atomic<long> accepted{0}, rejected{0}, completed{0}, cancelled{0}, failed{0};
        std::chrono::steady_clock::time_point since = std::chrono::steady_clock::now();
    } sum_;

    void onMessage(const std::string& body, const std::string& reply_to);
    void onTaskStateChanged(const TaskRecord& rec);
    void schedulerLoop();
    void watchdogLoop();
    void heartbeatLoop();

    // Sleeps in short increments, re-checking running_ between each one, so
    // a tick thread notices shutdown within ~100ms instead of up to its full
    // tick/interval duration. heartbeat_interval_ms defaults to 30s in
    // deployed configs — without this, stop()'s heartbeat_thread_.join()
    // (called before AMQP/device teardown) could block the whole shutdown
    // path for up to 30s, blowing past any orchestrator SIGTERM grace period
    // and forcing a SIGKILL. Confirmed live on the Pi.
    // Returns false if interrupted early by running_ becoming false.
    bool sleepResponsive(int total_ms);

    void handleTaskRequest(const TaskRequest& req, const std::string& reply_to);
    void handleTaskStop(const TaskRequest& req, const std::string& reply_to);
    void handleTaskCancel(const TaskRequest& req, const std::string& reply_to);
    void handleHealthQuery(const TaskRequest& req, const std::string& reply_to);
    void handleSnapshotRequest(const TaskRequest& req, const std::string& reply_to);
    void handleTempQuery(const TaskRequest& req, const std::string& reply_to);

    void sendReject(const std::string& req_id,
                    const std::string& corr_id,
                    RejectCode         code,
                    const std::string& reason,
                    const std::string& reply_to = "");
};

}  // namespace sdr

/*
========================================================================
End of file — OpenRFStack
Subject to Personal Use License
https://github.com/OpenRFStack
========================================================================
*/
