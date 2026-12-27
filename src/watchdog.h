#pragma once
#include "actor_runtime/actor.h"
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace actor_runtime::detail {
struct Engine;
struct WatchdogTestAccess;
void SetNextWatchdogStartFailureForTest(std::exception_ptr failure);

struct WatchdogTarget {
    ActorId id{};
    std::string name{};
};

struct WatchdogProbe {
    uint64_t systemEpoch{};
    ActorId target{};
    uint64_t round{};
    bool pending = false;
};

using WatchdogClock = std::chrono::steady_clock;
using WatchdogTime = WatchdogClock::time_point;

struct WatchdogResponse {
    uint64_t systemEpoch{};
    ActorId target{};
    uint64_t round{};
    WatchdogTime respondedAt{};
};

struct WatchdogTargetStatus {
    ActorId id{};
    std::string name{};
    uint64_t lastSentRound{};
    uint64_t lastResponseRound{};
    uint64_t timeouts{};
};

struct WatchdogSnapshot {
    int64_t intervalMs{};
    uint64_t rounds{};
    uint64_t probesSent{};
    uint64_t responses{};
    uint64_t timeouts{};
    uint64_t ignored{};
    uint64_t revoked{};
    uint64_t dropped{};
    uint64_t pending{};
    size_t responseQueueSize{};
    size_t responseQueueCapacity{};
    std::vector<WatchdogTargetStatus> targets{};
};

class WatchdogActor final : public Actor {
public:
    explicit WatchdogActor(Engine& engine);
    void OnStart() override;
    void OnStop(StopReason reason) override;
    void OnMessage(MessagePtr message) override;
    void OnResponse(const WatchdogResponse& response);
    void OnTargetRemoved(uint64_t systemEpoch, ActorId target);
    void OnTimer(WatchdogTime now);
    WatchdogTime NextDeadline() const noexcept;
    WatchdogSnapshot Snapshot() const;

private:
    struct Pending {
        std::string name{};
        uint64_t systemEpoch{};
        uint64_t round{};
        WatchdogTime sentAt{};
        WatchdogTime deadline{};
    };

    friend struct WatchdogTestAccess;

    void StartRound(WatchdogTime now);
    void SettleRound(WatchdogTime now);
    void PruneInactiveStatuses(const std::map<ActorId, std::string>& active);
    Engine& engine_;
    std::chrono::milliseconds interval_{};
    uint64_t nextRound_ = 1;
    WatchdogTime nextDeadline_{};
    std::map<ActorId, Pending> pending_{};
    mutable std::mutex observationMutex_{};
    uint64_t rounds_{};
    uint64_t probesSent_{};
    uint64_t responses_{};
    uint64_t timeouts_{};
    uint64_t ignored_{};
    uint64_t revoked_{};
    std::map<ActorId, WatchdogTargetStatus> statuses_{};
};

class Watchdog {
public:
    explicit Watchdog(Engine& engine);
    ~Watchdog();
    Watchdog(const Watchdog&) = delete;
    Watchdog& operator=(const Watchdog&) = delete;
    void Start();
    void Stop();
    void NotifyResponse(const WatchdogResponse& response);
    void NotifyTargetRemoved(uint64_t systemEpoch, ActorId target);
    WatchdogSnapshot Snapshot() const;
    bool Enabled() const noexcept;

private:
    struct Event {
        enum class Kind { Response, TargetRemoved };
        Kind kind = Kind::Response;
        WatchdogResponse response{};
        uint64_t targetEpoch{};
        ActorId target{};
    };

    friend struct WatchdogTestAccess;

    void Run();
    bool WaitForWork(std::deque<Event>& batch, bool& timerDue);
    void HandleEvent(const Event& event);
    Engine& engine_;
    WatchdogActor actor_;
    mutable std::mutex mutex_{};
    std::condition_variable changed_{};
    std::condition_variable ready_{};
    std::deque<Event> events_{};
    std::thread thread_{};
    bool started_ = false;
    bool stopping_ = false;
    bool readyFlag_ = false;
    std::exception_ptr startError_{};
    size_t responseCapacity_ = 0;
    size_t droppedEvents_ = 0;
};
}
