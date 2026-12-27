#include "internal.h"
#include <exception>
#include <utility>

namespace actor_runtime::detail {
thread_local bool watchdogThread = false;

namespace {
std::mutex startFailureMutex;
std::exception_ptr nextStartFailure;

void ThrowInjectedStartFailure() {
    std::exception_ptr failure;
    {
        std::lock_guard lock(startFailureMutex);
        std::swap(failure, nextStartFailure);
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

bool EligibleWatchdogTarget(const Cell& cell) {
    return !cell.stopping && !cell.closing;
}
}

void SetNextWatchdogStartFailureForTest(std::exception_ptr failure) {
    std::lock_guard lock(startFailureMutex);
    nextStartFailure = std::move(failure);
}

std::vector<WatchdogTarget> Engine::WatchdogActiveTargets() {
    std::lock_guard lock(mutex);
    std::vector<WatchdogTarget> targets;
    if (stopping) {
        return targets;
    }
    for (const auto& entry : instances) {
        if (!EligibleWatchdogTarget(*entry.second)) {
            continue;
        }
        targets.push_back(WatchdogTarget{entry.first, entry.second->actor->Name()});
    }
    return targets;
}

std::vector<WatchdogTarget> Engine::WatchdogEnqueueRound(uint64_t expectedEpoch, uint64_t round) {
    std::lock_guard lock(mutex);
    std::vector<WatchdogTarget> targets;
    if (stopping || expectedEpoch != epoch) {
        return targets;
    }
    for (const auto& entry : instances) {
        auto& cell = *entry.second;
        if (!EligibleWatchdogTarget(cell)) {
            continue;
        }
        cell.watchdog = WatchdogProbe{expectedEpoch, entry.first, round, true};
        targets.push_back(WatchdogTarget{entry.first, cell.actor->Name()});
        cell.owner.changed.notify_one();
    }
    return targets;
}

WatchdogActor::WatchdogActor(Engine& engine)
    : Actor(engine.epoch), engine_(engine),
      interval_(std::chrono::milliseconds(engine.config.watchdogInterval)) {}

void WatchdogActor::OnStart() {
    {
        std::lock_guard lock(observationMutex_);
        rounds_ = 0;
        probesSent_ = 0;
        responses_ = 0;
        timeouts_ = 0;
        ignored_ = 0;
        revoked_ = 0;
        pending_.clear();
        statuses_.clear();
    }
    nextRound_ = 1;
    nextDeadline_ = WatchdogTime::max();
    StartRound(WatchdogClock::now());
}

void WatchdogActor::OnStop(StopReason) {
    std::lock_guard lock(observationMutex_);
    pending_.clear();
    statuses_.clear();
    nextDeadline_ = WatchdogTime::max();
}

void WatchdogActor::OnMessage(MessagePtr) {}

void WatchdogActor::OnResponse(const WatchdogResponse& response) {
    std::lock_guard lock(observationMutex_);
    if (response.systemEpoch != engine_.epoch) {
        ++ignored_;
        return;
    }
    auto found = pending_.find(response.target);
    if (found == pending_.end()) {
        ++ignored_;
        return;
    }
    auto& pending = found->second;
    if (pending.round != response.round || response.respondedAt > pending.deadline) {
        ++ignored_;
        return;
    }
    statuses_[response.target].lastResponseRound = pending.round;
    ++responses_;
    pending_.erase(found);
}

void WatchdogActor::OnTargetRemoved(uint64_t systemEpoch, ActorId target) {
    std::lock_guard lock(observationMutex_);
    if (systemEpoch != engine_.epoch) {
        ++ignored_;
        return;
    }
    if (pending_.erase(target) != 0) {
        ++revoked_;
    }
    statuses_.erase(target);
}

void WatchdogActor::OnTimer(WatchdogTime now) {
    SettleRound(now);
    StartRound(WatchdogClock::now());
}

WatchdogTime WatchdogActor::NextDeadline() const noexcept {
    return nextDeadline_;
}

WatchdogSnapshot WatchdogActor::Snapshot() const {
    WatchdogSnapshot result;
    result.intervalMs = interval_.count();
    std::lock_guard lock(observationMutex_);
    result.rounds = rounds_;
    result.probesSent = probesSent_;
    result.responses = responses_;
    result.timeouts = timeouts_;
    result.ignored = ignored_;
    result.revoked = revoked_;
    result.pending = pending_.size();
    for (const auto& entry : statuses_) {
        result.targets.push_back(entry.second);
    }
    return result;
}

void WatchdogActor::StartRound(WatchdogTime now) {
    const uint64_t round = nextRound_++;
    auto targets = engine_.WatchdogEnqueueRound(engine_.epoch, round);
    const WatchdogTime deadline = now + interval_;
    {
        std::lock_guard lock(observationMutex_);
        ++rounds_;
        probesSent_ += targets.size();
        for (const auto& target : targets) {
            Pending pending;
            pending.name = target.name;
            pending.systemEpoch = engine_.epoch;
            pending.round = round;
            pending.sentAt = now;
            pending.deadline = deadline;
            pending_[target.id] = std::move(pending);
            auto& status = statuses_[target.id];
            status.id = target.id;
            status.name = target.name;
            status.lastSentRound = round;
        }
    }
    nextDeadline_ = deadline;
}

void WatchdogActor::SettleRound(WatchdogTime now) {
    auto activeTargets = engine_.WatchdogActiveTargets();
    std::map<ActorId, std::string> active;
    for (const auto& target : activeTargets) {
        active.emplace(target.id, target.name);
    }
    struct Timeout {
        ActorId id{};
        std::string name{};
        uint64_t round{};
        int64_t overdueMs{};
    };
    std::vector<Timeout> timeouts;
    {
        std::lock_guard lock(observationMutex_);
        for (const auto& entry : pending_) {
            if (active.find(entry.first) == active.end()) {
                ++revoked_;
            } else {
                const auto& pending = entry.second;
                const auto overdue =
                    std::chrono::duration_cast<std::chrono::milliseconds>(now - pending.deadline)
                        .count();
                timeouts.push_back(Timeout{entry.first, pending.name, pending.round, overdue});
                ++timeouts_;
                auto status = statuses_.find(entry.first);
                if (status != statuses_.end()) {
                    ++status->second.timeouts;
                }
            }
        }
        pending_.clear();
        PruneInactiveStatuses(active);
    }
    for (const auto& timeout : timeouts) {
        LogLine(LogLevel::Warn) << "watchdog timeout system=" << engine_.config.name
                                << " epoch=" << engine_.epoch << " actor=" << timeout.name
                                << " id=" << timeout.id << " round=" << timeout.round
                                << " timeoutMs=" << interval_.count()
                                << " overdueMs=" << timeout.overdueMs;
    }
}

void WatchdogActor::PruneInactiveStatuses(const std::map<ActorId, std::string>& active) {
    for (auto it = statuses_.begin(); it != statuses_.end();) {
        if (active.find(it->first) == active.end()) {
            it = statuses_.erase(it);
        } else {
            ++it;
        }
    }
}

Watchdog::Watchdog(Engine& engine) : engine_(engine), actor_(engine) {
    responseCapacity_ = 4096;
}

Watchdog::~Watchdog() {
    Stop();
}

bool Watchdog::Enabled() const noexcept {
    return engine_.config.watchdogInterval > 0;
}

void Watchdog::Start() {
    if (!Enabled()) {
        return;
    }
    std::unique_lock lock(mutex_);
    if (started_ || stopping_) {
        throw std::logic_error("Watchdog already started");
    }
    readyFlag_ = false;
    startError_ = nullptr;
    events_.clear();
    droppedEvents_ = 0;
    thread_ = std::thread(&Watchdog::Run, this);
    started_ = true;
    ready_.wait(lock, [&] { return readyFlag_; });
    if (startError_) {
        auto failure = startError_;
        lock.unlock();
        Stop();
        std::rethrow_exception(failure);
    }
}

void Watchdog::Stop() {
    std::thread thread;
    std::deque<Event> events;
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        events.swap(events_);
        thread = std::move(thread_);
        started_ = false;
    }
    changed_.notify_all();
    if (thread.joinable()) {
        thread.join();
    }
    events.clear();
}

void Watchdog::NotifyResponse(const WatchdogResponse& response) {
    std::lock_guard lock(mutex_);
    if (!started_) {
        return;
    }
    WatchdogResponse eventResponse = response;
    if (eventResponse.respondedAt == WatchdogTime{}) {
        eventResponse.respondedAt = WatchdogClock::now();
    }
    if (events_.size() >= responseCapacity_) {
        ++droppedEvents_;
        return;
    }
    Event event;
    event.kind = Event::Kind::Response;
    event.response = std::move(eventResponse);
    events_.push_back(std::move(event));
    changed_.notify_one();
}

void Watchdog::NotifyTargetRemoved(uint64_t systemEpoch, ActorId target) {
    std::lock_guard lock(mutex_);
    if (!started_) {
        return;
    }
    if (events_.size() >= responseCapacity_) {
        ++droppedEvents_;
        return;
    }
    Event event;
    event.kind = Event::Kind::TargetRemoved;
    event.targetEpoch = systemEpoch;
    event.target = target;
    events_.push_back(std::move(event));
    changed_.notify_one();
}

WatchdogSnapshot Watchdog::Snapshot() const {
    auto result = actor_.Snapshot();
    std::lock_guard lock(mutex_);
    result.responseQueueSize = events_.size();
    result.responseQueueCapacity = responseCapacity_;
    result.dropped = droppedEvents_;
    return result;
}

bool Watchdog::WaitForWork(std::deque<Event>& batch, bool& timerDue) {
    std::unique_lock lock(mutex_);
    timerDue = false;
    for (;;) {
        if (stopping_) {
            return false;
        }
        if (!events_.empty()) {
            batch.swap(events_);
            timerDue = actor_.NextDeadline() <= WatchdogClock::now();
            return true;
        }
        const auto deadline = actor_.NextDeadline();
        const auto now = WatchdogClock::now();
        if (deadline <= now) {
            timerDue = true;
            return true;
        }
        changed_.wait_until(lock, deadline);
    }
}

void Watchdog::HandleEvent(const Event& event) {
    if (event.kind == Event::Kind::Response) {
        actor_.OnResponse(event.response);
    } else {
        actor_.OnTargetRemoved(event.targetEpoch, event.target);
    }
}

void Watchdog::Run() {
    watchdogThread = true;
    try {
        actor_.OnStart();
        ThrowInjectedStartFailure();
        {
            std::lock_guard lock(mutex_);
            readyFlag_ = true;
        }
        ready_.notify_all();
        for (;;) {
            std::deque<Event> batch;
            bool timerDue = false;
            if (!WaitForWork(batch, timerDue)) {
                break;
            }
            for (const auto& event : batch) {
                HandleEvent(event);
            }
            if (timerDue) {
                actor_.OnTimer(WatchdogClock::now());
            }
        }
        actor_.OnStop(StopReason::SystemShutdown);
    } catch (...) {
        auto failure = std::current_exception();
        {
            std::lock_guard lock(mutex_);
            startError_ = failure;
            readyFlag_ = true;
        }
        ready_.notify_all();
        try {
            actor_.OnStop(StopReason::SystemShutdown);
        } catch (...) {
        }
    }
}
}
