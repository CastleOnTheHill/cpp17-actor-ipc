#ifndef _XOPEN_SOURCE
#define _XOPEN_SOURCE 600
#endif
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE
#endif
#include "../src/internal.h"
#include "check.h"
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <signal.h>
#include <spawn.h>
#include <string>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

extern char** environ;

using Context = CoroutineContext;
using Wait = WaitSpec;
using Reason = WakeReason;

namespace actor_runtime::detail {
struct WatchdogTestPending {
    uint64_t round{};
    WatchdogTime deadline{};
};

struct WatchdogTestAccess {
    static WatchdogActor& Actor(Watchdog& watchdog) {
        return watchdog.actor_;
    }

    static std::unique_lock<std::mutex> HoldObservation(WatchdogActor& actor) {
        return std::unique_lock<std::mutex>(actor.observationMutex_);
    }

    static size_t QueueSize(Watchdog& watchdog) {
        std::lock_guard lock(watchdog.mutex_);
        return watchdog.events_.size();
    }

    static WatchdogTestPending Pending(const WatchdogActor& actor, ActorId id) {
        auto found = actor.pending_.find(id);
        if (found == actor.pending_.end()) {
            return {};
        }
        return WatchdogTestPending{found->second.round, found->second.deadline};
    }
};
}

static void WaitUntilTime(detail::WatchdogTime target) {
    const auto limit = Clock::now() + 5s;
    while (Clock::now() < target) {
        Check(Clock::now() < limit);
        std::this_thread::sleep_for(1ms);
    }
}

static std::unique_lock<std::mutex> BlockSchedulerOnEvent(detail::Watchdog& watchdog,
                                                          uint64_t epoch) {
    auto& actor = detail::WatchdogTestAccess::Actor(watchdog);
    auto guard = detail::WatchdogTestAccess::HoldObservation(actor);
    watchdog.NotifyResponse(detail::WatchdogResponse{epoch + 1, 0, 0, {}});
    const auto limit = Clock::now() + 5s;
    while (detail::WatchdogTestAccess::QueueSize(watchdog) != 0) {
        Check(Clock::now() < limit);
        std::this_thread::sleep_for(1ms);
    }
    return guard;
}

static constexpr TypeId kQuitType = 0x7fffffffU;

template <class T> T AwaitFuture(std::future<T>& future) {
    Check(future.wait_for(5s) == std::future_status::ready);
    return future.get();
}

static detail::WatchdogSnapshot Snapshot() {
    return detail::Acquire()->watchdog.Snapshot();
}

static uint64_t CurrentEpoch() {
    return detail::Acquire()->epoch;
}

static std::string UniqueName(const std::string& prefix) {
    const auto stamp = static_cast<uint64_t>(Clock::now().time_since_epoch().count());
    auto name = prefix + std::to_string(::getpid()) + "-" + std::to_string(stamp % 100000000);
    if (name.size() > 47) {
        name = name.substr(0, 47);
    }
    return name;
}

struct Gate {
    std::mutex mutex{};
    std::condition_variable changed{};
    bool open = false;

    void Wait() {
        std::unique_lock lock(mutex);
        changed.wait(lock, [&] { return open; });
    }

    void Open() {
        {
            std::lock_guard lock(mutex);
            open = true;
        }
        changed.notify_all();
    }
};

struct GateOpener {
    std::shared_ptr<Gate> gate{};

    explicit GateOpener(std::shared_ptr<Gate> value) : gate(std::move(value)) {}
    ~GateOpener() {
        Open();
    }

    void Open() {
        if (gate) {
            gate->Open();
            gate.reset();
        }
    }
};

struct LogSink {
    mutable std::mutex mutex{};
    std::condition_variable changed{};
    std::vector<std::string> lines{};

    void Add(LogLevel level, std::string_view message) {
        if (static_cast<int>(level) < static_cast<int>(LogLevel::Warn)) {
            return;
        }
        std::lock_guard lock(mutex);
        lines.emplace_back(message);
        changed.notify_all();
    }

    bool WaitFor(const std::function<bool(const std::vector<std::string>&)>& predicate) {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, 5s, [&] { return predicate(lines); });
    }

    std::vector<std::string> Copy() const {
        std::lock_guard lock(mutex);
        return lines;
    }
};

struct LogGuard {
    std::shared_ptr<LogSink> sink{};

    explicit LogGuard(std::shared_ptr<LogSink> value) : sink(std::move(value)) {
        Log::SetLevel(LogLevel::Warn);
        auto state = sink;
        Log::SetHandler(
            [state](LogLevel level, std::string_view message) { state->Add(level, message); });
    }

    ~LogGuard() {
        Log::SetHandler({});
        Log::SetLevel(LogLevel::Warn);
    }
};

static bool NoWatchdogTimeouts(const std::shared_ptr<LogSink>& sink) {
    for (const auto& line : sink->Copy()) {
        if (line.find("watchdog timeout") != std::string::npos) {
            return false;
        }
    }
    return true;
}

static std::string Field(const std::string& line, const std::string& key) {
    const auto pos = line.find(key + "=");
    if (pos == std::string::npos) {
        return {};
    }
    const auto start = pos + key.size() + 1;
    const auto end = line.find(' ', start);
    return line.substr(start, end == std::string::npos ? end : end - start);
}

static bool HasTarget(const detail::WatchdogSnapshot& snapshot, ActorId id) {
    for (const auto& target : snapshot.targets) {
        if (target.id == id) {
            return true;
        }
    }
    return false;
}

static detail::WatchdogTargetStatus TargetStatus(const detail::WatchdogSnapshot& snapshot,
                                                 ActorId id) {
    for (const auto& target : snapshot.targets) {
        if (target.id == id) {
            return target;
        }
    }
    return {};
}

struct SimpleState {
    std::atomic<int> starts{0};
    std::atomic<int> stops{0};
    std::atomic<int> messages{0};
};

class SimpleActor final : public Actor {
public:
    explicit SimpleActor(std::shared_ptr<SimpleState> state) : state_(std::move(state)) {}

private:
    void OnStart() override {
        state_->starts.fetch_add(1);
    }

    void OnStop(StopReason) override {
        state_->stops.fetch_add(1);
    }

    void OnMessage(MessagePtr) override {
        state_->messages.fetch_add(1);
    }

    std::shared_ptr<SimpleState> state_{};
};

static void DefaultAndDisabled() {
    ActorSystem::Config defaults;
    Check(defaults.watchdogInterval == 5000);
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 0;
    config.name = UniqueName("wd-off");
    ActorSystem::Start(config);
    auto initial = Snapshot();
    Check(initial.intervalMs == 0);
    Check(initial.rounds == 0);
    Check(initial.probesSent == 0);
    Check(initial.pending == 0);
    Check(!detail::Acquire()->watchdog.Enabled());
    auto state = std::make_shared<SimpleState>();
    auto ref = ActorSystem::Instance().Spawn<SimpleActor>({"off"}, state);
    ref.Send(1);
    Until([&] { return state->messages.load() == 1; });
    auto after = Snapshot();
    Check(after.rounds == 0);
    Check(after.probesSent == 0);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();

    ActorSystem::Config active;
    active.workerCount = 1;
    active.name = UniqueName("wd-def");
    ActorSystem::Start(active);
    Check(Snapshot().intervalMs == 5000);
    Check(detail::Acquire()->watchdog.Enabled());
    Until([&] { return Snapshot().rounds >= 1; });
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();
}

static void InvalidIntervals() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = -1;
    Expect(ArInvalidArgument, [&] { ActorSystem::Start(config); });
    Check(!ActorSystem::IsRunning());
    config.watchdogInterval = std::numeric_limits<int64_t>::max();
    Expect(ArInvalidArgument, [&] { ActorSystem::Start(config); });
    Check(!ActorSystem::IsRunning());
    config.watchdogInterval = 20;
    ActorSystem::Start(config);
    Check(ActorSystem::IsRunning());
    Check(Snapshot().intervalMs == 20);
    ActorSystem::Stop();
}

static void ActiveProbesAndIntervals() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 10;
    config.name = UniqueName("wd-act");
    ActorSystem::Start(config);
    auto state = std::make_shared<SimpleState>();
    std::vector<ActorId> ids;
    for (int i = 0; i < 3; ++i) {
        auto ref = ActorSystem::Instance().Spawn<SimpleActor>({"act-" + std::to_string(i)}, state);
        ids.push_back(ref.Id());
    }
    Until([&] {
        auto snapshot = Snapshot();
        return snapshot.targets.size() == 3 && snapshot.probesSent >= 6 &&
               snapshot.responses >= 6 && snapshot.timeouts == 0;
    });
    Until([&] {
        auto snapshot = Snapshot();
        for (auto id : ids) {
            auto status = TargetStatus(snapshot, id);
            if (status.lastResponseRound < 2 || status.lastSentRound < status.lastResponseRound ||
                status.timeouts != 0) {
                return false;
            }
        }
        return true;
    });
    auto snapshot = Snapshot();
    Check(snapshot.intervalMs == 10);
    Check(snapshot.probesSent >= 6);
    Check(snapshot.responses >= 6);
    Check(snapshot.timeouts == 0);
    Check(snapshot.pending <= 3);
    Check(snapshot.responseQueueSize <= snapshot.responseQueueCapacity);
    Check(state->starts.load() == 3);
    Check(state->messages.load() == 0);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();

    ActorSystem::Config slow;
    slow.workerCount = 1;
    slow.watchdogInterval = 40;
    slow.name = UniqueName("wd-slow");
    ActorSystem::Start(slow);
    auto slowState = std::make_shared<SimpleState>();
    auto slowRef = ActorSystem::Instance().Spawn<SimpleActor>({"slow"}, slowState);
    Until([&] {
        auto current = Snapshot();
        return HasTarget(current, slowRef.Id()) &&
               TargetStatus(current, slowRef.Id()).lastResponseRound >= 1 && current.timeouts == 0;
    });
    Check(Snapshot().intervalMs == 40);
    ActorSystem::Stop();
}

struct BlockState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> entered{};
    std::promise<void> resumed{};
    std::promise<void> recovered{};
    std::atomic<int> starts{0};
    std::atomic<int> stops{0};
};

class BlockedActor final : public Actor {
public:
    explicit BlockedActor(std::shared_ptr<BlockState> state) : state_(std::move(state)) {}

private:
    void OnStart() override {
        state_->starts.fetch_add(1);
    }

    void OnStop(StopReason) override {
        state_->stops.fetch_add(1);
    }

    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            state_->entered.set_value();
            state_->gate->Wait();
            state_->resumed.set_value();
        } else if (message->Type() == 2) {
            state_->recovered.set_value();
        }
    }

    std::shared_ptr<BlockState> state_{};
};

static std::vector<std::string> MatchingWarnings(const std::vector<std::string>& lines,
                                                 ActorId id) {
    std::vector<std::string> matched;
    const auto idText = std::to_string(id);
    for (const auto& line : lines) {
        if (line.find("watchdog timeout") != std::string::npos && Field(line, "id") == idText) {
            matched.push_back(line);
        }
    }
    return matched;
}

static std::set<std::string> WarningRounds(const std::vector<std::string>& warnings) {
    std::set<std::string> rounds;
    for (const auto& line : warnings) {
        rounds.insert(Field(line, "round"));
    }
    return rounds;
}

struct WarningSpec {
    std::string system{};
    uint64_t epoch{};
    std::string actor{};
    ActorId id{};
    std::string timeoutMs{};
};

static void ValidateWarnings(const std::vector<std::string>& warnings, const WarningSpec& spec) {
    Check(!warnings.empty());
    for (const auto& line : warnings) {
        Check(Field(line, "system") == spec.system);
        Check(Field(line, "epoch") == std::to_string(spec.epoch));
        Check(Field(line, "actor") == spec.actor);
        Check(Field(line, "id") == std::to_string(spec.id));
        Check(Field(line, "timeoutMs") == spec.timeoutMs);
        Check(!Field(line, "round").empty());
        Check(!Field(line, "overdueMs").empty());
    }
    Check(WarningRounds(warnings).size() == warnings.size());
}

static void BlockedWorkerTimeoutAndRecovery() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 15;
    config.name = UniqueName("wd-blk");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"blocked"}, state);
    const auto id = ref.Id();
    const auto epoch = CurrentEpoch();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, id)).size() >= 2;
    }));
    auto warnings = MatchingWarnings(sink->Copy(), id);
    ValidateWarnings(warnings, WarningSpec{config.name, epoch, "blocked", id, "15"});
    Check(WarningRounds(warnings).size() >= 2);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    Check(ref.IsAlive());
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound > 0;
    });
    ActorSystem::Stop();
}

struct StartState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> entered{};
    std::promise<void> released{};
    std::promise<void> recovered{};
    std::atomic<int> starts{0};
    std::atomic<int> stops{0};
};

class StartBlockedActor final : public Actor {
public:
    explicit StartBlockedActor(std::shared_ptr<StartState> state) : state_(std::move(state)) {}

private:
    void OnStart() override {
        state_->starts.fetch_add(1);
        state_->entered.set_value();
        state_->gate->Wait();
        state_->released.set_value();
    }

    void OnStop(StopReason) override {
        state_->stops.fetch_add(1);
    }

    void OnMessage(MessagePtr message) override {
        if (message->Type() == 2) {
            state_->recovered.set_value();
        }
    }

    std::shared_ptr<StartState> state_{};
};

static void StartupBlockedTimeoutAndRecovery() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 15;
    config.name = UniqueName("wd-start");
    ActorSystem::Start(config);
    auto state = std::make_shared<StartState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto releasedFuture = state->released.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<StartBlockedActor>({"starting"}, state);
    const auto id = ref.Id();
    const auto epoch = CurrentEpoch();
    AwaitFuture(enteredFuture);
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, id)).size() >= 2;
    }));
    auto warnings = MatchingWarnings(sink->Copy(), id);
    ValidateWarnings(warnings, WarningSpec{config.name, epoch, "starting", id, "15"});
    Check(WarningRounds(warnings).size() >= 2);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    opener.Open();
    AwaitFuture(releasedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound > 0;
    });
    ActorSystem::Stop();
}

static void MultiWorkerHealthyAndFastSlow() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 2;
    config.watchdogInterval = 15;
    config.name = UniqueName("wd-multi");
    ActorSystem::Start(config);
    auto slowState = std::make_shared<BlockState>();
    slowState->gate = std::make_shared<Gate>();
    GateOpener opener(slowState->gate);
    auto enteredFuture = slowState->entered.get_future();
    auto resumedFuture = slowState->resumed.get_future();
    auto recoveredFuture = slowState->recovered.get_future();
    auto slow = ActorSystem::Instance().Spawn<BlockedActor>({"slow"}, slowState);
    auto fastState = std::make_shared<SimpleState>();
    auto fast = ActorSystem::Instance().Spawn<SimpleActor>({"fast"}, fastState);
    const auto slowId = slow.Id();
    const auto fastId = fast.Id();
    const auto epoch = CurrentEpoch();
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, slowId) && HasTarget(snapshot, fastId) &&
               TargetStatus(snapshot, slowId).lastResponseRound >= 1 &&
               TargetStatus(snapshot, fastId).lastResponseRound >= 1;
    });
    auto baseline = TargetStatus(Snapshot(), fastId).lastResponseRound;
    slow.Send(1);
    AwaitFuture(enteredFuture);
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, slowId)).size() >= 2;
    }));
    auto lines = sink->Copy();
    auto slowWarnings = MatchingWarnings(lines, slowId);
    ValidateWarnings(slowWarnings, WarningSpec{config.name, epoch, "slow", slowId, "15"});
    Check(MatchingWarnings(lines, fastId).empty());
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, fastId) &&
               TargetStatus(snapshot, fastId).lastResponseRound >= baseline + 2 &&
               TargetStatus(snapshot, fastId).timeouts == 0;
    });
    fast.Send(1);
    Until([&] { return fastState->messages.load() == 1; });
    Check(slowState->starts.load() == 1);
    Check(slowState->stops.load() == 0);
    opener.Open();
    AwaitFuture(resumedFuture);
    slow.Send(2);
    AwaitFuture(recoveredFuture);
    Check(slowState->starts.load() == 1);
    Check(slowState->stops.load() == 0);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, slowId) && TargetStatus(snapshot, slowId).lastResponseRound > 0;
    });
    ActorSystem::Stop();
}

struct SuspendState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> awaitStarted{};
    std::promise<void> blockingStarted{};
    std::promise<void> awaitResumed{};
    std::promise<void> blockingResumed{};
    std::atomic<int> business{0};
};

class SuspendActor final : public Actor {
public:
    explicit SuspendActor(std::shared_ptr<SuspendState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& context) -> std::any {
                state->awaitStarted.set_value();
                auto result = context.Await(WaitSpec::Message({999}));
                Check(result.reason == WakeReason::Message);
                state->awaitResumed.set_value();
                return {};
            });
        } else if (message->Type() == 2) {
            state_->business.fetch_add(1);
        } else if (message->Type() == 3) {
            Start([state = state_](Context& context) -> std::any {
                state->blockingStarted.set_value();
                auto value = context.RunBlocking([state] {
                    state->gate->Wait();
                    return 5;
                });
                Check(value == 5);
                state->blockingResumed.set_value();
                return {};
            });
        }
    }

    std::shared_ptr<SuspendState> state_{};
};

static void SuspendedCoroutineStillResponds() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    config.watchdogInterval = 10;
    config.name = UniqueName("wd-susp");
    ActorSystem::Start(config);
    auto state = std::make_shared<SuspendState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto awaitStartedFuture = state->awaitStarted.get_future();
    auto blockingStartedFuture = state->blockingStarted.get_future();
    auto awaitResumedFuture = state->awaitResumed.get_future();
    auto blockingResumedFuture = state->blockingResumed.get_future();
    auto ref = ActorSystem::Instance().Spawn<SuspendActor>({"suspend"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(awaitStartedFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound >= 1 &&
               snapshot.timeouts == 0;
    });
    auto baseline = TargetStatus(Snapshot(), id).lastResponseRound;
    Until([&] {
        auto snapshot = Snapshot();
        return TargetStatus(snapshot, id).lastResponseRound >= baseline + 2 &&
               snapshot.timeouts == 0;
    });
    ref.Send(2);
    Until([&] { return state->business.load() == 1; });
    ref.Send(999);
    AwaitFuture(awaitResumedFuture);
    ref.Send(3);
    AwaitFuture(blockingStartedFuture);
    auto blockingBaseline = TargetStatus(Snapshot(), id).lastResponseRound;
    Until([&] {
        auto snapshot = Snapshot();
        return TargetStatus(snapshot, id).lastResponseRound >= blockingBaseline + 2 &&
               snapshot.timeouts == 0;
    });
    ref.Send(2);
    Until([&] { return state->business.load() == 2; });
    Check(NoWatchdogTimeouts(sink));
    opener.Open();
    AwaitFuture(blockingResumedFuture);
    Check(state->business.load() == 2);
    ActorSystem::Stop();
}

struct FloodState {
    std::atomic<int> processed{0};
    std::atomic<bool> sawFull{false};
    std::atomic<bool> keep{true};
};

class FloodActor final : public Actor {
public:
    explicit FloodActor(std::shared_ptr<FloodState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr) override {
        state_->processed.fetch_add(1);
        if (!state_->keep.load()) {
            return;
        }
        try {
            Self().Send(0);
        } catch (...) {
        }
        if (!state_->sawFull.load()) {
            try {
                Self().Send(0);
            } catch (const RuntimeError& error) {
                if (error.Status() == ArMailboxFull) {
                    state_->sawFull.store(true);
                }
            }
        }
    }

    std::shared_ptr<FloodState> state_{};
};

static void MailboxFullFairnessAndTypeConflict() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.maxMailboxSize = 1;
    config.watchdogInterval = 50;
    config.name = UniqueName("wd-mail");
    ActorSystem::Start(config);
    auto state = std::make_shared<FloodState>();
    auto ref = ActorSystem::Instance().Spawn<FloodActor>({"flood"}, state);
    const auto id = ref.Id();
    ref.Send(std::numeric_limits<TypeId>::max());
    Until([&] {
        auto snapshot = Snapshot();
        return state->sawFull.load() && state->processed.load() >= 20 && HasTarget(snapshot, id) &&
               TargetStatus(snapshot, id).lastResponseRound >= 2 && snapshot.timeouts == 0;
    });
    state->keep.store(false);
    Check(state->sawFull.load());
    for (const auto& line : sink->Copy()) {
        Check(line.find("watchdog timeout") == std::string::npos);
    }
    Check(TargetStatus(Snapshot(), id).timeouts == 0);
    ActorSystem::Stop();
}

struct IdleState {
    std::promise<void> stopped{};
    std::atomic<int> starts{0};
    std::atomic<int> stops{0};
};

class IdleActor final : public Actor {
public:
    explicit IdleActor(std::shared_ptr<IdleState> state) : state_(std::move(state)) {}

private:
    void OnStart() override {
        state_->starts.fetch_add(1);
    }

    void OnStop(StopReason) override {
        state_->stops.fetch_add(1);
        state_->stopped.set_value();
    }

    void OnMessage(MessagePtr) override {}

    std::shared_ptr<IdleState> state_{};
};

static void IdleTimeoutReclaimed() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 20;
    config.name = UniqueName("wd-idle");
    ActorSystem::Start(config);
    auto state = std::make_shared<IdleState>();
    auto stoppedFuture = state->stopped.get_future();
    auto ref = ActorSystem::Instance().Spawn<IdleActor>({"idle-actor", 125ms}, state);
    const auto id = ref.Id();
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound >= 1;
    });
    AwaitFuture(stoppedFuture);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 1);
    Until([&] { return !HasTarget(Snapshot(), id); });
    Check(Snapshot().timeouts == 0);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();
}

static void DynamicAddRemoveRecreate() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 10;
    config.name = UniqueName("wd-dyn");
    ActorSystem::Start(config);
    Until([&] {
        auto snapshot = Snapshot();
        return snapshot.rounds >= 2 && snapshot.probesSent == 0 && snapshot.timeouts == 0;
    });
    auto stateA = std::make_shared<SimpleState>();
    auto first = ActorSystem::Instance().Spawn<SimpleActor>({"same"}, stateA);
    const auto firstId = first.Id();
    const auto epoch = CurrentEpoch();
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, firstId) &&
               TargetStatus(snapshot, firstId).lastResponseRound >= 1;
    });
    auto firstRound = TargetStatus(Snapshot(), firstId).lastResponseRound;
    Check(ActorSystem::Instance().StopActor(first));
    Until([&] { return !HasTarget(Snapshot(), firstId) && Snapshot().timeouts == 0; });
    auto stateB = std::make_shared<SimpleState>();
    auto second = ActorSystem::Instance().Spawn<SimpleActor>({"same"}, stateB);
    const auto secondId = second.Id();
    Check(secondId != firstId);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, secondId) &&
               TargetStatus(snapshot, secondId).lastResponseRound >= 1 && snapshot.timeouts == 0;
    });
    const auto ignoredBefore = Snapshot().ignored;
    detail::Acquire()->watchdog.NotifyResponse(
        detail::WatchdogResponse{epoch, firstId, firstRound, {}});
    Until([&] { return Snapshot().ignored > ignoredBefore; });
    Check(TargetStatus(Snapshot(), secondId).timeouts == 0);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();
}

static void LateDuplicateAndCrossRoundValidation() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 60;
    config.name = UniqueName("wd-late");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"late"}, state);
    const auto id = ref.Id();
    const auto epoch = CurrentEpoch();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastSentRound >= 1 &&
               snapshot.pending >= 1;
    });
    auto snapshot = Snapshot();
    const auto round = TargetStatus(snapshot, id).lastSentRound;
    const auto ignoredBefore = snapshot.ignored;
    auto& watchdog = detail::Acquire()->watchdog;
    watchdog.NotifyResponse(detail::WatchdogResponse{epoch + 1, id, round, {}});
    watchdog.NotifyResponse(detail::WatchdogResponse{epoch, id + 999, round, {}});
    watchdog.NotifyResponse(detail::WatchdogResponse{epoch, id, round + 999, {}});
    watchdog.NotifyResponse(
        detail::WatchdogResponse{epoch, id, round, detail::WatchdogClock::now() + 1s});
    Until([&] { return Snapshot().ignored >= ignoredBefore + 4; });
    auto afterInvalid = Snapshot();
    Check(afterInvalid.responses == 0);
    Check(afterInvalid.timeouts == 0);
    Check(TargetStatus(afterInvalid, id).lastResponseRound == 0);
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        auto matched = MatchingWarnings(lines, id);
        bool found = false;
        for (const auto& line : matched) {
            if (Field(line, "round") == std::to_string(round)) {
                found = true;
            }
        }
        return found;
    }));
    auto warnings = MatchingWarnings(sink->Copy(), id);
    ValidateWarnings(warnings, WarningSpec{config.name, epoch, "late", id, "60"});
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, id)).size() >= 2;
    }));
    auto afterTwo = Snapshot();
    auto twoWarnings = MatchingWarnings(sink->Copy(), id);
    Check(WarningRounds(twoWarnings).size() == twoWarnings.size());
    Check(afterTwo.pending <= 1);
    Until([&] {
        auto current = Snapshot();
        return current.pending >= 1 && HasTarget(current, id);
    });
    auto pendingSnapshot = Snapshot();
    const auto latestRound = TargetStatus(pendingSnapshot, id).lastSentRound;
    const auto responsesBefore = pendingSnapshot.responses;
    const auto ignoredBeforeTimely = pendingSnapshot.ignored;
    watchdog.NotifyResponse(detail::WatchdogResponse{epoch, id, latestRound, {}});
    Until([&] { return Snapshot().responses == responsesBefore + 1; });
    Check(TargetStatus(Snapshot(), id).lastResponseRound == latestRound);
    watchdog.NotifyResponse(detail::WatchdogResponse{epoch, id, latestRound, {}});
    Until([&] { return Snapshot().ignored > ignoredBeforeTimely; });
    Check(Snapshot().responses == responsesBefore + 1);
    Check(TargetStatus(Snapshot(), id).lastResponseRound == latestRound);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    Until([&] {
        auto current = Snapshot();
        return HasTarget(current, id) && TargetStatus(current, id).lastResponseRound > latestRound;
    });
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    ActorSystem::Stop();
}

static void BoundedBacklogAcrossRounds() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 10;
    config.name = UniqueName("wd-back");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"backlog"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).timeouts >= 4 &&
               snapshot.pending <= 1 &&
               snapshot.responseQueueSize <= snapshot.responseQueueCapacity;
    });
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, id)).size() >= 4;
    }));
    auto snapshot = Snapshot();
    Check(snapshot.targets.size() == 1);
    Check(snapshot.pending <= 1);
    Check(snapshot.responseQueueSize <= snapshot.responseQueueCapacity);
    auto warnings = MatchingWarnings(sink->Copy(), id);
    ValidateWarnings(warnings, WarningSpec{config.name, CurrentEpoch(), "backlog", id, "10"});
    Check(warnings.size() >= 4);
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    Until([&] {
        auto current = Snapshot();
        return HasTarget(current, id) && TargetStatus(current, id).lastResponseRound > 0;
    });
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    ActorSystem::Stop();
}

struct LimitState {
    std::promise<void> fiberStarted{};
};

class LimitActor final : public Actor {
public:
    explicit LimitActor(std::shared_ptr<LimitState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& context) -> std::any {
                state->fiberStarted.set_value();
                context.Await(WaitSpec::Message({99}));
                return {};
            });
        }
    }

    std::shared_ptr<LimitState> state_{};
};

static void LowResourceAndStatsUnaffected() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.maxActors = 1;
    config.maxFibers = 1;
    config.maxPendingCalls = 1;
    config.watchdogInterval = 10;
    config.name = UniqueName("wd-low");
    ActorSystem::Start(config);
    auto initial = ActorSystem::Instance().Stats();
    Check(initial.liveActors == 0);
    Check(initial.liveFibers == 0);
    Check(initial.liveStacks == 0);
    Check(initial.workerCount == 1);
    Check(initial.pendingCalls == 0);
    auto state = std::make_shared<LimitState>();
    auto fiberFuture = state->fiberStarted.get_future();
    auto ref = ActorSystem::Instance().Spawn<LimitActor>({"limit"}, state);
    auto extra = std::make_shared<SimpleState>();
    Expect(ArLimitReached,
           [&] { (void)ActorSystem::Instance().Spawn<SimpleActor>({"extra"}, extra); });
    ref.Send(1);
    AwaitFuture(fiberFuture);
    const auto id = ref.Id();
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound >= 2 &&
               snapshot.timeouts == 0;
    });
    auto stats = ActorSystem::Instance().Stats();
    Check(stats.workerCount == 1);
    Check(stats.liveActors == 1);
    Check(stats.liveFibers == 1);
    Check(stats.liveStacks == 1);
    Check(stats.pendingCalls == 0);
    Check(stats.droppedMessages == 0);
    Check(stats.callbackErrors == 0);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();
}

static void RestartAndStopRace() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    std::vector<uint64_t> epochs;
    for (int i = 0; i < 3; ++i) {
        ActorSystem::Config config;
        config.workerCount = 1;
        config.watchdogInterval = 10;
        config.name = UniqueName("wd-rst" + std::to_string(i));
        ActorSystem::Start(config);
        epochs.push_back(CurrentEpoch());
        auto state = std::make_shared<SimpleState>();
        auto ref = ActorSystem::Instance().Spawn<SimpleActor>({"target"}, state);
        const auto id = ref.Id();
        if (i == 0) {
            ActorSystem::Stop();
            Check(!ActorSystem::IsRunning());
            ActorSystem::Start(config);
            epochs.back() = CurrentEpoch();
            auto againState = std::make_shared<SimpleState>();
            auto again = ActorSystem::Instance().Spawn<SimpleActor>({"target"}, againState);
            const auto againId = again.Id();
            Until([&] {
                auto snapshot = Snapshot();
                return HasTarget(snapshot, againId) &&
                       TargetStatus(snapshot, againId).lastResponseRound >= 1;
            });
            Check(Snapshot().targets.size() == 1);
            Check(Snapshot().timeouts == 0);
            Check(NoWatchdogTimeouts(sink));
            ActorSystem::Stop();
            continue;
        }
        Until([&] {
            auto snapshot = Snapshot();
            return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound >= 1;
        });
        Check(Snapshot().targets.size() == 1);
        Check(Snapshot().timeouts == 0);
        Check(Snapshot().rounds >= 1);
        Check(NoWatchdogTimeouts(sink));
        ActorSystem::Stop();
        Check(!ActorSystem::IsRunning());
    }
    Check(epochs.size() == 3);
    Check(epochs[1] != epochs[0]);
    Check(epochs[2] != epochs[1]);
}

static void StoppedTargetRevoked() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 60;
    config.name = UniqueName("wd-revoked");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"revoked"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && snapshot.pending >= 1;
    });
    const auto revokedBefore = Snapshot().revoked;
    Check(ActorSystem::Instance().StopActor(ref));
    Until([&] {
        auto snapshot = Snapshot();
        return snapshot.revoked > revokedBefore && !HasTarget(snapshot, id) &&
               snapshot.pending == 0;
    });
    Check(Snapshot().timeouts == 0);
    Check(state->stops.load() == 0);
    Check(NoWatchdogTimeouts(sink));
    opener.Open();
    Until([&] { return state->stops.load() == 1; });
    ActorSystem::Stop();
}

struct ClosingState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> started{};
    std::promise<void> stopping{};
    std::promise<void> stopped{};
    std::atomic<int> stops{0};
};

class ClosingActor final : public Actor {
public:
    explicit ClosingActor(std::shared_ptr<ClosingState> state) : state_(std::move(state)) {}

private:
    void OnStart() override {
        state_->started.set_value();
    }

    void OnStop(StopReason) override {
        state_->stops.fetch_add(1);
        state_->stopping.set_value();
        state_->gate->Wait();
        state_->stopped.set_value();
    }

    void OnMessage(MessagePtr) override {}

    std::shared_ptr<ClosingState> state_{};
};

static void ClosingTargetFiltered() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 20;
    config.name = UniqueName("wd-closing");
    ActorSystem::Start(config);
    auto state = std::make_shared<ClosingState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto startedFuture = state->started.get_future();
    auto stoppingFuture = state->stopping.get_future();
    auto stoppedFuture = state->stopped.get_future();
    auto ref = ActorSystem::Instance().Spawn<ClosingActor>({"closing"}, state);
    AwaitFuture(startedFuture);
    Check(ActorSystem::Instance().StopActor(ref));
    AwaitFuture(stoppingFuture);
    auto engine = detail::Acquire();
    Check(engine->WatchdogActiveTargets().empty());
    Check(engine->WatchdogEnqueueRound(engine->epoch, 9999).empty());
    opener.Open();
    AwaitFuture(stoppedFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return !HasTarget(snapshot, ref.Id()) && snapshot.pending == 0;
    });
    Check(state->stops.load() == 1);
    Check(Snapshot().timeouts == 0);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();
}

static void GuardsAndRemovalValidation() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config disabled;
    disabled.workerCount = 1;
    disabled.watchdogInterval = 0;
    disabled.name = UniqueName("wd-gdis");
    ActorSystem::Start(disabled);
    auto disabledEngine = detail::Acquire();
    disabledEngine->watchdog.NotifyResponse(
        detail::WatchdogResponse{disabledEngine->epoch, 1, 1, {}});
    disabledEngine->watchdog.NotifyTargetRemoved(disabledEngine->epoch, 1);
    Check(disabledEngine->watchdog.Snapshot().rounds == 0);
    ActorSystem::Stop();

    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 60;
    config.name = UniqueName("wd-grd");
    ActorSystem::Start(config);
    auto engine = detail::Acquire();
    Throws<std::logic_error>([&] { engine->watchdog.Start(); });
    Check(engine->WatchdogEnqueueRound(engine->epoch + 1, 1).empty());
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"guarded"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && snapshot.pending >= 1;
    });
    const auto epoch = engine->epoch;
    const auto ignoredBefore = Snapshot().ignored;
    engine->watchdog.NotifyTargetRemoved(epoch + 1, id);
    Until([&] { return Snapshot().ignored > ignoredBefore; });
    const auto revokedBefore = Snapshot().revoked;
    engine->watchdog.NotifyTargetRemoved(epoch, id);
    Until([&] { return Snapshot().revoked > revokedBefore; });
    Check(!HasTarget(Snapshot(), id));
    opener.Open();
    AwaitFuture(resumedFuture);
    ActorSystem::Stop();
    Check(!ActorSystem::IsRunning());
    Check(engine->WatchdogActiveTargets().empty());
    Check(engine->WatchdogEnqueueRound(epoch, 1).empty());
    Throws<std::logic_error>([&] { engine->watchdog.Start(); });
    engine->watchdog.NotifyResponse(detail::WatchdogResponse{epoch, id, 1, {}});
    engine->watchdog.NotifyTargetRemoved(epoch, id);
}

struct RawHandlerReset {
    ~RawHandlerReset() {
        Log::SetHandler({});
        Log::SetLevel(LogLevel::Warn);
    }
};

struct FillState {
    std::shared_ptr<LogSink> sink{};
    std::atomic<bool> filled{false};
};

static void NotificationQueueBounded() {
    auto sink = std::make_shared<LogSink>();
    auto fill = std::make_shared<FillState>();
    fill->sink = sink;
    Log::SetLevel(LogLevel::Warn);
    RawHandlerReset reset;
    Log::SetHandler([fill](LogLevel level, std::string_view message) {
        fill->sink->Add(level, message);
        if (static_cast<int>(level) < static_cast<int>(LogLevel::Warn) ||
            message.find("watchdog timeout") == std::string_view::npos) {
            return;
        }
        if (fill->filled.exchange(true)) {
            return;
        }
        auto engine = detail::Acquire();
        const auto capacity = engine->watchdog.Snapshot().responseQueueCapacity;
        for (size_t i = 0; i < capacity + 2; ++i) {
            engine->watchdog.NotifyResponse(
                detail::WatchdogResponse{engine->epoch + 7, 999999, 1, {}});
        }
        for (int i = 0; i < 2; ++i) {
            engine->watchdog.NotifyTargetRemoved(engine->epoch + 7, 999999);
        }
    });
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 30;
    config.name = UniqueName("wd-qbound");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"bounded"}, state);
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return fill->filled.load() && snapshot.timeouts >= 1 && snapshot.dropped >= 4 &&
               snapshot.responseQueueSize <= snapshot.responseQueueCapacity;
    });
    Check(Snapshot().dropped >= 4);
    Check(!sink->Copy().empty());
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    ActorSystem::Stop();
}

static void TimelyResponseAcrossDeadline() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 200;
    config.name = UniqueName("wd-timely");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"timely"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastSentRound >= 1 &&
               snapshot.pending >= 1;
    });
    auto engine = detail::Acquire();
    const auto before = Snapshot();
    auto guard = BlockSchedulerOnEvent(engine->watchdog, engine->epoch);
    auto pending = detail::WatchdogTestAccess::Pending(
        detail::WatchdogTestAccess::Actor(engine->watchdog), id);
    Check(pending.round != 0);
    Check(Clock::now() < pending.deadline);
    engine->watchdog.NotifyResponse(detail::WatchdogResponse{engine->epoch, id, pending.round, {}});
    WaitUntilTime(pending.deadline + 20ms);
    guard.unlock();
    Until([&] {
        auto snapshot = Snapshot();
        auto status = TargetStatus(snapshot, id);
        return snapshot.responses > before.responses && status.lastResponseRound == pending.round &&
               snapshot.timeouts == before.timeouts;
    });
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastSentRound > pending.round;
    });
    auto after = Snapshot();
    Check(after.responses > before.responses);
    Check(after.timeouts == before.timeouts);
    Check(TargetStatus(after, id).timeouts == 0);
    Check(NoWatchdogTimeouts(sink));
    opener.Open();
    AwaitFuture(resumedFuture);
    ActorSystem::Stop();
}

static void LateResponseCannotEraseTimeout() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 200;
    config.name = UniqueName("wd-late-barrier");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"late-barrier"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastSentRound >= 1 &&
               snapshot.pending >= 1;
    });
    auto engine = detail::Acquire();
    const auto before = Snapshot();
    auto guard = BlockSchedulerOnEvent(engine->watchdog, engine->epoch);
    auto pending = detail::WatchdogTestAccess::Pending(
        detail::WatchdogTestAccess::Actor(engine->watchdog), id);
    Check(pending.round != 0);
    WaitUntilTime(pending.deadline + 20ms);
    engine->watchdog.NotifyResponse(detail::WatchdogResponse{engine->epoch, id, pending.round, {}});
    guard.unlock();
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        auto matched = MatchingWarnings(lines, id);
        for (const auto& line : matched) {
            if (Field(line, "round") == std::to_string(pending.round)) {
                return true;
            }
        }
        return false;
    }));
    auto warnings = MatchingWarnings(sink->Copy(), id);
    ValidateWarnings(warnings, WarningSpec{config.name, engine->epoch, "late-barrier", id, "200"});
    size_t matchingRound = 0;
    for (const auto& line : warnings) {
        if (Field(line, "round") == std::to_string(pending.round)) {
            ++matchingRound;
        }
    }
    Check(matchingRound == 1);
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).timeouts >= 1;
    });
    auto after = Snapshot();
    Check(after.responses == before.responses);
    Check(after.ignored > before.ignored);
    Check(TargetStatus(after, id).timeouts >= 1);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    ActorSystem::Stop();
}

struct TrafficFlood {
    std::shared_ptr<detail::Engine> engine{};
    std::atomic<bool> stop{false};
    std::thread thread{};

    explicit TrafficFlood(std::shared_ptr<detail::Engine> value) : engine(std::move(value)) {
        thread = std::thread([this] {
            while (!stop.load()) {
                engine->watchdog.NotifyResponse(
                    detail::WatchdogResponse{engine->epoch + 1, 999999, 1, {}});
                std::this_thread::yield();
            }
        });
    }

    void Stop() {
        stop.store(true);
        if (thread.joinable()) {
            thread.join();
        }
    }

    ~TrafficFlood() {
        Stop();
    }
};

static void ContinuousTrafficDoesNotStarveTimeout() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 30;
    config.name = UniqueName("wd-traffic");
    ActorSystem::Start(config);
    auto state = std::make_shared<BlockState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto enteredFuture = state->entered.get_future();
    auto resumedFuture = state->resumed.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"traffic"}, state);
    const auto id = ref.Id();
    ref.Send(1);
    AwaitFuture(enteredFuture);
    auto engine = detail::Acquire();
    TrafficFlood flood(engine);
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, id)).size() >= 2;
    }));
    auto warnings = MatchingWarnings(sink->Copy(), id);
    ValidateWarnings(warnings, WarningSpec{config.name, engine->epoch, "traffic", id, "30"});
    Check(warnings.size() >= 2);
    auto snapshot = Snapshot();
    Check(snapshot.targets.size() == 1);
    Check(snapshot.pending <= 1);
    Check(snapshot.responseQueueSize <= snapshot.responseQueueCapacity);
    Check(TargetStatus(snapshot, id).timeouts >= 2);
    Check(state->starts.load() == 1);
    Check(state->stops.load() == 0);
    flood.Stop();
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    ActorSystem::Stop();
}

static void WatchdogStartFailureRollback() {
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    config.watchdogInterval = 20;
    config.name = UniqueName("wd-rollback");
    detail::SetNextWatchdogStartFailureForTest(
        std::make_exception_ptr(std::runtime_error("watchdog start injected")));
    bool failed = false;
    try {
        ActorSystem::Start(config);
    } catch (const std::runtime_error& error) {
        failed = std::string(error.what()).find("watchdog start injected") != std::string::npos;
    }
    Check(failed);
    Check(!ActorSystem::IsRunning());
    Check(sink->WaitFor([](const std::vector<std::string>& lines) {
        for (const auto& line : lines) {
            if (line.find("system start failed") != std::string::npos) {
                return true;
            }
        }
        return false;
    }));
    ActorSystem::Start(config);
    auto state = std::make_shared<SimpleState>();
    auto ref = ActorSystem::Instance().Spawn<SimpleActor>({"recovered"}, state);
    const auto id = ref.Id();
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, id) && TargetStatus(snapshot, id).lastResponseRound >= 1 &&
               snapshot.timeouts == 0;
    });
    Check(Snapshot().rounds >= 1);
    Check(NoWatchdogTimeouts(sink));
    ActorSystem::Stop();
}

struct CallbackRejectState {
    std::atomic<bool> handled{false};
    std::atomic<bool> offMain{false};
    std::atomic<bool> stopRejected{false};
    std::atomic<bool> startRejected{false};
    std::atomic<bool> stillRunning{false};
    std::atomic<bool> done{false};
};

static void WatchdogCallbackStopRejected() {
    auto state = std::make_shared<CallbackRejectState>();
    RawHandlerReset reset;
    Log::SetLevel(LogLevel::Warn);
    const auto mainThread = std::this_thread::get_id();
    Log::SetHandler([state, mainThread](LogLevel level, std::string_view message) {
        if (static_cast<int>(level) < static_cast<int>(LogLevel::Warn) ||
            message.find("watchdog timeout") == std::string_view::npos) {
            return;
        }
        if (state->handled.exchange(true)) {
            return;
        }
        state->offMain.store(std::this_thread::get_id() != mainThread);
        try {
            ActorSystem::Stop();
        } catch (const std::logic_error&) {
            state->stopRejected.store(true);
        }
        try {
            ActorSystem::Start();
        } catch (const std::logic_error&) {
            state->startRejected.store(true);
        }
        state->stillRunning.store(ActorSystem::IsRunning());
        state->done.store(true);
    });
    ActorSystem::Config config;
    config.workerCount = 1;
    config.watchdogInterval = 15;
    config.name = UniqueName("wd-cb-reject");
    ActorSystem::Start(config);
    auto actorState = std::make_shared<BlockState>();
    actorState->gate = std::make_shared<Gate>();
    GateOpener opener(actorState->gate);
    auto enteredFuture = actorState->entered.get_future();
    auto resumedFuture = actorState->resumed.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"callback"}, actorState);
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Until([&] { return state->done.load(); });
    Check(state->offMain.load());
    Check(state->stopRejected.load());
    Check(state->startRejected.load());
    Check(state->stillRunning.load());
    Check(ActorSystem::IsRunning());
    opener.Open();
    AwaitFuture(resumedFuture);
    ActorSystem::Stop();
}

static std::atomic<bool> tlsReenterEnabled{false};
static std::atomic<bool> tlsEntered{false};
static std::atomic<bool> tlsReturned{false};

struct WatchdogTlsProbe {
    void Arm() noexcept {}

    ~WatchdogTlsProbe() {
        tlsEntered.store(true);
        if (tlsReenterEnabled.load()) {
            ActorSystem::Stop();
        }
        tlsReturned.store(true);
    }
};

static thread_local WatchdogTlsProbe watchdogTlsProbe;

static void TouchWatchdogTlsProbe() {
    watchdogTlsProbe.Arm();
}

static int ChildTlsMain(char** argv) {
    return Run([&] {
        const std::string mode = argv[2];
        const std::string resultPath = argv[3];
        tlsReenterEnabled.store(mode == "reenter");
        tlsEntered.store(false);
        tlsReturned.store(false);
        RawHandlerReset reset;
        Log::SetLevel(LogLevel::Warn);
        auto armed = std::make_shared<std::promise<void>>();
        auto armedFuture = armed->get_future();
        auto once = std::make_shared<std::atomic<bool>>(false);
        Log::SetHandler([armed, once](LogLevel level, std::string_view message) {
            if (static_cast<int>(level) < static_cast<int>(LogLevel::Warn) ||
                message.find("watchdog timeout") == std::string_view::npos) {
                return;
            }
            if (once->exchange(true)) {
                return;
            }
            TouchWatchdogTlsProbe();
            armed->set_value();
        });
        ActorSystem::Config config;
        config.workerCount = 1;
        config.watchdogInterval = 15;
        config.name = UniqueName("wd-tls");
        ActorSystem::Start(config);
        auto state = std::make_shared<BlockState>();
        state->gate = std::make_shared<Gate>();
        GateOpener opener(state->gate);
        auto enteredFuture = state->entered.get_future();
        auto resumedFuture = state->resumed.get_future();
        auto ref = ActorSystem::Instance().Spawn<BlockedActor>({"tls"}, state);
        ref.Send(1);
        AwaitFuture(enteredFuture);
        Check(armedFuture.wait_for(5s) == std::future_status::ready);
        armedFuture.get();
        opener.Open();
        AwaitFuture(resumedFuture);
        ActorSystem::Stop();
        Check(tlsEntered.load());
        Check(tlsReturned.load());
        Check(!ActorSystem::IsRunning());
        std::ofstream output(resultPath);
        output << "entered=1\nreturned=1\nouterStopped=1\n";
        output << "mode=" << mode << "\n";
    });
}

struct ChildState {
    std::promise<void> quit{};
    std::atomic<int> messages{0};
};

class ChildActor final : public Actor {
public:
    explicit ChildActor(std::shared_ptr<ChildState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        state_->messages.fetch_add(1);
        try {
            (void)message->Reply(message->Type());
        } catch (...) {
        }
        if (message->Type() == kQuitType) {
            state_->quit.set_value();
        }
    }

    std::shared_ptr<ChildState> state_{};
};

struct ChildSummary {
    uint64_t epoch{};
    uint64_t responses{};
    uint64_t timeouts{};
    uint64_t rounds{};
    uint64_t messages{};
    int64_t intervalMs{};
    std::vector<std::string> logs{};
};

static ChildSummary ReadChildSummary(const std::string& path) {
    ChildSummary summary;
    std::ifstream input(path);
    Check(input.good());
    std::string line;
    while (std::getline(input, line)) {
        if (line.rfind("LOG ", 0) == 0) {
            summary.logs.push_back(line.substr(4));
        } else if (line.rfind("epoch=", 0) == 0) {
            summary.epoch = std::stoull(line.substr(6));
        } else if (line.rfind("responses=", 0) == 0) {
            summary.responses = std::stoull(line.substr(10));
        } else if (line.rfind("timeouts=", 0) == 0) {
            summary.timeouts = std::stoull(line.substr(9));
        } else if (line.rfind("rounds=", 0) == 0) {
            summary.rounds = std::stoull(line.substr(7));
        } else if (line.rfind("messages=", 0) == 0) {
            summary.messages = std::stoull(line.substr(9));
        } else if (line.rfind("intervalMs=", 0) == 0) {
            summary.intervalMs = std::stoll(line.substr(11));
        }
    }
    return summary;
}

static int ChildMain(char** argv) {
    return Run([&] {
        const std::string systemName = argv[2];
        const std::string actorName = argv[3];
        const std::string logPath = argv[4];
        const std::string readyPath = argv[5];
        const auto interval = std::stoll(argv[6]);
        auto sink = std::make_shared<LogSink>();
        LogGuard logs(sink);
        ActorSystem::Config config;
        config.name = systemName;
        config.workerCount = 1;
        config.enableIpc = true;
        config.watchdogInterval = interval;
        ActorSystem::Start(config);
        auto state = std::make_shared<ChildState>();
        auto quitFuture = state->quit.get_future();
        auto ref = ActorSystem::Instance().Spawn<ChildActor>({actorName}, state);
        Until([&] {
            auto snapshot = Snapshot();
            return HasTarget(snapshot, ref.Id()) &&
                   TargetStatus(snapshot, ref.Id()).lastResponseRound >= 1;
        });
        {
            std::ofstream ready(readyPath);
            ready << "ready\n";
        }
        Check(quitFuture.wait_for(10s) == std::future_status::ready);
        quitFuture.get();
        auto snapshot = Snapshot();
        const auto epoch = CurrentEpoch();
        ActorSystem::Stop();
        std::ofstream output(logPath);
        output << "epoch=" << epoch << "\n";
        output << "responses=" << snapshot.responses << "\n";
        output << "timeouts=" << snapshot.timeouts << "\n";
        output << "rounds=" << snapshot.rounds << "\n";
        output << "messages=" << state->messages.load() << "\n";
        output << "intervalMs=" << snapshot.intervalMs << "\n";
        for (const auto& line : sink->Copy()) {
            output << "LOG " << line << "\n";
        }
    });
}

static void WaitForReadyFile(const std::string& path) {
    const auto limit = Clock::now() + 5s;
    while (Clock::now() < limit) {
        std::ifstream input(path);
        std::string text;
        if (input && std::getline(input, text) && text == "ready") {
            return;
        }
        std::this_thread::sleep_for(1ms);
    }
    Check(false);
}

struct ChildGuard {
    pid_t pid = 0;
    bool reaped = false;
    ~ChildGuard() {
        if (!reaped && pid > 0) {
            ::kill(pid, SIGKILL);
            int status{};
            (void)::waitpid(pid, &status, 0);
        }
    }
    int Wait() {
        int status{};
        Check(::waitpid(pid, &status, 0) == pid);
        reaped = true;
        return status;
    }
};

struct TempDir {
    std::string path{};
    std::string childLog{};
    std::string ready{};

    TempDir() {
        char pattern[] = "/tmp/actor-watchdog-XXXXXX";
        char* created = ::mkdtemp(pattern);
        Check(created != nullptr);
        path = created;
        childLog = path + "/child.log";
        ready = path + "/ready";
    }

    ~TempDir() {
        (void)::unlink(childLog.c_str());
        (void)::unlink(ready.c_str());
        (void)::rmdir(path.c_str());
    }
};

static bool WaitBounded(pid_t pid, int& status) {
    const auto limit = Clock::now() + 5s;
    for (;;) {
        const pid_t done = ::waitpid(pid, &status, WNOHANG);
        if (done == pid) {
            return true;
        }
        if (done < 0 || Clock::now() >= limit) {
            return false;
        }
        std::this_thread::sleep_for(1ms);
    }
}

static bool FileContains(const std::string& path, const std::string& needle) {
    std::ifstream input(path);
    std::string line;
    while (std::getline(input, line)) {
        if (line == needle) {
            return true;
        }
    }
    return false;
}

static void WatchdogThreadExitReentrantStop(char* executable) {
    for (const std::string mode : {"control", "reenter"}) {
        TempDir temp;
        pid_t child{};
        char* args[] = {executable, const_cast<char*>("watchdog-tls-child"),
                        const_cast<char*>(mode.c_str()), const_cast<char*>(temp.childLog.c_str()),
                        nullptr};
        Check(::posix_spawn(&child, executable, nullptr, nullptr, args, environ) == 0);
        ChildGuard guard{child, false};
        int status{};
        const bool exited = WaitBounded(child, status);
        if (!exited) {
            ::kill(child, SIGKILL);
            int ignored{};
            (void)::waitpid(child, &ignored, 0);
            guard.reaped = true;
        }
        Check(exited);
        guard.reaped = true;
        Check(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        Check(FileContains(temp.childLog, "entered=1"));
        Check(FileContains(temp.childLog, "returned=1"));
        Check(FileContains(temp.childLog, "outerStopped=1"));
        Check(FileContains(temp.childLog, "mode=" + mode));
    }
}

static void CrossProcessIsolation(char* executable) {
    TempDir temp;
    auto sink = std::make_shared<LogSink>();
    LogGuard logs(sink);
    const std::string parentSystem = UniqueName("wdp");
    const std::string childSystem = UniqueName("wdc");
    const std::string actorName = "target";
    pid_t child{};
    const char* intervalArg = "25";
    char* args[] = {executable,
                    const_cast<char*>("watchdog-child"),
                    const_cast<char*>(childSystem.c_str()),
                    const_cast<char*>(actorName.c_str()),
                    const_cast<char*>(temp.childLog.c_str()),
                    const_cast<char*>(temp.ready.c_str()),
                    const_cast<char*>(intervalArg),
                    nullptr};
    Check(::posix_spawn(&child, executable, nullptr, nullptr, args, environ) == 0);
    ChildGuard guard{child, false};
    auto parentState = std::make_shared<BlockState>();
    parentState->gate = std::make_shared<Gate>();
    GateOpener opener(parentState->gate);
    auto enteredFuture = parentState->entered.get_future();
    auto resumedFuture = parentState->resumed.get_future();
    auto recoveredFuture = parentState->recovered.get_future();
    ActorSystem::Config config;
    config.name = parentSystem;
    config.workerCount = 1;
    config.enableIpc = true;
    config.watchdogInterval = 15;
    ActorSystem::Start(config);
    const auto parentEpoch = CurrentEpoch();
    auto ref = ActorSystem::Instance().Spawn<BlockedActor>({actorName}, parentState);
    const auto parentId = ref.Id();
    Until([&] {
        auto snapshot = Snapshot();
        return HasTarget(snapshot, parentId) &&
               TargetStatus(snapshot, parentId).lastResponseRound >= 1;
    });
    WaitForReadyFile(temp.ready);
    ref.Send(1);
    AwaitFuture(enteredFuture);
    Check(sink->WaitFor([&](const std::vector<std::string>& lines) {
        return WarningRounds(MatchingWarnings(lines, parentId)).size() >= 2;
    }));
    auto parentWarnings = MatchingWarnings(sink->Copy(), parentId);
    ValidateWarnings(parentWarnings,
                     WarningSpec{parentSystem, parentEpoch, actorName, parentId, "15"});
    for (const auto& line : sink->Copy()) {
        Check(line.find("system=" + parentSystem) != std::string::npos);
        Check(line.find(childSystem) == std::string::npos);
    }
    ArAddress target{childSystem.c_str(), actorName.c_str()};
    ArResponse response{};
    const std::vector<TypeId> types{0U, 1U, 2U, 999999U, std::numeric_limits<TypeId>::max()};
    for (auto type : types) {
        Check(ArCall(target, {type, nullptr, 0}, &response, 2000) == ArOk);
    }
    Check(ArCall(target, {kQuitType, nullptr, 0}, &response, 2000) == ArOk);
    int status = guard.Wait();
    Check(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    auto summary = ReadChildSummary(temp.childLog);
    Check(summary.epoch != parentEpoch);
    Check(summary.responses > 0);
    Check(summary.timeouts == 0);
    Check(summary.rounds > 0);
    Check(summary.messages >= 6);
    Check(summary.intervalMs == 25);
    for (const auto& line : summary.logs) {
        Check(line.find("watchdog timeout") == std::string::npos);
    }
    Check(Snapshot().timeouts >= 2);
    Check(Snapshot().intervalMs == 15);
    opener.Open();
    AwaitFuture(resumedFuture);
    ref.Send(2);
    AwaitFuture(recoveredFuture);
    Check(parentState->starts.load() == 1);
    Check(parentState->stops.load() == 0);
    Check(Snapshot().responses > 0);
    ActorSystem::Stop();
}

int main(int argc, char** argv) {
    if (argc > 1 && std::string(argv[1]) == "watchdog-child") {
        return ChildMain(argv);
    }
    if (argc > 1 && std::string(argv[1]) == "watchdog-tls-child") {
        return ChildTlsMain(argv);
    }
    return Run([&] {
        DefaultAndDisabled();
        InvalidIntervals();
        ActiveProbesAndIntervals();
        BlockedWorkerTimeoutAndRecovery();
        StartupBlockedTimeoutAndRecovery();
        MultiWorkerHealthyAndFastSlow();
        SuspendedCoroutineStillResponds();
        MailboxFullFairnessAndTypeConflict();
        IdleTimeoutReclaimed();
        DynamicAddRemoveRecreate();
        LateDuplicateAndCrossRoundValidation();
        BoundedBacklogAcrossRounds();
        LowResourceAndStatsUnaffected();
        RestartAndStopRace();
        StoppedTargetRevoked();
        ClosingTargetFiltered();
        GuardsAndRemovalValidation();
        NotificationQueueBounded();
        WatchdogStartFailureRollback();
        TimelyResponseAcrossDeadline();
        LateResponseCannotEraseTimeout();
        ContinuousTrafficDoesNotStarveTimeout();
        WatchdogCallbackStopRejected();
        WatchdogThreadExitReentrantStop(argv[0]);
        CrossProcessIsolation(argv[0]);
    });
}
