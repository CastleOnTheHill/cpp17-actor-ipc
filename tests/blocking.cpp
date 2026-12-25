#include "job.h"
#include <atomic>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using Context = CoroutineContext;
using Wait = WaitSpec;
using Reason = WakeReason;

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

template <class T> T AwaitFuture(std::future<T>& future) {
    Check(future.wait_for(5s) == std::future_status::ready);
    return future.get();
}

class EchoActor final : public Actor {
public:
    explicit EchoActor(std::shared_ptr<std::promise<int>> done) : done_(std::move(done)) {}

private:
    void OnMessage(MessagePtr message) override {
        done_->set_value(static_cast<int>(message->Type()));
    }

    std::shared_ptr<std::promise<int>> done_{};
};

static void OffloadKeepsWorkerFree() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 8;
    ActorSystem::Start(config);
    auto gate = std::make_shared<Gate>();
    GateOpener opener(gate);
    auto started = std::make_shared<std::promise<void>>();
    auto startedFuture = started->get_future();
    auto resultDone = std::make_shared<std::promise<int>>();
    auto resultFuture = resultDone->get_future();
    auto workerThread = std::make_shared<std::thread::id>();
    auto poolThread = std::make_shared<std::thread::id>();
    auto jobDone = std::make_shared<std::promise<void>>();
    auto jobFuture = jobDone->get_future();
    auto ref = ActorSystem::Instance().Spawn<Job>(
        {},
        [gate, started, resultDone, workerThread, poolThread](Context& context) -> std::any {
            *workerThread = std::this_thread::get_id();
            auto value = context.RunBlocking([gate, started, poolThread] {
                *poolThread = std::this_thread::get_id();
                started->set_value();
                gate->Wait();
                return 41;
            });
            Check(value == 41);
            Check(std::this_thread::get_id() == *workerThread);
            resultDone->set_value(value);
            return {};
        },
        jobDone);
    ref.Send(1);
    AwaitFuture(startedFuture);
    auto echoDone = std::make_shared<std::promise<int>>();
    auto echoFuture = echoDone->get_future();
    auto echo = ActorSystem::Instance().Spawn<EchoActor>({"echo"}, echoDone);
    echo.Send(17);
    Check(AwaitFuture(echoFuture) == 17);
    opener.Open();
    AwaitFuture(jobFuture);
    Check(resultFuture.get() == 41);
    Check(*workerThread != *poolThread);
    Check(ActorSystem::Instance().StopActor(ref));
    ActorSystem::Stop();
}

static void ImmediateValuesVoidAndExceptions() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 2;
    config.maxBlockingQueue = 8;
    ActorSystem::Start(config);
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    auto ref = ActorSystem::Instance().Spawn<Job>(
        {},
        [](Context& context) -> std::any {
            auto first = context.RunBlocking([] { return 7; });
            Check(first == 7);
            for (int i = 0; i < 64; ++i) {
                auto value = context.RunBlocking([i] { return i * 3; });
                Check(value == i * 3);
            }
            auto ran = std::make_shared<std::atomic<bool>>(false);
            context.RunBlocking([ran] { ran->store(true); });
            Check(ran->load());
            bool caught = false;
            try {
                context.RunBlocking([]() -> int { throw std::domain_error("blocking boom"); });
            } catch (const std::domain_error& error) {
                Check(std::string(error.what()) == "blocking boom");
                caught = true;
            }
            Check(caught);
            try {
                throw std::runtime_error("active handler");
            } catch (const std::runtime_error&) {
                Throws<std::logic_error>([&] { context.RunBlocking([] { return 1; }); });
            }
            auto after = context.RunBlocking([] { return std::string("ok"); });
            Check(after == "ok");
            return {};
        },
        done);
    ref.Send(1);
    AwaitFuture(future);
    auto failure = std::make_shared<std::promise<void>>();
    auto failureFuture = failure->get_future();
    auto failed = ActorSystem::Instance().Spawn<Job>(
        {},
        [](Context& context) -> std::any {
            (void)context.RunBlocking([]() -> int { throw std::range_error("uncaught blocking"); });
            return {};
        },
        failure);
    failed.Send(1);
    Throws<std::range_error>([&] { AwaitFuture(failureFuture); });
    ActorSystem::Stop();
}

static void MoveOnlyCallableAndResult() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    TestJob([](Context& context) -> std::any {
        auto first = context.RunBlocking([value = std::make_unique<int>(41)]() mutable {
            return std::make_unique<int>(*value + 1);
        });
        Check(first && *first == 42);
        auto second = context.RunBlocking(
            [value = std::make_unique<int>(7)]() mutable { return std::move(value); });
        Check(second && *second == 7);
        return {};
    });
    ActorSystem::Stop();
}

struct ConcurrentState {
    std::mutex mutex{};
    std::condition_variable changed{};
    int entered = 0;
    int target = 0;
};

static void ConcurrentResults() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 4;
    config.maxBlockingQueue = 16;
    ActorSystem::Start(config);
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    auto ref = ActorSystem::Instance().Spawn<Job>(
        {},
        [](Context& context) -> std::any {
            auto state = std::make_shared<ConcurrentState>();
            state->target = 4;
            std::vector<FiberId> children;
            for (int i = 0; i < 4; ++i) {
                children.push_back(context.Spawn([state, i](Context& child) -> std::any {
                    auto value = child.RunBlocking([state, i] {
                        std::unique_lock lock(state->mutex);
                        ++state->entered;
                        state->changed.notify_all();
                        bool ready = state->changed.wait_for(
                            lock, 5s, [&] { return state->entered == state->target; });
                        if (!ready) {
                            throw std::runtime_error("blocking tasks did not overlap");
                        }
                        return i * 11;
                    });
                    Check(value == i * 11);
                    return value;
                }));
            }
            std::vector<Wait> waits;
            for (auto id : children) {
                waits.push_back(Wait::Child(id));
            }
            auto joined = context.Await(Wait::All(std::move(waits)));
            joined.RethrowIfError();
            Check(joined.children.size() == 4);
            for (int i = 0; i < 4; ++i) {
                Check(joined.children[i].As<int>() == i * 11);
            }
            return {};
        },
        done);
    ref.Send(1);
    AwaitFuture(future);
    ActorSystem::Stop();
}

struct SaturationState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> started{};
    std::promise<int> queued{};
    std::promise<ArStatus> rejected{};
    std::promise<int> recovered{};
    std::atomic<int> queuedInvoked{0};
    std::atomic<int> rejectedInvoked{0};
};

class SaturationActor final : public Actor {
public:
    explicit SaturationActor(std::shared_ptr<SaturationState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& context) -> std::any {
                auto value = context.RunBlocking([state] {
                    state->queuedInvoked.fetch_add(1);
                    state->gate->Wait();
                    return 2;
                });
                state->queued.set_value(value);
                return {};
            });
            Start([state = state_](Context& context) -> std::any {
                try {
                    auto value = context.RunBlocking([state] {
                        state->rejectedInvoked.fetch_add(1);
                        return 3;
                    });
                    state->rejected.set_value(ArOk);
                    (void)value;
                } catch (const RuntimeError& error) {
                    state->rejected.set_value(error.Status());
                }
                return {};
            });
        } else if (message->Type() == 2) {
            Start([state = state_](Context& context) -> std::any {
                auto value = context.RunBlocking([] { return 4; });
                state->recovered.set_value(value);
                return {};
            });
        }
    }

    std::shared_ptr<SaturationState> state_{};
};

static void SaturationAndRecovery() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 1;
    ActorSystem::Start(config);
    auto state = std::make_shared<SaturationState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto startedFuture = state->started.get_future();
    auto queuedFuture = state->queued.get_future();
    auto rejectedFuture = state->rejected.get_future();
    auto recoveredFuture = state->recovered.get_future();
    auto holderDone = std::make_shared<std::promise<void>>();
    auto holderFuture = holderDone->get_future();
    auto holder = ActorSystem::Instance().Spawn<Job>(
        {},
        [state](Context& context) -> std::any {
            auto value = context.RunBlocking([state] {
                state->started.set_value();
                state->gate->Wait();
                return 1;
            });
            Check(value == 1);
            return {};
        },
        holderDone);
    holder.Send(1);
    AwaitFuture(startedFuture);
    auto actor = ActorSystem::Instance().Spawn<SaturationActor>({"saturation"}, state);
    actor.Send(1);
    Check(AwaitFuture(rejectedFuture) == ArLimitReached);
    Check(state->rejectedInvoked.load() == 0);
    opener.Open();
    AwaitFuture(holderFuture);
    Check(AwaitFuture(queuedFuture) == 2);
    Check(state->queuedInvoked.load() == 1);
    Check(state->rejectedInvoked.load() == 0);
    actor.Send(2);
    Check(AwaitFuture(recoveredFuture) == 4);
    ActorSystem::Stop();
}

struct PendingCancelState {
    std::promise<void> done{};
    std::atomic<int> invoked{0};
    std::atomic<bool> resumed{false};
    bool canceled = false;
    Reason reason = Reason::Error;
};

class PendingCancelActor final : public Actor {
public:
    explicit PendingCancelActor(std::shared_ptr<PendingCancelState> state)
        : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& parent) -> std::any {
                auto child = parent.Spawn([state](Context& child) -> std::any {
                    child.Self().Send(100);
                    (void)child.RunBlocking([state] {
                        state->invoked.fetch_add(1);
                        return 5;
                    });
                    state->resumed = true;
                    return {};
                });
                parent.Await(WaitSpec::Message({100}));
                state->canceled = parent.Cancel(child);
                auto result = parent.Await(WaitSpec::Child(child));
                state->reason = result.reason;
                state->done.set_value();
                return {};
            });
        }
    }

    std::shared_ptr<PendingCancelState> state_{};
};

static void PendingCancellationSkipsTask() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto gate = std::make_shared<Gate>();
    GateOpener opener(gate);
    auto started = std::make_shared<std::promise<void>>();
    auto startedFuture = started->get_future();
    auto holderDone = std::make_shared<std::promise<void>>();
    auto holderFuture = holderDone->get_future();
    auto holder = ActorSystem::Instance().Spawn<Job>(
        {},
        [gate, started](Context& context) -> std::any {
            auto value = context.RunBlocking([gate, started] {
                started->set_value();
                gate->Wait();
                return 1;
            });
            Check(value == 1);
            return {};
        },
        holderDone);
    holder.Send(1);
    AwaitFuture(startedFuture);
    auto state = std::make_shared<PendingCancelState>();
    auto doneFuture = state->done.get_future();
    auto actor = ActorSystem::Instance().Spawn<PendingCancelActor>({"pending"}, state);
    actor.Send(1);
    AwaitFuture(doneFuture);
    Check(state->canceled);
    Check(state->reason == Reason::Cancelled);
    Check(state->invoked.load() == 0);
    Check(!state->resumed.load());
    opener.Open();
    AwaitFuture(holderFuture);
    auto recoveryDone = std::make_shared<std::promise<void>>();
    auto recoveryFuture = recoveryDone->get_future();
    auto recovery = ActorSystem::Instance().Spawn<Job>(
        {},
        [](Context& context) -> std::any {
            auto value = context.RunBlocking([] { return 7; });
            Check(value == 7);
            return {};
        },
        recoveryDone);
    recovery.Send(1);
    AwaitFuture(recoveryFuture);
    Check(state->invoked.load() == 0);
    Check(!state->resumed.load());
    ActorSystem::Stop();
}

struct InFlightCancelState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> started{};
    std::promise<void> lateDone{};
    std::promise<void> done{};
    std::atomic<bool> resumed{false};
    std::atomic<int> value{0};
    bool canceled = false;
    Reason reason = Reason::Error;
};

class InFlightCancelActor final : public Actor {
public:
    explicit InFlightCancelActor(std::shared_ptr<InFlightCancelState> state)
        : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& parent) -> std::any {
                auto child = parent.Spawn([state](Context& child) -> std::any {
                    auto result = child.RunBlocking([state] {
                        state->started.set_value();
                        state->gate->Wait();
                        state->lateDone.set_value();
                        return 99;
                    });
                    state->resumed = true;
                    state->value = result;
                    return {};
                });
                parent.Await(WaitSpec::Message({2}));
                state->canceled = parent.Cancel(child);
                auto result = parent.Await(WaitSpec::Child(child));
                state->reason = result.reason;
                state->done.set_value();
                return {};
            });
        }
    }

    std::shared_ptr<InFlightCancelState> state_{};
};

static void InFlightCancellationDropsLateResult() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto state = std::make_shared<InFlightCancelState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto startedFuture = state->started.get_future();
    auto lateDoneFuture = state->lateDone.get_future();
    auto doneFuture = state->done.get_future();
    auto actor = ActorSystem::Instance().Spawn<InFlightCancelActor>({"inflight"}, state);
    actor.Send(1);
    AwaitFuture(startedFuture);
    actor.Send(2);
    AwaitFuture(doneFuture);
    Check(state->canceled);
    Check(state->reason == Reason::Cancelled);
    Check(!state->resumed.load());
    Check(state->value.load() == 0);
    opener.Open();
    AwaitFuture(lateDoneFuture);
    auto recoveryDone = std::make_shared<std::promise<void>>();
    auto recoveryFuture = recoveryDone->get_future();
    auto recovery = ActorSystem::Instance().Spawn<Job>(
        {},
        [](Context& context) -> std::any {
            auto value = context.RunBlocking([] { return 7; });
            Check(value == 7);
            return {};
        },
        recoveryDone);
    recovery.Send(1);
    AwaitFuture(recoveryFuture);
    Check(!state->resumed.load());
    Check(state->value.load() == 0);
    ActorSystem::Stop();
}

struct CloseState {
    std::shared_ptr<Gate> gate{};
    std::promise<void> started{};
    std::promise<void> lateDone{};
    std::promise<void> stopped{};
    std::atomic<bool> resumed{false};
};

class BlockingCloseActor final : public Actor {
public:
    explicit BlockingCloseActor(std::shared_ptr<CloseState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& context) -> std::any {
                auto value = context.RunBlocking([state] {
                    state->started.set_value();
                    state->gate->Wait();
                    state->lateDone.set_value();
                    return 99;
                });
                state->resumed = true;
                (void)value;
                return {};
            });
        }
    }

    void OnStop(StopReason) override {
        state_->stopped.set_value();
    }

    std::shared_ptr<CloseState> state_{};
};

static void ActorCloseCancelsBlocking() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto state = std::make_shared<CloseState>();
    state->gate = std::make_shared<Gate>();
    GateOpener opener(state->gate);
    auto startedFuture = state->started.get_future();
    auto lateDoneFuture = state->lateDone.get_future();
    auto stoppedFuture = state->stopped.get_future();
    auto ref = ActorSystem::Instance().Spawn<BlockingCloseActor>({"closing"}, state);
    ref.Send(1);
    AwaitFuture(startedFuture);
    Check(ActorSystem::Instance().StopActor(ref));
    AwaitFuture(stoppedFuture);
    Check(!state->resumed.load());
    Check(ActorSystem::Instance().Stats().liveFibers == 0);
    opener.Open();
    AwaitFuture(lateDoneFuture);
    Check(!state->resumed.load());
    ActorSystem::Stop();
}

struct QueueState {
    std::promise<void> submitted{};
    std::atomic<int> invoked{0};
};

class QueueActor final : public Actor {
public:
    explicit QueueActor(std::shared_ptr<QueueState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& context) -> std::any {
                (void)context.RunBlocking([state] {
                    state->invoked.fetch_add(1);
                    return 5;
                });
                return {};
            });
            Start([state = state_](Context&) -> std::any {
                state->submitted.set_value();
                return {};
            });
        }
    }

    std::shared_ptr<QueueState> state_{};
};

static void ShutdownAndRestart() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto closeState = std::make_shared<CloseState>();
    closeState->gate = std::make_shared<Gate>();
    GateOpener opener(closeState->gate);
    auto startedFuture = closeState->started.get_future();
    auto lateDoneFuture = closeState->lateDone.get_future();
    auto holder = ActorSystem::Instance().Spawn<BlockingCloseActor>({"holder"}, closeState);
    holder.Send(1);
    AwaitFuture(startedFuture);
    auto queueState = std::make_shared<QueueState>();
    auto submittedFuture = queueState->submitted.get_future();
    auto queued = ActorSystem::Instance().Spawn<QueueActor>({"queued"}, queueState);
    queued.Send(1);
    AwaitFuture(submittedFuture);
    auto stopStarted = std::make_shared<std::promise<void>>();
    auto stopStartedFuture = stopStarted->get_future();
    auto stopDone = std::make_shared<std::promise<void>>();
    auto stopDoneFuture = stopDone->get_future();
    std::thread stopper([stopStarted, stopDone] {
        stopStarted->set_value();
        ActorSystem::Stop();
        stopDone->set_value();
    });
    AwaitFuture(stopStartedFuture);
    Check(stopDoneFuture.wait_for(100ms) == std::future_status::timeout);
    opener.Open();
    AwaitFuture(stopDoneFuture);
    stopper.join();
    Check(!ActorSystem::IsRunning());
    Check(queueState->invoked.load() == 0);
    AwaitFuture(lateDoneFuture);
    ActorSystem::Start(config);
    TestJob([](Context& context) -> std::any {
        auto value = context.RunBlocking([] { return 13; });
        Check(value == 13);
        return {};
    });
    ActorSystem::Stop();
}

struct RejectState {
    std::promise<void> started{};
    std::promise<void> done{};
    std::atomic<bool> release{false};
    ArStatus status = ArOk;
};

class BusyActor final : public Actor {
public:
    explicit BusyActor(std::shared_ptr<RejectState> state) : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& context) -> std::any {
                state->started.set_value();
                while (!state->release.load()) {
                    std::this_thread::yield();
                }
                try {
                    (void)context.RunBlocking([] { return 1; });
                    state->status = ArOk;
                } catch (const RuntimeError& error) {
                    state->status = error.Status();
                }
                state->done.set_value();
                return {};
            });
        }
    }

    std::shared_ptr<RejectState> state_{};
};

static void ShutdownRejectsNewTask() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto state = std::make_shared<RejectState>();
    auto startedFuture = state->started.get_future();
    auto doneFuture = state->done.get_future();
    auto ref = ActorSystem::Instance().Spawn<BusyActor>({"busy"}, state);
    ref.Send(1);
    AwaitFuture(startedFuture);
    auto stopDone = std::make_shared<std::promise<void>>();
    auto stopDoneFuture = stopDone->get_future();
    std::thread stopper([stopDone] {
        ActorSystem::Stop();
        stopDone->set_value();
    });
    Until([&] { return !ActorSystem::Instance().Find("busy").has_value(); });
    state->release.store(true);
    AwaitFuture(doneFuture);
    AwaitFuture(stopDoneFuture);
    stopper.join();
    Check(state->status == ArSystemStopping);
    Check(!ActorSystem::IsRunning());
}

struct ReenterOnDestroy {
    std::shared_ptr<std::atomic<bool>> entered_{};
    std::shared_ptr<std::atomic<bool>> returned_{};
    std::shared_ptr<std::promise<void>> signal_{};

    ReenterOnDestroy(std::shared_ptr<std::atomic<bool>> entered,
                     std::shared_ptr<std::atomic<bool>> returned,
                     std::shared_ptr<std::promise<void>> signal)
        : entered_(std::move(entered)), returned_(std::move(returned)), signal_(std::move(signal)) {
    }

    ~ReenterOnDestroy() {
        if (entered_) {
            entered_->store(true);
        }
        if (signal_) {
            signal_->set_value();
        }
        ActorSystem::Stop();
        if (returned_) {
            returned_->store(true);
        }
    }
};

struct PendingReenterState {
    std::promise<void> done{};
    std::atomic<int> invoked{0};
    std::atomic<bool> resumed{false};
    bool canceled = false;
    Reason reason = Reason::Error;
    std::shared_ptr<ReenterOnDestroy> trap{};
};

class PendingReenterActor final : public Actor {
public:
    explicit PendingReenterActor(std::shared_ptr<PendingReenterState> state)
        : state_(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            Start([state = state_](Context& parent) -> std::any {
                auto child = parent.Spawn([state](Context& child) -> std::any {
                    child.Self().Send(100);
                    auto trap = state->trap;
                    (void)child.RunBlocking([state, trap] {
                        state->invoked.fetch_add(1);
                        return 5;
                    });
                    state->resumed = true;
                    return {};
                });
                parent.Await(WaitSpec::Message({100}));
                state->canceled = parent.Cancel(child);
                auto result = parent.Await(WaitSpec::Child(child));
                state->reason = result.reason;
                state->done.set_value();
                return {};
            });
        }
    }

    std::shared_ptr<PendingReenterState> state_{};
};

static void PendingDestructorReentrantStop() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto gate = std::make_shared<Gate>();
    GateOpener opener(gate);
    auto holderStarted = std::make_shared<std::promise<void>>();
    auto holderStartedFuture = holderStarted->get_future();
    auto holderDone = std::make_shared<std::promise<void>>();
    auto holder = ActorSystem::Instance().Spawn<Job>(
        {},
        [gate, holderStarted](Context& context) -> std::any {
            auto value = context.RunBlocking([gate, holderStarted] {
                holderStarted->set_value();
                gate->Wait();
                return 1;
            });
            Check(value == 1);
            return {};
        },
        holderDone);
    holder.Send(1);
    AwaitFuture(holderStartedFuture);
    auto entered = std::make_shared<std::atomic<bool>>(false);
    auto returned = std::make_shared<std::atomic<bool>>(false);
    auto signal = std::make_shared<std::promise<void>>();
    auto signalFuture = signal->get_future();
    auto state = std::make_shared<PendingReenterState>();
    state->trap = std::make_shared<ReenterOnDestroy>(entered, returned, signal);
    auto doneFuture = state->done.get_future();
    auto actor = ActorSystem::Instance().Spawn<PendingReenterActor>({"reenter"}, state);
    actor.Send(1);
    AwaitFuture(doneFuture);
    state->trap.reset();
    Check(state->canceled);
    Check(state->reason == Reason::Cancelled);
    Check(state->invoked.load() == 0);
    Check(!state->resumed.load());
    Check(!entered->load());
    std::thread releaser([gate, future = std::move(signalFuture)]() mutable {
        future.wait_for(5s);
        gate->Open();
    });
    ActorSystem::Stop();
    releaser.join();
    Check(entered->load());
    Check(returned->load());
    Check(!ActorSystem::IsRunning());
}

static std::atomic<bool> threadExitEntered{false};
static std::atomic<bool> threadExitReturned{false};

struct ThreadExitReenter {
    void Arm() noexcept {}

    ~ThreadExitReenter() {
        threadExitEntered.store(true);
        ActorSystem::Stop();
        threadExitReturned.store(true);
    }
};

static thread_local ThreadExitReenter threadExitReenter;

static void TouchThreadExitReenter() {
    threadExitReenter.Arm();
}

static void ThreadExitReentrantStop() {
    threadExitEntered.store(false);
    threadExitReturned.store(false);
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    auto ref = ActorSystem::Instance().Spawn<Job>(
        {},
        [](Context& context) -> std::any {
            auto value = context.RunBlocking([] {
                TouchThreadExitReenter();
                return true;
            });
            Check(value);
            return {};
        },
        done);
    ref.Send(1);
    AwaitFuture(future);
    ActorSystem::Stop();
    Check(threadExitEntered.load());
    Check(threadExitReturned.load());
}

static void ConfigValidationAndReentrantLifecycle() {
    ActorSystem::Config config;
    config.workerCount = 1;
    config.blockingThreadCount = 0;
    config.maxBlockingQueue = 4;
    Expect(ArInvalidArgument, [&] { ActorSystem::Start(config); });
    Check(!ActorSystem::IsRunning());
    config.blockingThreadCount = 1;
    config.maxBlockingQueue = 0;
    Expect(ArInvalidArgument, [&] { ActorSystem::Start(config); });
    Check(!ActorSystem::IsRunning());
    config.maxBlockingQueue = 4;
    ActorSystem::Start(config);
    TestJob([](Context& context) -> std::any {
        auto guarded = context.RunBlocking([] {
            bool stopRejected = false;
            try {
                ActorSystem::Stop();
            } catch (const std::logic_error&) {
                stopRejected = true;
            }
            bool startRejected = false;
            try {
                ActorSystem::Start();
            } catch (const std::logic_error&) {
                startRejected = true;
            }
            return stopRejected && startRejected && ActorSystem::IsRunning();
        });
        Check(guarded);
        Check(ActorSystem::IsRunning());
        return {};
    });
    ActorSystem::Stop();
}

int main() {
    return Run([] {
        OffloadKeepsWorkerFree();
        ImmediateValuesVoidAndExceptions();
        MoveOnlyCallableAndResult();
        ConcurrentResults();
        SaturationAndRecovery();
        PendingCancellationSkipsTask();
        InFlightCancellationDropsLateResult();
        ActorCloseCancelsBlocking();
        ShutdownAndRestart();
        ShutdownRejectsNewTask();
        PendingDestructorReentrantStop();
        ThreadExitReentrantStop();
        ConfigValidationAndReentrantLifecycle();
    });
}
