#include "actor_runtime/log.h"
#include "check.h"
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <memory>
#include <mutex>
#include <new>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {
std::atomic<int> failNextAllocation{0};
std::atomic<bool> injectWhatCalled{false};
}

void* operator new(std::size_t size) {
    int current = failNextAllocation.load(std::memory_order_relaxed);
    while (current > 0) {
        if (failNextAllocation.compare_exchange_weak(current, current - 1,
                                                     std::memory_order_relaxed)) {
            throw std::bad_alloc();
        }
    }
    void* memory = std::malloc(size == 0 ? 1 : size);
    if (!memory) {
        throw std::bad_alloc();
    }
    return memory;
}

void* operator new[](std::size_t size) {
    return ::operator new(size);
}

void operator delete(void* memory) noexcept {
    std::free(memory);
}

void operator delete(void* memory, std::size_t) noexcept {
    std::free(memory);
}

void operator delete[](void* memory) noexcept {
    std::free(memory);
}

void operator delete[](void* memory, std::size_t) noexcept {
    std::free(memory);
}

namespace {
struct Record {
    LogLevel level{};
    std::string message{};
};

class Collector {
public:
    void Add(LogLevel level, std::string_view message) {
        std::lock_guard lock(mutex);
        records.push_back({level, std::string(message)});
    }

    size_t Count() {
        std::lock_guard lock(mutex);
        return records.size();
    }

    bool Has(LogLevel level, std::string_view prefix) {
        std::lock_guard lock(mutex);
        for (const auto& record : records) {
            if (record.level == level && record.message.rfind(prefix, 0) == 0) {
                return true;
            }
        }
        return false;
    }

private:
    std::mutex mutex{};
    std::vector<Record> records{};
};

struct LogReset {
    ~LogReset() {
        Log::SetHandler({});
        Log::SetLevel(LogLevel::Warn);
    }
};

struct CoutCapture {
    CoutCapture() : original(std::cout.rdbuf(output.rdbuf())) {}

    ~CoutCapture() {
        std::cout.rdbuf(original);
    }
    std::ostringstream output{};
    std::streambuf* original{};
};

class LoggerProbe final : public Actor {
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            message->Reply(2);
        }
    }
};

void Levels() {
    LogReset reset;
    Check(Log::GetLevel() == LogLevel::Warn);
    Check(std::string(Log::LevelName(LogLevel::Debug)) == "DEBUG");
    Check(std::string(Log::LevelName(LogLevel::Info)) == "INFO");
    Check(std::string(Log::LevelName(LogLevel::Warn)) == "WARN");
    Check(std::string(Log::LevelName(LogLevel::Error)) == "ERROR");
    Check(std::string(Log::LevelName(LogLevel::Fatal)) == "FATAL");
    Check(std::string(Log::LevelName(static_cast<LogLevel>(99))) == "UNKNOWN");
    Log::SetLevel(LogLevel::Debug);
    Check(Log::IsEnabled(LogLevel::Debug) && Log::IsEnabled(LogLevel::Fatal));
    Log::SetLevel(LogLevel::Error);
    Check(Log::GetLevel() == LogLevel::Error);
    Check(!Log::IsEnabled(LogLevel::Warn) && Log::IsEnabled(LogLevel::Error));
}

void DefaultSink() {
    LogReset reset;
    Log::SetHandler({});
    Log::SetLevel(LogLevel::Info);
    CoutCapture capture;
    Log::Write(LogLevel::Info, "hello");
    Log::Write(LogLevel::Debug, "hidden");
    Log::Write(LogLevel::Error, "boom");
    Check(capture.output.str() == "[INFO] hello\n[ERROR] boom\n");
}

void Callback() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Debug);
    Log::SetHandler(
        [&collector](LogLevel level, std::string_view message) { collector.Add(level, message); });
    CoutCapture capture;
    Log::Write(LogLevel::Info, "one");
    Log::Write(LogLevel::Warn, "two");
    Log::SetLevel(LogLevel::Error);
    Log::Write(LogLevel::Warn, "filtered");
    Log::Write(LogLevel::Fatal, "three");
    Check(capture.output.str().empty());
    Check(collector.Count() == 3);
    Check(collector.Has(LogLevel::Info, "one"));
    Check(collector.Has(LogLevel::Warn, "two"));
    Check(collector.Has(LogLevel::Fatal, "three"));
}

void CallbackFailure() {
    LogReset reset;
    Log::SetLevel(LogLevel::Error);
    Log::SetHandler([](LogLevel, std::string_view) { throw std::runtime_error("sink failure"); });
    Log::Write(LogLevel::Error, "ignored");
    Log::SetHandler({});
    Log::SetLevel(LogLevel::Warn);
    CoutCapture capture;
    Log::Write(LogLevel::Warn, "restored");
    Check(capture.output.str() == "[WARN] restored\n");
}

void Reentrant() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Debug);
    Log::SetHandler([&collector](LogLevel level, std::string_view message) {
        collector.Add(level, message);
        if (message == "outer") {
            Log::Write(LogLevel::Info, "inner");
        }
    });
    Log::Write(LogLevel::Info, "outer");
    Check(collector.Count() == 2);
    Check(collector.Has(LogLevel::Info, "inner"));
}

void Threads() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Info);
    Log::SetHandler(
        [&collector](LogLevel level, std::string_view message) { collector.Add(level, message); });
    std::vector<std::thread> workers;
    for (int i = 0; i < 4; ++i) {
        workers.emplace_back([] {
            for (int n = 0; n < 25; ++n) {
                Log::Write(LogLevel::Info, "thread message");
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    Check(collector.Count() == 100);
}

void Runtime() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Info);
    Log::SetHandler(
        [&collector](LogLevel level, std::string_view message) { collector.Add(level, message); });
    CoutCapture capture;
    auto& system = ActorSystem::Start();
    system.Spawn<LoggerProbe>({"logger-probe"});
    ArResponse reply{};
    Check(ArCall({nullptr, "logger-probe"}, {1, nullptr, 0}, &reply, 1000) == ArOk);
    ActorSystem::Stop();
    Check(capture.output.str().empty());
    Check(collector.Has(LogLevel::Info, "system started"));
    Check(collector.Has(LogLevel::Info, "actor registered"));
    Check(collector.Has(LogLevel::Info, "actor started"));
    Check(collector.Has(LogLevel::Info, "actor stopping"));
    Check(collector.Has(LogLevel::Info, "system stopped"));
}

void SelfUnregister() {
    LogReset reset;
    Log::SetLevel(LogLevel::Info);
    auto resource = std::make_shared<int>(7);
    std::weak_ptr<int> watch = resource;
    bool aliveAfterUnregister = false;
    Log::SetHandler([resource, &aliveAfterUnregister, &watch](LogLevel, std::string_view) {
        Log::SetHandler({});
        aliveAfterUnregister = !watch.expired();
    });
    resource.reset();
    Check(!watch.expired());
    Log::Write(LogLevel::Info, "self unregister");
    Check(aliveAfterUnregister);
    Check(watch.expired());
}

void ReplaceInCallback() {
    LogReset reset;
    Log::SetLevel(LogLevel::Info);
    auto oldResource = std::make_shared<int>(1);
    std::weak_ptr<int> watch = oldResource;
    bool oldAliveAfterReplace = false;
    int replacedCalls = 0;
    Log::SetHandler(
        [oldResource, &oldAliveAfterReplace, &watch, &replacedCalls](LogLevel, std::string_view) {
            Log::SetHandler([&replacedCalls](LogLevel, std::string_view) { ++replacedCalls; });
            oldAliveAfterReplace = !watch.expired();
        });
    oldResource.reset();
    Log::Write(LogLevel::Info, "first");
    Check(oldAliveAfterReplace);
    Check(watch.expired());
    Check(replacedCalls == 0);
    Log::Write(LogLevel::Info, "second");
    Check(replacedCalls == 1);
}

struct InjectedFailure : std::exception {
    const char* what() const noexcept override {
        injectWhatCalled.store(true);
        failNextAllocation.store(1);
        return "injected allocation failure while extracting exception text for logging; this "
               "message is deliberately long enough to bypass small-string optimization";
    }
};

struct FaultState {
    std::atomic<int> hookCalls{0};
    std::atomic<int> stopCalls{0};
};

class FaultActor final : public Actor {
public:
    enum class Mode { Callback, Hook, Stop };
    FaultActor(Mode mode, std::shared_ptr<FaultState> state)
        : mode(mode), state(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() != 1) {
            return;
        }
        if (mode != Mode::Stop) {
            throw InjectedFailure();
        }
    }

    void OnCoroutineError(FiberId, std::exception_ptr) override {
        ++state->hookCalls;
        if (mode == Mode::Hook) {
            throw InjectedFailure();
        }
    }

    void OnStop(StopReason) override {
        ++state->stopCalls;
        if (mode == Mode::Stop) {
            throw InjectedFailure();
        }
    }
    Mode mode{};
    std::shared_ptr<FaultState> state{};
};

struct InjectionReset {
    ~InjectionReset() {
        failNextAllocation.store(0);
        injectWhatCalled.store(false);
    }
};

void StopAndWait(ActorSystem& system, ActorRef ref) {
    Check(system.StopActor(ref));
    Until([&] { return system.Stats().liveActors == 0; });
}

void FaultCallback() {
    LogReset reset;
    InjectionReset injectionReset;
    Log::SetLevel(LogLevel::Warn);
    Log::SetHandler({});
    auto state = std::make_shared<FaultState>();
    auto& system = ActorSystem::Start();
    auto ref = system.Spawn<FaultActor>({"fault-callback"}, FaultActor::Mode::Callback, state);
    ref.Send(1);
    Until([&] { return state->hookCalls.load() == 1; });
    StopAndWait(system, ref);
    Check(system.Stats().callbackErrors == 1);
    Check(state->stopCalls.load() == 1);
    Check(injectWhatCalled.load());
    Check(failNextAllocation.load() == 0);
    ActorSystem::Stop();
}

void FaultHook() {
    LogReset reset;
    InjectionReset injectionReset;
    Log::SetLevel(LogLevel::Warn);
    Log::SetHandler({});
    auto state = std::make_shared<FaultState>();
    auto& system = ActorSystem::Start();
    auto ref = system.Spawn<FaultActor>({"fault-hook"}, FaultActor::Mode::Hook, state);
    ref.Send(1);
    Until([&] { return state->hookCalls.load() == 1; });
    StopAndWait(system, ref);
    Check(system.Stats().callbackErrors == 2);
    Check(state->stopCalls.load() == 1);
    Check(injectWhatCalled.load());
    Check(failNextAllocation.load() == 0);
    ActorSystem::Stop();
}

void FaultStop() {
    LogReset reset;
    InjectionReset injectionReset;
    Log::SetLevel(LogLevel::Warn);
    Log::SetHandler({});
    auto state = std::make_shared<FaultState>();
    auto& system = ActorSystem::Start();
    auto ref = system.Spawn<FaultActor>({"fault-stop"}, FaultActor::Mode::Stop, state);
    StopAndWait(system, ref);
    Check(system.Stats().callbackErrors == 1);
    Check(state->stopCalls.load() == 1);
    Check(injectWhatCalled.load());
    Check(failNextAllocation.load() == 0);
    ActorSystem::Stop();
}

void FaultFiltered() {
    LogReset reset;
    InjectionReset injectionReset;
    Log::SetLevel(LogLevel::Fatal);
    Log::SetHandler({});
    auto state = std::make_shared<FaultState>();
    auto& system = ActorSystem::Start();
    auto ref = system.Spawn<FaultActor>({"fault-filtered"}, FaultActor::Mode::Callback, state);
    ref.Send(1);
    Until([&] { return state->hookCalls.load() == 1; });
    StopAndWait(system, ref);
    Check(system.Stats().callbackErrors == 1);
    Check(state->stopCalls.load() == 1);
    Check(!injectWhatCalled.load());
    Check(failNextAllocation.load() == 0);
    ActorSystem::Stop();
}
}

int main() {
    return Run([] {
        Levels();
        DefaultSink();
        Callback();
        CallbackFailure();
        Reentrant();
        Threads();
        Runtime();
        SelfUnregister();
        ReplaceInCallback();
        FaultCallback();
        FaultHook();
        FaultStop();
        FaultFiltered();
    });
}
