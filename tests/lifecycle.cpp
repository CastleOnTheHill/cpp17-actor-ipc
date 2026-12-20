#include "check.h"
#include <mutex>

struct Events {
    std::atomic<int> starts{0};
    std::atomic<int> received{0};
    std::atomic<int> released{0};
    std::atomic<int> stops{0};
    std::atomic<int> errors{0};
    std::atomic<StopReason> reason{StopReason::Explicit};
    std::atomic<bool> busy{false};
    std::atomic<bool> wait{false};
    std::atomic<bool> cancelSeen{false};
};

class Recorder final : public Actor {
public:
    explicit Recorder(std::shared_ptr<Events> events) : events(std::move(events)) {}

    ~Recorder() override {
        ++events->released;
    }

    void Outside() {
        Start({});
    }

private:
    void OnStart() override {
        Check(Self().Address().name == Name());
        Check(Address().system == ActorSystem::Instance().Name());
        ++events->starts;
    }

    void OnStop(StopReason reason) override {
        events->reason = reason;
        ++events->stops;
    }

    void OnCoroutineError(FiberId, std::exception_ptr) override {
        ++events->errors;
    }

    void CheckWorker() {
        Throws<std::logic_error>([] { ActorSystem::Stop(); });
        Throws<std::logic_error>([] { ActorSystem::Start(); });
        Throws<std::invalid_argument>([&] { Start({}); });
        Check(ArCall({}, {}, nullptr, 1) == ArWouldDeadlock);
    }

    void Hold() {
        Start([this](CoroutineContext& context) -> std::any {
            events->busy = true;
            auto result = context.Await(WaitSpec::Message({55}));
            if (result.reason == WakeReason::Cancelled) {
                events->cancelSeen = true;
            }
            events->busy = false;
            context.ThrowIfCancelled();
            return {};
        });
    }

    void OnMessage(MessagePtr message) override {
        switch (message->Type()) {
        case 2:
            StopSelf();
            break;
        case 3:
            SetIdleTimeout(20ms);
            break;
        case 4:
            Hold();
            break;
        case 5:
            CheckWorker();
            break;
        case 6:
            throw std::runtime_error("handler");
        case 7:
            Start([](CoroutineContext&) -> std::any { throw std::runtime_error("fiber"); });
            break;
        case 8:
            events->busy = true;
            Until([&] { return !events->wait; });
            events->busy = false;
            break;
        default:
            break;
        }
        ++events->received;
    }
    std::shared_ptr<Events> events{};
};

static void InvalidConfig() {
    ActorSystem::Stop();
    Check(!ActorSystem::IsRunning());
    Throws<std::logic_error>([] { ActorSystem::Instance(); });
    ActorSystem::Config config;
    auto invalid = [&] { Expect(ArInvalidArgument, [&] { ActorSystem::Start(config); }); };
    config.workerCount = 0;
    invalid();
    config.workerCount = 1;
    config.fiberStackSize = 4096;
    invalid();
    config.fiberStackSize = (1U << 30) + 1;
    invalid();
    config.fiberStackSize = 128 * 1024;
    config.maxMessageSize = 0;
    invalid();
    config.maxMessageSize = 65537;
    invalid();
    config.maxMessageSize = 100;
    config.enableIpc = true;
    invalid();
    config.name = "bad/name";
    invalid();
    Check(!ActorSystem::IsRunning());
}

static void Reuse(ActorSystem& system) {
    auto events = std::make_shared<Events>();
    auto ref = system.Spawn<Recorder>({"item"}, events);
    Check(system.Find("item")->Id() == ref.Id());
    Check(system.Ref(ref.Id()).IsAlive());
    Expect(ArNameInUse, [&] { system.Spawn<Recorder>({"item"}, events); });
    Expect(ArInvalidArgument, [&] { system.SetIdleTimeout(ref, -1ms); });
    ref.Send(5);
    ref.Send(6);
    ref.Send(7);
    Until([&] { return events->errors == 2; });
    Check(system.Stats().callbackErrors == 2);
    Check(system.StopActor(ref));
    Check(!system.StopActor(ref));
    Until([&] { return system.Stats().liveActors == 0; });
    auto next = system.Spawn<Recorder>({"item"}, events);
    Check(next.Id() != ref.Id() && !ref.IsAlive());
    Expect(ArActorStopped, [&] { ref.Send(1); });
    Expect(ArActorStopped, [&] { ref.Address(); });
    Check(!system.SetIdleTimeout(ref, 10ms));
    system.Send({"", "item"}, 2);
    Until([&] { return system.Stats().liveActors == 0; });
    Check(events->stops == 2 && events->reason == StopReason::Explicit);
    Check(!system.Find("item"));
}

static void Idle(ActorSystem& system) {
    auto events = std::make_shared<Events>();
    auto ref = system.Spawn<Recorder>({"temporary", 1s}, events);
    Check(system.SetIdleTimeout(ref, 0ms));
    ref.Send(4);
    Until([&] { return events->busy.load(); });
    ref.Send(3);
    Until([&] { return events->received == 2; });
    std::this_thread::sleep_for(35ms);
    Check(ref.IsAlive());
    ref.Send(55);
    Until([&] { return !ref.IsAlive(); });
    Until([&] { return events->released == 1; });
    Check(!events->busy && events->reason == StopReason::IdleTimeout);
}

static void Shutdown(ActorSystem& system) {
    auto events = std::make_shared<Events>();
    auto stale = std::make_unique<Recorder>(events);
    Throws<std::logic_error>([&] { stale->Outside(); });
    auto ref = system.Spawn<Recorder>({}, events);
    ref.Send(4);
    Until([&] { return events->busy.load(); });
    std::thread other([] { ActorSystem::Stop(); });
    ActorSystem::Stop();
    other.join();
    Check(!ref.IsAlive() && !events->busy && events->cancelSeen);
    Check(events->reason == StopReason::SystemShutdown);
    Expect(ArNotRunning, [&] { ref.Send(3); });
    auto& restarted = ActorSystem::Start();
    Expect(ArInvalidArgument, [&] { restarted.RegisterActor(std::move(stale)); });
    restarted.Spawn<Recorder>({}, events);
    Expect(ArActorStopped, [&] { ref.Send(1); });
    ActorSystem::Stop();
}

static void Limits() {
    ActorSystem::Config config;
    config.maxActors = 1;
    config.maxMailboxSize = 1;
    auto& system = ActorSystem::Start(config);
    auto events = std::make_shared<Events>();
    events->wait = true;
    auto ref = system.Spawn<Recorder>({"busy"}, events);
    Expect(ArLimitReached, [&] { system.Spawn<Recorder>({"extra"}, events); });
    ref.Send(8);
    Until([&] { return events->busy.load(); });
    ref.Send(1);
    Expect(ArMailboxFull, [&] { ref.Send(1); });
    events->wait = false;
    Until([&] { return events->received == 2; });
    ActorSystem::Stop();
}

static void ManyProducers() {
    auto& system = ActorSystem::Start();
    auto events = std::make_shared<Events>();
    auto ref = system.Spawn<Recorder>({"sink"}, events);
    std::vector<std::thread> threads;
    for (int i = 0; i < 6; ++i) {
        threads.emplace_back([ref] {
            for (int n = 0; n < 40; ++n) {
                ref.Send(1);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    Until([&] { return events->received == 240; });
    ActorSystem::Stop();
}

int main() {
    return Run([] {
        InvalidConfig();
        auto& system = ActorSystem::Start();
        Throws<std::logic_error>([] { ActorSystem::Start(); });
        Expect(ArInvalidArgument, [&] { system.RegisterActor(nullptr); });
        Expect(ArInvalidArgument,
               [&] { system.Spawn<Recorder>({"?"}, std::make_shared<Events>()); });
        Reuse(system);
        Idle(system);
        Shutdown(system);
        Limits();
        ManyProducers();
    });
}
