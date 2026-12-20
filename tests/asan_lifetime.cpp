#include "job.h"

struct State {
    std::atomic<int> entered{0};
    std::atomic<int> destroyed{0};
    std::atomic<int> cancelled{0};
};

class Resource {
public:
    explicit Resource(State& state) : state(state), data(16000, 29) {
        ++state.entered;
    }

    ~Resource() {
        if (data.back() == 29) {
            ++state.destroyed;
        }
    }

    Resource(const Resource&) = delete;

    Resource& operator=(const Resource&) = delete;

private:
    State& state;
    std::vector<uint8_t> data{};
};

class Suspended final : public Actor {
public:
    explicit Suspended(std::shared_ptr<State> state) : state(std::move(state)) {}

private:
    void OnMessage(MessagePtr message) override {
        Start([state = state, message](CoroutineContext& context) -> std::any {
            Resource resource(*state);
            auto result = context.Await(
                WaitSpec::Any({WaitSpec::Message({21}), WaitSpec::Timer(Clock::now() + 60s)}));
            Number number{};
            Check(message->Read(number) && number.value == 19);
            if (result.reason == WakeReason::Cancelled) {
                ++state->cancelled;
            }
            context.ThrowIfCancelled();
            return {};
        });
    }
    std::shared_ptr<State> state{};
};

static void StopSuspended() {
    auto state = std::make_shared<State>();
    ActorSystem::Config config;
    config.workerCount = 4;
    auto& system = ActorSystem::Start(config);
    for (int i = 0; i < 12; ++i) {
        auto actor = system.Spawn<Suspended>({}, state);
        for (int j = 0; j < 4; ++j) {
            actor.Send(9, Number{19});
        }
    }
    Until([&] { return state->entered == 48; });
    Check(system.Stats().liveStacks == 48);
    ActorSystem::Stop();
    Check(state->destroyed == 48 && state->cancelled == 48);
    Check(state.use_count() == 1);
}

static std::any CancelAndJoin(CoroutineContext& context) {
    std::weak_ptr<std::vector<int>> lease;
    auto child = context.Spawn([&lease](CoroutineContext& nested) {
        auto held = std::make_shared<std::vector<int>>(1024, 31);
        lease = held;
        nested.Self().Send(11);
        nested.Await(WaitSpec::Message({12}));
        Check(held->back() == 31);
        nested.ThrowIfCancelled();
        return 0;
    });
    context.Await(WaitSpec::Message({11}));
    Check(!lease.expired());
    Check(context.Cancel(child));
    auto result = context.Await(WaitSpec::Child(child));
    Check(result.reason == WakeReason::Cancelled && lease.expired());
    return {};
}

static std::any ReuseBuffers(CoroutineContext& context) {
    MessagePtr first;
    for (int i = 0; i < 100; ++i) {
        auto id = context.Self().Send(3, Number{i});
        auto reply = context.Await(WaitSpec::Message({3})).As<MessagePtr>();
        if (i == 0) {
            first = reply;
        }
        Number current{};
        Check(reply->Id() == id && reply->Read(current) && current.value == i);
        Check(first->Read(current) && current.value == 0);
    }
    return {};
}

int main() {
    return Run([] {
        ActorSystem::Start();
        TestJob(CancelAndJoin);
        TestJob(ReuseBuffers);
        ActorSystem::Stop();
        for (int i = 0; i < 3; ++i) {
            StopSuspended();
        }
    });
}
