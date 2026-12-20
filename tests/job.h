#pragma once
#include "check.h"
class Job final : public Actor {
public:
    Job(CoroutineBody body, std::shared_ptr<std::promise<void>> done)
        : body(std::move(body)), done(std::move(done)) {}

private:
    void OnMessage(MessagePtr message) override {
        if (message->Type() != 1) {
            return;
        }
        Start([this](CoroutineContext& context) -> std::any {
            body(context);
            done->set_value();
            return {};
        });
    }

    void OnCoroutineError(FiberId, std::exception_ptr error) override {
        done->set_exception(error);
    }
    CoroutineBody body{};
    std::shared_ptr<std::promise<void>> done{};
};

inline void TestJob(Actor::CoroutineBody body) {
    auto& system = ActorSystem::Instance();
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    auto ref = system.Spawn<Job>({}, std::move(body), done);
    ref.Send(1);
    Check(future.wait_for(5s) == std::future_status::ready);
    future.get();
    Until([&] { return system.Stats().liveFibers == 0; });
    Check(system.StopActor(ref));
}
