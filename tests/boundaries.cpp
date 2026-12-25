#include "check.h"
#include "protocol.h"

static constexpr ArAddress target{nullptr, "test"};

class Probe final : public Actor {
public:
    Probe(ActorSystem& system, std::shared_ptr<std::promise<MessagePtr>> captured)
        : Actor(system), captured(std::move(captured)) {}

private:
    void OnMessage(MessagePtr message) override {
        switch (message->Type()) {
        case Echo:
            message->Reply(Response, Number{71});
            break;
        case BadSize: {
            Sample wrong{};
            Check(!message->Read(wrong));
            message->Reply(Empty);
            break;
        }
        case Report:
            captured->set_value(message);
            break;
        case Empty:
            Check(!message->CanReply());
            Expect(ArInvalidArgument, [&] { message->Reply(Empty); });
            break;
        case Large:
            throw std::runtime_error("Expected callback failure");
        default:
            break;
        }
    }
    std::shared_ptr<std::promise<MessagePtr>> captured{};
};

class Broken final : public Actor {
    void OnStart() override {
        throw std::logic_error("init");
    }

    void OnMessage(MessagePtr) override {}

    void OnCoroutineError(FiberId, std::exception_ptr) override {
        throw std::logic_error("hook");
    }

    void OnStop(StopReason) override {
        Start({});
    }
};

static void ValidateC() {
    Check(ArSend(target, Empty, nullptr, 0, nullptr) == ArNotRunning);
    Check(ArSend({}, Empty, nullptr, 0, nullptr) == ArInvalidArgument);
    Check(ArSend(target, Empty, nullptr, 3, nullptr) == ArInvalidArgument);
    Check(ArCall(target, {}, nullptr, 1) == ArInvalidArgument);
    auto invalid = ArMakeResponse(nullptr, 1);
    Check(ArCall(target, {}, &invalid, 1) == ArInvalidArgument);
}

static void Names(ActorSystem& system, ActorRef ref) {
    Check(ref && !ActorRef{});
    Check(system.Find("test").value().Id() == ref.Id());
    Expect(ArInvalidArgument, [] { ActorRef{}.Send(Empty); });
    Expect(ArInvalidArgument, [&] { system.Ref(1).Send(Empty); });
    Expect(ArSystemNotFound, [&] { system.Send({"remote", "test"}, Empty); });
    Expect(ArInvalidArgument, [&] { system.Send({"", ""}, Empty); });
    Expect(ArInvalidArgument, [&] { system.Send({"", std::string(48, 'a')}, Empty); });
    Expect(ArTooLarge, [&] { ref.Send(Empty, Block{}); });
    Expect(ArActorNotFound, [&] { system.Send({"unit", "missing"}, Empty); });
}

static void Replies(ActorSystem& system, ActorRef ref) {
    uint8_t sentinel = 17;
    auto reply = ArMakeResponse(&sentinel, sizeof(sentinel));
    Check(ArCall(target, {Echo, nullptr, 0}, &reply, 500) == ArBufferTooSmall);
    Check(reply.size == sizeof(Number) && reply.typeId == Response);
    Check(reply.capacity == sizeof(sentinel) && sentinel == 17);
    Check(ArCall(target, {BadSize, nullptr, 0}, &reply, 500) == ArOk);
    Check(reply.size == 0 && reply.typeId == Empty);
    Check(ArCall(target, {Echo, nullptr, 1}, &reply, 5) == ArInvalidArgument);
    Check(ArCall({nullptr, "bad"}, {Empty, nullptr, 0}, &reply, 5) == ArActorNotFound);
    Check(!system.Stats().callbackErrors);
    ref.Send(Empty);
    ref.Send(Large);
    Until([&] { return system.Stats().callbackErrors == 1; });
    system.Spawn<Broken>({"broken"});
    Until([&] { return system.Stats().liveActors == 1; });
    Check(system.Stats().callbackErrors == 4);
}

static MessagePtr Late(ActorSystem& system, std::future<MessagePtr> saved) {
    ArResponse reply{};
    Number input{318};
    Check(ArCall(target, {Report, &input, sizeof(input)}, &reply, 10) == ArTimeout);
    input.value = 0;
    Check(saved.wait_for(1s) == std::future_status::ready);
    auto message = saved.get();
    Check(message->Read(input) && input.value == 318);
    Check(message->Sender() == 1 && !message->IsRemote());
    message->Reply(Response);
    Check(system.Stats().droppedMessages == 1);
    return message;
}

static void Interrupt(ActorSystem& system) {
    auto waiting = std::async(std::launch::async, [] {
        ArResponse reply{};
        return ArCall(target, {Ignore, nullptr, 0}, &reply, 3000);
    });
    Until([&] { return system.Stats().pendingCalls == 1; });
    ArResponse reply{};
    Check(ArCall(target, {Empty, nullptr, 0}, &reply, 10) == ArLimitReached);
    ActorSystem::Stop();
    Check(waiting.get() == ArSystemStopping);
}

int main() {
    return Run([] {
        ValidateC();
        ActorSystem::Config config;
        config.maxPendingCalls = 1;
        config.maxMessageSize = 128;
        config.cachedBuffersPerSize = 0;
        config.name = "unit";
        auto& system = ActorSystem::Start(config);
        auto captured = std::make_shared<std::promise<MessagePtr>>();
        auto ref = system.Spawn<Probe>({"test"}, system, captured);
        Names(system, ref);
        Replies(system, ref);
        auto message = Late(system, captured->get_future());
        Interrupt(system);
        ActorSystem::Start();
        Number data{};
        Check(message->Read(data) && data.value == 318);
        Expect(ArActorStopped, [&] { message->Reply(Empty); });
    });
}
