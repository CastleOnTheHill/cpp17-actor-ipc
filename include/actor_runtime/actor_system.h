#pragma once
#include "actor.h"
#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>

namespace actor_runtime {
struct ActorOptions {
    std::string name{};
    std::chrono::milliseconds idleTimeout{0};
};

struct RuntimeStats {
    size_t workerCount{};
    size_t liveActors{};
    size_t liveFibers{};
    size_t liveStacks{};
    size_t fiberSwitches{};
    size_t pendingCalls{};
    size_t droppedMessages{};
    size_t callbackErrors{};
    bool asanFiberHooks{};
};

class ActorSystem final {
public:
    struct Config {
        size_t workerCount = 2;
        size_t fiberStackSize = 256U * 1024U;
        std::string name{};
        bool enableIpc = false;
        size_t maxMessageSize = 4096;
        size_t maxMailboxSize = 256;
        size_t maxActors = 1024;
        size_t maxFibers = 256;
        size_t maxPendingCalls = 128;
        size_t cachedBuffersPerSize = 4;
        size_t blockingThreadCount = 2;
        size_t maxBlockingQueue = 256;
        int64_t watchdogInterval = 5000;
    };
    static ActorSystem& Start();
    static ActorSystem& Start(Config config);
    static ActorSystem& Instance();
    static bool IsRunning();
    static void Stop();

    ActorSystem(const ActorSystem&) = delete;

    ActorSystem& operator=(const ActorSystem&) = delete;
    std::string Name() const;
    RuntimeStats Stats() const;
    ActorRef RegisterActor(std::unique_ptr<Actor> actor, ActorOptions options = {});
    template <class T, class... Args> ActorRef Spawn(ActorOptions options, Args&&... args) {
        static_assert(sizeof...(Args) <= 4,
                      "Spawn accepts ActorOptions and up to four constructor arguments");
        return RegisterActor(std::make_unique<T>(std::forward<Args>(args)...), std::move(options));
    }

    ActorRef Ref(ActorId id) const noexcept;
    std::optional<ActorRef> Find(std::string_view name) const;
    bool StopActor(ActorRef actor);
    bool SetIdleTimeout(ActorRef actor, std::chrono::milliseconds timeout);
    MessageId Send(const ActorAddress& target, TypeId typeId) const;
    template <class T>
    MessageId Send(const ActorAddress& target, TypeId typeId, const T& payload,
                   MessageId correlation = noCorrelation) const {
        detail::CheckPayload<T>();
        return SendBytes(target, typeId, std::addressof(payload), sizeof(T), correlation);
    }

private:
    ActorSystem() = default;

    ~ActorSystem() = default;
    static ActorSystem& Shell();
    MessageId SendBytes(const ActorAddress& target, TypeId typeId, const void* data, size_t size,
                        MessageId correlation) const;
};
}
