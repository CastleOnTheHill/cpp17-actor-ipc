#pragma once
#include "actor_ref.h"
#include <any>
#include <chrono>
#include <exception>
#include <functional>

namespace actor_runtime {
namespace detail {
struct Cell;
struct Worker;
}
class CoroutineContext;
class ActorSystem;
enum class StopReason { Explicit, IdleTimeout, SystemShutdown };

class Actor {
public:
    using CoroutineBody = std::function<std::any(CoroutineContext&)>;
    virtual ~Actor() = default;

    Actor(const Actor&) = delete;

    Actor& operator=(const Actor&) = delete;
    ActorId Id() const noexcept;
    ActorRef Self() const noexcept;
    const std::string& Name() const noexcept;
    ActorAddress Address() const;

protected:
    Actor();
    explicit Actor(ActorSystem&);
    explicit Actor(uint64_t generation);
    FiberId Start(CoroutineBody body);
    void SetIdleTimeout(std::chrono::milliseconds timeout);
    void StopSelf();
    virtual void OnStart() {}

    virtual void OnStop(StopReason) {}
    virtual void OnMessage(MessagePtr message) = 0;
    virtual void OnCoroutineError(FiberId, std::exception_ptr) {}

private:
    friend struct detail::Engine;
    friend struct detail::Cell;
    friend struct detail::Worker;
    ActorRef self{};
    ActorAddress address{};
    uint64_t generation{};
};
}
