#pragma once
#include "actor.h"
#include "wait.h"
namespace actor_runtime {
namespace detail {
struct Fiber;
}
enum class ChildLifetime { CancelWithParent, DetachedFromParent };
class OperationCancelled : public std::runtime_error {
public:
    OperationCancelled();
};
class CoroutineContext final {
public:
    CoroutineContext(const CoroutineContext&) = delete;

    CoroutineContext& operator=(const CoroutineContext&) = delete;
    WaitResult Await(WaitSpec spec);
    FiberId Spawn(Actor::CoroutineBody body,
                  ChildLifetime lifetime = ChildLifetime::CancelWithParent);
    bool Cancel(FiberId childId);
    bool CancellationRequested() const noexcept;
    void ThrowIfCancelled() const;
    ActorRef Self() const noexcept;

private:
    friend struct detail::Fiber;
    explicit CoroutineContext(detail::Fiber& fiber);
    void CheckOwner() const;
    detail::Fiber& fiber;
};
}
