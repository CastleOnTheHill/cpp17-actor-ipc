#pragma once
#include "actor.h"
#include "wait.h"
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <type_traits>
#include <utility>
namespace actor_runtime {
namespace detail {
struct Fiber;

enum class BlockingStatus { Completed, Cancelled };

BlockingStatus AwaitBlocking(Fiber& fiber, std::function<void()> task);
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

    template <class Callable>
    auto RunBlocking(Callable&& callable) -> std::invoke_result_t<std::decay_t<Callable>&> {
        using Stored = std::decay_t<Callable>;
        using Result = std::invoke_result_t<Stored&>;
        static_assert(!std::is_reference_v<Result>,
                      "RunBlocking does not support reference results");
        CheckOwner();
        ThrowIfCancelled();
        auto function = std::make_shared<Stored>(std::forward<Callable>(callable));
        auto promise = std::make_shared<std::promise<Result>>();
        auto future = promise->get_future();
        auto task = [function, promise]() mutable {
            try {
                if constexpr (std::is_void_v<Result>) {
                    std::invoke(*function);
                    promise->set_value();
                } else {
                    promise->set_value(std::invoke(*function));
                }
            } catch (...) {
                try {
                    promise->set_exception(std::current_exception());
                } catch (...) {
                }
            }
        };
        if (detail::AwaitBlocking(fiber, std::move(task)) == detail::BlockingStatus::Cancelled) {
            throw OperationCancelled();
        }
        if constexpr (std::is_void_v<Result>) {
            future.get();
        } else {
            return future.get();
        }
    }

private:
    friend struct detail::Fiber;
    explicit CoroutineContext(detail::Fiber& fiber);
    void CheckOwner() const;
    detail::Fiber& fiber;
};
}
