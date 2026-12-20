#pragma once
#include "message.h"
#include <any>
#include <chrono>
#include <exception>
#include <utility>

namespace actor_runtime {
namespace detail {
struct WaitNode;
}
enum class WaitKind { Message, Child, Timer, Any, All, AllSettled };
struct MessageKey {
    TypeId typeId{};
    MessageId correlationId = noCorrelation;
};
class WaitSpec {
public:
    static constexpr size_t maxDepth = 32;
    static WaitSpec Message(MessageKey key);
    static WaitSpec Child(FiberId id);
    static WaitSpec Timer(std::chrono::steady_clock::time_point deadline);
    static WaitSpec Any(std::vector<WaitSpec> children);
    static WaitSpec All(std::vector<WaitSpec> children);
    static WaitSpec AllSettled(std::vector<WaitSpec> children);
    WaitKind Kind() const noexcept;

private:
    friend struct detail::WaitNode;
    explicit WaitSpec(WaitKind kind);
    WaitSpec(WaitKind kind, std::vector<WaitSpec> children);
    WaitKind kind{};
    size_t depth = 1;
    MessageKey key{};
    FiberId child = 0;
    std::chrono::steady_clock::time_point deadline{};
    std::vector<WaitSpec> children{};
};

enum class WakeReason { Message, ChildCompleted, Timeout, Cancelled, Error, Settled };

struct WaitResult {
    WakeReason reason = WakeReason::Error;
    size_t branchIndex = 0;
    std::any value{};
    std::vector<WaitResult> children{};
    std::exception_ptr error{};
    template <class T> const T& As() const& {
        return std::any_cast<const T&>(value);
    }

    template <class T> T As() && {
        return std::any_cast<T>(std::move(value));
    }
    void RethrowIfError() const;
};
}
