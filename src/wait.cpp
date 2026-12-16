#include "internal.h"
#include <algorithm>

namespace actor_runtime {
WaitSpec::WaitSpec(WaitKind kind) : kind(kind) {}
WaitSpec::WaitSpec(WaitKind kind, std::vector<WaitSpec> children)
    : kind(kind), children(std::move(children)) {
    if (this->children.empty())
        throw std::invalid_argument("Empty wait");
}
WaitSpec WaitSpec::Message(MessageKey key) {
    WaitSpec spec(WaitKind::Message);
    spec.key = key;
    return spec;
}
WaitSpec WaitSpec::Child(FiberId id) {
    WaitSpec spec(WaitKind::Child);
    spec.child = id;
    return spec;
}
WaitSpec WaitSpec::Timer(detail::Time deadline) {
    WaitSpec spec(WaitKind::Timer);
    spec.deadline = deadline;
    return spec;
}
WaitSpec WaitSpec::Any(std::vector<WaitSpec> children) {
    return WaitSpec(WaitKind::Any, std::move(children));
}
WaitSpec WaitSpec::All(std::vector<WaitSpec> children) {
    return WaitSpec(WaitKind::All, std::move(children));
}
WaitSpec WaitSpec::AllSettled(std::vector<WaitSpec> children) {
    return WaitSpec(WaitKind::AllSettled, std::move(children));
}
WaitKind WaitSpec::Kind() const noexcept {
    return kind;
}
void WaitResult::RethrowIfError() const {
    if (error)
        std::rethrow_exception(error);
}

namespace detail {
WaitNode::WaitNode(WaitSpec input, const Fiber& owner) : spec(std::move(input)) {
    if (spec.kind == WaitKind::Child && !owner.children.count(spec.child))
        throw std::invalid_argument("Unknown child");
    auto inputs = std::move(spec.children);
    branches.reserve(inputs.size());
    for (auto& part : inputs)
        branches.emplace_back(std::move(part), owner);
}

bool WaitNode::Matches(const MessagePtr& message) const {
    return message && spec.key.typeId == message->Type() &&
           spec.key.correlationId == message->CorrelationId();
}
void WaitNode::Update(const Fiber& owner, const MessagePtr& message, Time now) {
    if (done)
        return;
    switch (spec.kind) {
    case WaitKind::Message:
        if (Matches(message)) {
            done = true;
            result.reason = WakeReason::Message;
            result.value = message;
        }
        return;
    case WaitKind::Timer:
        done = now >= spec.deadline;
        result.reason = WakeReason::Timeout;
        return;
    case WaitKind::Child: {
        const auto& completion = owner.children.at(spec.child).completion;
        done = completion.has_value();
        if (done)
            result = *completion;
        return;
    }
    default:
        for (auto& branch : branches)
            branch.Update(owner, message, now);
        Combine();
    }
}

void WaitNode::Combine() {
    if (spec.kind == WaitKind::Any) {
        for (size_t index = 0; index < branches.size(); ++index) {
            if (!branches[index].done)
                continue;
            result = std::move(branches[index].result);
            result.branchIndex = index;
            done = true;
            return;
        }
        return;
    }
    for (const auto& branch : branches)
        if (!branch.done)
            return;
    done = true;
    Collect();
}

void WaitNode::Collect() {
    result.reason = WakeReason::ChildCompleted;
    for (auto& branch : branches) {
        auto& child = result.children.emplace_back(std::move(branch.result));
        if (spec.kind == WaitKind::AllSettled) {
            result.reason = WakeReason::Settled;
        } else if (child.error && !result.error) {
            result.error = child.error;
            result.reason = WakeReason::Error;
        } else if (child.reason == WakeReason::Cancelled && !result.error) {
            result.reason = WakeReason::Cancelled;
        }
    }
}

Time WaitNode::NextDeadline() const {
    if (done)
        return Time::max();
    if (spec.kind == WaitKind::Timer)
        return spec.deadline;
    Time next = Time::max();
    for (auto& part : branches)
        next = std::min(next, part.NextDeadline());
    return next;
}
}
}
