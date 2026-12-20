#include "internal.h"
#include <algorithm>

namespace actor_runtime {
WaitSpec::WaitSpec(WaitKind kind) : kind(kind) {}

WaitSpec::WaitSpec(WaitKind kind, std::vector<WaitSpec> children)
    : kind(kind), children(std::move(children)) {
    if (this->children.empty()) {
        detail::LogLine(LogLevel::Debug) << "invalid wait spec: empty composite";
        throw std::invalid_argument("Empty wait");
    }
    for (const auto& branch : this->children) {
        depth = std::max(depth, branch.depth + 1);
    }
    if (depth > maxDepth) {
        detail::LogLine(LogLevel::Debug)
            << "wait tree too deep depth=" << depth << " limit=" << maxDepth;
        throw std::length_error("Wait tree too deep");
    }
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
    if (error) {
        std::rethrow_exception(error);
    }
}

namespace detail {
WaitNode::WaitNode(WaitSpec input, const Fiber& owner) : spec(std::move(input)) {
    if (spec.kind == WaitKind::Child && !owner.children.count(spec.child)) {
        LogLine(LogLevel::Debug) << "wait on unknown child=" << spec.child;
        throw std::invalid_argument("Unknown child");
    }
    if (spec.depth > 1 && spec.children.empty()) {
        LogLine(LogLevel::Debug) << "invalid wait spec: empty composite";
        throw std::invalid_argument("Empty composite wait");
    }
    auto inputs = std::move(spec.children);
    branches.reserve(inputs.size());
    for (auto& part : inputs) {
        branches.emplace_back(std::move(part), owner);
    }
}

bool WaitNode::Matches(const MessagePtr& message) const {
    return message && spec.key.typeId == message->Type() &&
           spec.key.correlationId == message->CorrelationId();
}

void WaitNode::Update(const Fiber& owner, const MessagePtr& message, Time now) {
    if (done) {
        return;
    }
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
    case WaitKind::Child:
        UpdateChild(owner);
        return;
    default:
        UpdateBranches(owner, message, now);
    }
}

void WaitNode::UpdateChild(const Fiber& owner) {
    const auto& completion = owner.children.at(spec.child).completion;
    if (!completion) {
        return;
    }
    done = true;
    try {
        result = *completion;
    } catch (...) {
        result.reason = WakeReason::Error;
        result.error = std::current_exception();
    }
}

void WaitNode::UpdateBranches(const Fiber& owner, const MessagePtr& message, Time now) {
    bool complete = true;
    for (size_t index = 0; index < branches.size(); ++index) {
        auto& branch = branches[index];
        branch.Update(owner, message, now);
        if (!branch.done) {
            complete = false;
        } else if (spec.kind == WaitKind::Any) {
            result = std::move(branch.result);
            result.branchIndex = index;
            done = true;
            return;
        }
    }
    if (complete) {
        Collect();
        done = true;
    }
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
    if (done) {
        return Time::max();
    }
    if (spec.kind == WaitKind::Timer) {
        return spec.deadline;
    }
    Time next = Time::max();
    for (auto& part : branches) {
        next = std::min(next, part.NextDeadline());
    }
    return next;
}
}
}
