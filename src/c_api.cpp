#include "internal.h"
#include <iterator>

namespace {
using namespace actor_runtime;
ActorAddress Target(ArAddress target, ArRequest request) {
    if (!target.actor || (!request.data && request.size)) {
        throw RuntimeError(ArInvalidArgument);
    }
    return {target.system ? target.system : "", target.actor};
}

template <class Function> ArStatus Guard(Function function) noexcept {
    try {
        return function();
    } catch (const RuntimeError& error) {
        detail::LogSafe(LogLevel::Debug, [&](std::ostream& out) {
            out << "C API error status=" << static_cast<int>(error.Status())
                << " message=" << error.what();
        });
        return error.Status();
    } catch (...) {
        detail::LogSafe(LogLevel::Error,
                        [](std::ostream& out) { out << "C API unexpected error"; });
        return ArInternalError;
    }
}
}

ArStatus ArSend(ArAddress target, uint32_t typeId, const void* data, size_t size,
                uint64_t* messageId) {
    return Guard([&] {
        ArRequest request{typeId, data, size};
        auto address = Target(target, request);
        auto id = detail::Acquire()->Send({address}, request, noCorrelation, detail::anonymousId);
        if (messageId) {
            *messageId = id;
        }
        return ArOk;
    });
}

ArStatus ArCall(ArAddress target, ArRequest request, ArResponse* response, uint32_t timeoutMs) {
    if (detail::workerThread) {
        detail::LogLine(LogLevel::Debug) << "ArCall rejected: called from worker thread";
        return ArWouldDeadlock;
    }
    if (!response || (!response->data && response->capacity)) {
        detail::LogLine(LogLevel::Debug) << "ArCall rejected: invalid response buffer";
        return ArInvalidArgument;
    }
    auto deadline = detail::Clock::now() + detail::Duration(timeoutMs);
    return Guard([&] {
        auto address = Target(target, request);
        auto result = detail::Acquire()->Call(address, request, deadline);
        response->typeId = result->Type();
        response->size = result->Size();
        if (response->capacity < response->size) {
            return ArBufferTooSmall;
        }
        if (response->size) {
            std::memcpy(response->data, result->Data(), response->size);
        }
        return ArOk;
    });
}

const char* ArStrError(ArStatus status) {
    static const char* const texts[] = {"OK",
                                        "Invalid argument",
                                        "System offline",
                                        "Unknown actor",
                                        "Unknown system",
                                        "Timeout",
                                        "Insufficient capacity",
                                        "Stopped actor",
                                        "IPC failure",
                                        "System stopping",
                                        "Call from worker",
                                        "Message too large",
                                        "Mailbox full",
                                        "Resource limit",
                                        "Name in use",
                                        "Internal error"};
    auto index = static_cast<size_t>(status);
    return index < std::size(texts) ? texts[index] : "Unknown status";
}
