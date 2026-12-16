#include "internal.h"
#include <iterator>

namespace {
using namespace actor_runtime;
ActorAddress Target(ArAddress target, const void* data, size_t size) {
    if (!target.actor || (!data && size))
        throw RuntimeError(ArInvalidArgument);
    return {target.system ? target.system : "", target.actor};
}

template <class Function> ArStatus Guard(Function function) noexcept {
    try {
        return function();
    } catch (const RuntimeError& error) {
        return error.Status();
    } catch (...) {
        return ArInternalError;
    }
}
}

ArStatus ArSend(ArAddress target, uint32_t typeId, const void* data, size_t size,
                uint64_t* messageId) {
    return Guard([&] {
        auto address = Target(target, data, size);
        auto id = detail::Acquire()->Send({address}, typeId, data, size, 0, true);
        if (messageId)
            *messageId = id;
        return ArOk;
    });
}

ArStatus ArCall(ArAddress target, uint32_t requestType, const void* request, size_t requestSize,
                uint32_t* responseType, void* response, size_t* responseSize, uint32_t timeoutMs) {
    if (detail::workerThread)
        return ArWouldDeadlock;
    if (!responseSize || (!response && *responseSize))
        return ArInvalidArgument;
    auto deadline = detail::Clock::now() + detail::Duration(timeoutMs);
    return Guard([&] {
        auto address = Target(target, request, requestSize);
        auto result = detail::Acquire()->Call(address, requestType, request, requestSize, deadline);
        if (responseType)
            *responseType = result->Type();
        auto capacity = *responseSize;
        *responseSize = result->Size();
        if (capacity < result->Size())
            return ArBufferTooSmall;
        if (result->Size())
            std::memcpy(response, result->Data(), result->Size());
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
