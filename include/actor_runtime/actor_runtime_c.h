#pragma once
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum ArStatus {
    ArOk,
    ArInvalidArgument,
    ArNotRunning,
    ArActorNotFound,
    ArSystemNotFound,
    ArTimeout,
    ArBufferTooSmall,
    ArActorStopped,
    ArIpcError,
    ArSystemStopping,
    ArWouldDeadlock,
    ArTooLarge,
    ArMailboxFull,
    ArLimitReached,
    ArNameInUse,
    ArInternalError
} ArStatus;

typedef struct ArAddress {
    const char* system;
    const char* actor;
} ArAddress;

ArStatus ArSend(ArAddress target, uint32_t typeId, const void* data, size_t size,
                uint64_t* messageId);

ArStatus ArCall(ArAddress target, uint32_t requestType, const void* request, size_t requestSize,
                uint32_t* responseType, void* response, size_t* responseSize, uint32_t timeoutMs);

const char* ArStrError(ArStatus status);

#ifdef __cplusplus
}
#endif
