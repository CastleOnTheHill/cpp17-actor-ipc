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

typedef struct ArRequest {
    uint32_t typeId;
    const void* data;
    size_t size;
} ArRequest;

typedef struct ArResponse {
    void* data;
    size_t capacity;
    size_t size;
    uint32_t typeId;
} ArResponse;

static inline ArResponse ArMakeResponse(void* data, size_t capacity) {
    ArResponse response = {data, capacity, 0, 0};
    return response;
}

ArStatus ArSend(ArAddress target, uint32_t typeId, const void* data, size_t size,
                uint64_t* messageId);

ArStatus ArCall(ArAddress target, ArRequest request, ArResponse* response, uint32_t timeoutMs);

const char* ArStrError(ArStatus status);

#ifdef __cplusplus
}
#endif
