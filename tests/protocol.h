#pragma once
#include "actor_runtime/actor_runtime_c.h"
typedef struct Sample {
    int32_t value;
    uint32_t delay;
} Sample;
typedef struct Block {
    uint8_t bytes[4096];
} Block;
enum { Echo = 10, Response = 11, Empty, Ignore, Forward, Large, Quit, Report, BadSize };
#ifdef __cplusplus
extern "C"
#endif
    int VerifyC(ArAddress address);
