#pragma once
#include "actor_runtime/actor_system.h"
#include "actor_runtime/coroutine_context.h"
#include <atomic>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>

using namespace actor_runtime;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

inline void Check(bool ok, int line = __builtin_LINE()) {
    if (!ok) {
        throw std::runtime_error("Failed at line " + std::to_string(line));
    }
}

template <class Exception, class Action> void Throws(Action action, int line = __builtin_LINE()) {
    try {
        action();
    } catch (const Exception&) {
        return;
    }
    Check(false, line);
}

template <class Action> void Expect(ArStatus code, Action action, int line = __builtin_LINE()) {
    try {
        action();
    } catch (const RuntimeError& e) {
        Check(e.Status() == code, line);
        return;
    }
    Check(false, line);
}

template <class Condition> void Until(Condition ready, int line = __builtin_LINE()) {
    auto limit = Clock::now() + 5s;
    while (!ready()) {
        Check(Clock::now() < limit, line);
        std::this_thread::sleep_for(1ms);
    }
}

template <class Function> int Run(Function function) {
    try {
        function();
        ActorSystem::Stop();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << e.what() << std::endl;
        ActorSystem::Stop();
        return 1;
    }
}

struct Number {
    int32_t value{};
};
