#include "actor_runtime/log.h"
#include <atomic>
#include <cstddef>
#include <iostream>
#include <iterator>
#include <mutex>
#include <utility>

namespace actor_runtime {
namespace {
struct LogSink {
    std::recursive_mutex mutex;
    LogHandler handler;
};

LogSink& Sink() {
    // Intentionally leaked so logging remains usable during atexit and static destruction.
    static auto* sink = new LogSink;
    return *sink;
}

std::atomic<LogLevel> threshold{LogLevel::Warn};
}

void Log::SetLevel(LogLevel level) noexcept {
    threshold.store(level, std::memory_order_relaxed);
}
LogLevel Log::GetLevel() noexcept {
    return threshold.load(std::memory_order_relaxed);
}
bool Log::IsEnabled(LogLevel level) noexcept {
    return static_cast<int>(level) >= static_cast<int>(GetLevel());
}
void Log::SetHandler(LogHandler handler) {
    auto& sink = Sink();
    std::lock_guard<std::recursive_mutex> lock(sink.mutex);
    sink.handler = std::move(handler);
}
const char* Log::LevelName(LogLevel level) noexcept {
    static const char* const names[] = {"DEBUG", "INFO", "WARN", "ERROR", "FATAL"};
    auto index = static_cast<size_t>(level);
    return index < std::size(names) ? names[index] : "UNKNOWN";
}
void Log::Write(LogLevel level, std::string_view message) noexcept {
    if (!IsEnabled(level)) {
        return;
    }
    try {
        auto& sink = Sink();
        std::lock_guard<std::recursive_mutex> lock(sink.mutex);
        if (sink.handler) {
            sink.handler(level, message);
            return;
        }
        std::cout << '[' << LevelName(level) << "] " << message << std::endl;
    } catch (...) {
        // Logging failures must never escape into runtime or callback code.
    }
}
}
