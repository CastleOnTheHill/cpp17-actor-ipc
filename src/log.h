#pragma once
#include "actor_runtime/log.h"
#include <sstream>
#include <string_view>
#include <utility>

namespace actor_runtime::detail {
class LogLine {
public:
    explicit LogLine(LogLevel level) : level(level), enabled(Log::IsEnabled(level)) {}
    ~LogLine() noexcept {
        if (!enabled) {
            return;
        }
        try {
            Log::Write(level, stream.str());
        } catch (...) {
        }
    }
    LogLine(const LogLine&) = delete;
    LogLine& operator=(const LogLine&) = delete;
    LogLine& operator<<(std::string_view value) {
        if (enabled) {
            try {
                stream.write(value.data(), static_cast<std::streamsize>(value.size()));
            } catch (...) {
                enabled = false;
            }
        }
        return *this;
    }
    template <class T> LogLine& operator<<(const T& value) {
        if (enabled) {
            try {
                stream << value;
            } catch (...) {
                enabled = false;
            }
        }
        return *this;
    }

private:
    LogLevel level;
    bool enabled;
    std::ostringstream stream;
};
}
