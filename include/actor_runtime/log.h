#pragma once
#include <functional>
#include <string_view>

namespace actor_runtime {
enum class LogLevel { Debug, Info, Warn, Error, Fatal };

using LogHandler = std::function<void(LogLevel level, std::string_view message)>;

class Log final {
public:
    // Messages below the threshold are filtered before any sink is called. Default: Warn.
    static void SetLevel(LogLevel level) noexcept;
    static LogLevel GetLevel() noexcept;
    static bool IsEnabled(LogLevel level) noexcept;

    // Default output is std::cout. A non-empty handler replaces std::cout; an empty handler
    // restores it. Handlers are called serially and must not keep the message view.
    static void SetHandler(LogHandler handler);

    // The single output interface used by the runtime. Write is safe to call from any thread.
    static void Write(LogLevel level, std::string_view message) noexcept;
    static const char* LevelName(LogLevel level) noexcept;
};
}
