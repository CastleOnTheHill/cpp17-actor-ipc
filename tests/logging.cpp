#include "actor_runtime/log.h"
#include "check.h"
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {
struct Record {
    LogLevel level;
    std::string message;
};

class Collector {
public:
    void Add(LogLevel level, std::string_view message) {
        std::lock_guard lock(mutex);
        records.push_back({level, std::string(message)});
    }
    size_t Count() {
        std::lock_guard lock(mutex);
        return records.size();
    }
    bool Has(LogLevel level, std::string_view prefix) {
        std::lock_guard lock(mutex);
        for (const auto& record : records) {
            if (record.level == level && record.message.rfind(prefix, 0) == 0) {
                return true;
            }
        }
        return false;
    }

private:
    std::mutex mutex;
    std::vector<Record> records;
};

struct LogReset {
    ~LogReset() {
        Log::SetHandler({});
        Log::SetLevel(LogLevel::Warn);
    }
};

struct CoutCapture {
    CoutCapture() : original(std::cout.rdbuf(output.rdbuf())) {}
    ~CoutCapture() {
        std::cout.rdbuf(original);
    }
    std::ostringstream output;
    std::streambuf* original;
};

class LoggerProbe final : public Actor {
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 1) {
            message->Reply(2);
        }
    }
};

void Levels() {
    LogReset reset;
    Check(Log::GetLevel() == LogLevel::Warn);
    Check(std::string(Log::LevelName(LogLevel::Debug)) == "DEBUG");
    Check(std::string(Log::LevelName(LogLevel::Info)) == "INFO");
    Check(std::string(Log::LevelName(LogLevel::Warn)) == "WARN");
    Check(std::string(Log::LevelName(LogLevel::Error)) == "ERROR");
    Check(std::string(Log::LevelName(LogLevel::Fatal)) == "FATAL");
    Check(std::string(Log::LevelName(static_cast<LogLevel>(99))) == "UNKNOWN");
    Log::SetLevel(LogLevel::Debug);
    Check(Log::IsEnabled(LogLevel::Debug) && Log::IsEnabled(LogLevel::Fatal));
    Log::SetLevel(LogLevel::Error);
    Check(Log::GetLevel() == LogLevel::Error);
    Check(!Log::IsEnabled(LogLevel::Warn) && Log::IsEnabled(LogLevel::Error));
}

void DefaultSink() {
    LogReset reset;
    Log::SetHandler({});
    Log::SetLevel(LogLevel::Info);
    CoutCapture capture;
    Log::Write(LogLevel::Info, "hello");
    Log::Write(LogLevel::Debug, "hidden");
    Log::Write(LogLevel::Error, "boom");
    Check(capture.output.str() == "[INFO] hello\n[ERROR] boom\n");
}

void Callback() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Debug);
    Log::SetHandler(
        [&collector](LogLevel level, std::string_view message) { collector.Add(level, message); });
    CoutCapture capture;
    Log::Write(LogLevel::Info, "one");
    Log::Write(LogLevel::Warn, "two");
    Log::SetLevel(LogLevel::Error);
    Log::Write(LogLevel::Warn, "filtered");
    Log::Write(LogLevel::Fatal, "three");
    Check(capture.output.str().empty());
    Check(collector.Count() == 3);
    Check(collector.Has(LogLevel::Info, "one"));
    Check(collector.Has(LogLevel::Warn, "two"));
    Check(collector.Has(LogLevel::Fatal, "three"));
}

void CallbackFailure() {
    LogReset reset;
    Log::SetLevel(LogLevel::Error);
    Log::SetHandler([](LogLevel, std::string_view) { throw std::runtime_error("sink failure"); });
    Log::Write(LogLevel::Error, "ignored");
    Log::SetHandler({});
    Log::SetLevel(LogLevel::Warn);
    CoutCapture capture;
    Log::Write(LogLevel::Warn, "restored");
    Check(capture.output.str() == "[WARN] restored\n");
}

void Reentrant() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Debug);
    Log::SetHandler([&collector](LogLevel level, std::string_view message) {
        collector.Add(level, message);
        if (message == "outer") {
            Log::Write(LogLevel::Info, "inner");
        }
    });
    Log::Write(LogLevel::Info, "outer");
    Check(collector.Count() == 2);
    Check(collector.Has(LogLevel::Info, "inner"));
}

void Threads() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Info);
    Log::SetHandler(
        [&collector](LogLevel level, std::string_view message) { collector.Add(level, message); });
    std::vector<std::thread> workers;
    for (int i = 0; i < 4; ++i) {
        workers.emplace_back([] {
            for (int n = 0; n < 25; ++n) {
                Log::Write(LogLevel::Info, "thread message");
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    Check(collector.Count() == 100);
}

void Runtime() {
    LogReset reset;
    Collector collector;
    Log::SetLevel(LogLevel::Info);
    Log::SetHandler(
        [&collector](LogLevel level, std::string_view message) { collector.Add(level, message); });
    CoutCapture capture;
    auto& system = ActorSystem::Start();
    system.Spawn<LoggerProbe>({"logger-probe"});
    ArResponse reply{};
    Check(ArCall({nullptr, "logger-probe"}, {1, nullptr, 0}, &reply, 1000) == ArOk);
    ActorSystem::Stop();
    Check(capture.output.str().empty());
    Check(collector.Has(LogLevel::Info, "system started"));
    Check(collector.Has(LogLevel::Info, "actor registered"));
    Check(collector.Has(LogLevel::Info, "actor started"));
    Check(collector.Has(LogLevel::Info, "actor stopping"));
    Check(collector.Has(LogLevel::Info, "system stopped"));
}
}

int main() {
    return Run([] {
        Levels();
        DefaultSink();
        Callback();
        CallbackFailure();
        Reentrant();
        Threads();
        Runtime();
    });
}
