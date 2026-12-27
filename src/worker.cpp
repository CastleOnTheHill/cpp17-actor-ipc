#include "internal.h"
#include <algorithm>

namespace actor_runtime::detail {
thread_local Cell* currentCell = nullptr;
thread_local bool workerThread = false;

static std::string ErrorText(std::exception_ptr error) {
    try {
        std::rethrow_exception(error);
    } catch (const std::exception& caught) {
        return caught.what();
    } catch (...) {
        return "unknown exception";
    }
}

static const char* StopReasonName(StopReason reason) {
    switch (reason) {
    case StopReason::Explicit:
        return "explicit";
    case StopReason::IdleTimeout:
        return "idle";
    case StopReason::SystemShutdown:
        return "shutdown";
    }
    return "unknown";
}

Cell::Cell(Worker& owner, std::unique_ptr<Actor> actor, Duration timeout)
    : owner(owner), actor(std::move(actor)), idleTimeout(timeout) {}

void Cell::RespondWatchdog(const WatchdogProbe& probe) {
    if (actor && probe.systemEpoch == owner.engine.epoch && probe.target == actor->Id()) {
        owner.engine.watchdog.NotifyResponse(
            WatchdogResponse{probe.systemEpoch, probe.target, probe.round, {}});
    }
}

void Cell::Report(FiberId id, std::exception_ptr error) {
    ++owner.engine.errors;
    LogSafe(LogLevel::Error, [&](std::ostream& out) {
        out << "actor callback error name=" << actor->Name() << " fiber=" << id
            << " error=" << ErrorText(error);
    });
    try {
        actor->OnCoroutineError(id, error);
    } catch (...) {
        ++owner.engine.errors;
        auto failure = std::current_exception();
        LogSafe(LogLevel::Error, [&](std::ostream& out) {
            out << "OnCoroutineError failed name=" << actor->Name() << " fiber=" << id
                << " error=" << ErrorText(failure);
        });
    }
}

Worker::Worker(Engine& engine) : engine(engine) {}

static bool BusinessPending(const Cell& cell) {
    return !cell.ready.empty() || !cell.mailbox.empty();
}

static bool WatchdogTurn(const Cell& cell, bool hasBusiness) {
    return cell.watchdog.pending && (!hasBusiness || !cell.preferWatchdog);
}

static bool ResumeTurn(const Cell& cell) {
    return !cell.ready.empty() && (cell.mailbox.empty() || !cell.preferMessage);
}

Task Worker::NextTask(Cell& cell, Time now, Time& wake) {
    auto deadline = cell.NextDeadline();
    if (deadline <= now) {
        return Task::Timer;
    }
    if (WatchdogTurn(cell, BusinessPending(cell))) {
        cell.preferWatchdog = true;
        watchdogProbe = cell.watchdog;
        cell.watchdog.pending = false;
        return Task::Watchdog;
    }
    if (ResumeTurn(cell)) {
        cell.preferMessage = true;
        cell.preferWatchdog = false;
        return Task::Resume;
    }
    if (!cell.mailbox.empty()) {
        cell.preferMessage = false;
        cell.preferWatchdog = false;
        message = std::move(cell.mailbox.front());
        cell.mailbox.pop_front();
        return Task::Message;
    }
    wake = std::min(wake, deadline);
    return Task::None;
}

Task Worker::Inspect(Cell& cell, Time now, Time& wake) {
    if (cell.stopping) {
        return Task::Stop;
    }
    if (cell.starting) {
        cell.starting = false;
        return Task::Start;
    }
    cell.PollBlocking();
    if (cell.idleTimeout.count() && cell.mailbox.empty() && cell.fibers.empty()) {
        auto end = cell.lastMessage + cell.idleTimeout;
        if (end <= now) {
            cell.stopping = StopReason::IdleTimeout;
            return Task::Stop;
        }
        wake = std::min(wake, end);
    }
    return NextTask(cell, now, wake);
}

bool Worker::Scan(Time now, Time& wake) {
    for (auto it = actors.begin(); it != actors.end(); ++it) {
        task = Inspect(**it, now, wake);
        if (task == Task::None) {
            continue;
        }
        selected = *it;
        if (task == Task::Stop) {
            actors.erase(it);
        } else {
            actors.splice(actors.end(), actors, it);
        }
        return true;
    }
    return false;
}

bool Worker::Select() {
    std::unique_lock lock(engine.mutex);
    for (;;) {
        if (actors.empty() && engine.stopping) {
            return false;
        }
        auto wake = Time::max();
        if (Scan(Clock::now(), wake)) {
            return true;
        }
        if (wake == Time::max()) {
            changed.wait(lock);
        } else {
            changed.wait_until(lock, wake);
        }
    }
}

void Worker::Close() {
    auto& cell = *selected;
    {
        std::lock_guard lock(engine.mutex);
        cell.closing = true;
    }
    LogLine(LogLevel::Info) << "actor stopping name=" << cell.actor->Name()
                            << " id=" << cell.actor->Id()
                            << " reason=" << StopReasonName(*cell.stopping);
    cell.CancelAll();
    try {
        cell.actor->OnStop(*cell.stopping);
    } catch (...) {
        ++engine.errors;
        auto failure = std::current_exception();
        LogSafe(LogLevel::Error, [&](std::ostream& out) {
            out << "OnStop failed name=" << cell.actor->Name() << " error=" << ErrorText(failure);
        });
    }
    const auto id = cell.actor->Id();
    {
        std::lock_guard lock(engine.mutex);
        engine.FailCalls(id);
        engine.names.erase(cell.actor->Name());
        engine.instances.erase(id);
    }
    engine.watchdog.NotifyTargetRemoved(engine.epoch, id);
}

void Worker::Execute() {
    switch (task) {
    case Task::Start:
        selected->actor->OnStart();
        LogLine(LogLevel::Info) << "actor started name=" << selected->actor->Name()
                                << " id=" << selected->actor->Id();
        break;
    case Task::Message:
        selected->UpdateWaits(message);
        selected->actor->OnMessage(std::move(message));
        break;
    case Task::Resume:
        selected->ResumeOne();
        break;
    case Task::Timer:
        selected->UpdateWaits(nullptr);
        break;
    case Task::Watchdog:
        selected->RespondWatchdog(watchdogProbe);
        break;
    case Task::Stop:
        Close();
        break;
    case Task::None:
        LogLine(LogLevel::Fatal) << "worker selected no task; terminating";
        std::terminate();
    }
}

void Worker::Run() {
    workerThread = true;
    LogLine(LogLevel::Debug) << "worker started thread=" << std::this_thread::get_id();
    while (Select()) {
        currentCell = selected.get();
        try {
            Execute();
        } catch (...) {
            selected->Report(0, std::current_exception());
            if (task == Task::Start) {
                engine.Configure(selected->actor->Self(), std::nullopt);
            }
        }
        currentCell = nullptr;
        selected.reset();
    }
    LogLine(LogLevel::Debug) << "worker stopped thread=" << std::this_thread::get_id();
}
}
