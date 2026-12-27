#include "internal.h"
#include <cstdlib>
#include <unistd.h>

namespace actor_runtime::detail {
static std::shared_ptr<Engine> running;
static std::mutex lifecycle;
static std::atomic<ActorId> nextActor{anonymousId + 1};
static std::atomic<bool> stoppingInProgress{false};
static thread_local bool lifecycleThread = false;

struct LifecycleScope {
    LifecycleScope() {
        lifecycleThread = true;
    }
    ~LifecycleScope() {
        lifecycleThread = false;
    }
};

struct StoppingScope {
    StoppingScope() {
        stoppingInProgress.store(true);
    }
    ~StoppingScope() {
        stoppingInProgress.store(false);
    }
};

static bool RuntimeThread() {
    return workerThread || blockingThread || watchdogThread;
}

std::shared_ptr<Engine> Acquire() {
    auto engine = std::atomic_load(&running);
    if (!engine) {
        throw RuntimeError(ArNotRunning);
    }
    return engine;
}

bool ValidName(std::string_view name) {
    if (name.empty() || name.size() > 47) {
        return false;
    }
    return name.find_first_not_of(
               "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-.") ==
           std::string_view::npos;
}

static bool InvalidSystemName(const Config& config) {
    if (!config.enableIpc && config.name.empty()) {
        return false;
    }
    return !ValidName(config.name);
}

static int64_t MaxWatchdogInterval() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::duration::max() / 2)
        .count();
}

static void ValidateWatchdog(const Config& config) {
    if (config.watchdogInterval < 0 || config.watchdogInterval > MaxWatchdogInterval()) {
        LogLine(LogLevel::Debug) << "invalid watchdogInterval ms=" << config.watchdogInterval;
        throw RuntimeError(ArInvalidArgument);
    }
}

static void Validate(const Config& config) {
    if (InvalidSystemName(config)) {
        LogLine(LogLevel::Debug) << "invalid system name name=" << config.name;
        throw RuntimeError(ArInvalidArgument);
    }
    if (!config.workerCount || config.fiberStackSize < 65536 ||
        config.fiberStackSize > (1U << 30)) {
        LogLine(LogLevel::Debug) << "invalid worker or fiber stack configuration";
        throw RuntimeError(ArInvalidArgument);
    }
    if (!config.maxMessageSize || config.maxMessageSize > 65536) {
        LogLine(LogLevel::Debug) << "invalid maxMessageSize size=" << config.maxMessageSize;
        throw RuntimeError(ArInvalidArgument);
    }
    if (!config.blockingThreadCount || !config.maxBlockingQueue) {
        LogLine(LogLevel::Debug) << "invalid blocking pool threads=" << config.blockingThreadCount
                                 << " queue=" << config.maxBlockingQueue;
        throw RuntimeError(ArInvalidArgument);
    }
    ValidateWatchdog(config);
}

Engine::Engine(Config config)
    : config(std::move(config)),
      epoch(static_cast<uint64_t>(Clock::now().time_since_epoch().count()) ^
            (static_cast<uint64_t>(::getpid()) << 32)),
      transport(*this), blockingPool(*this), watchdog(*this) {
    Validate(this->config);
    pool = std::make_shared<PayloadPool>(this->config.cachedBuffersPerSize);
    for (size_t i = 0; i < this->config.workerCount; ++i) {
        workers.emplace_back(std::make_unique<Worker>(*this));
    }
}

void Engine::Start() {
    try {
        if (config.enableIpc) {
            transport.Listen();
        }
        blockingPool.Start(config.blockingThreadCount, config.maxBlockingQueue);
        for (auto& worker : workers) {
            worker->thread = std::thread(&Worker::Run, worker.get());
        }
        watchdog.Start();
    } catch (...) {
        Stop();
        throw;
    }
}

void Engine::Stop() {
    StoppingScope stoppingScope;
    blockingPool.RejectNew();
    {
        std::lock_guard lock(mutex);
        stopping = true;
        for (auto& entry : instances) {
            auto& reason = entry.second->stopping;
            if (!reason) {
                reason = StopReason::SystemShutdown;
            }
            entry.second->watchdog.pending = false;
        }
        for (auto& entry : calls) {
            entry.second->changed.notify_one();
        }
    }
    watchdog.Stop();
    blockingPool.CancelPending();
    transport.Close();
    for (auto& worker : workers) {
        worker->changed.notify_one();
    }
    for (auto& worker : workers) {
        if (worker->thread.joinable()) {
            worker->thread.join();
        }
    }
    blockingPool.Stop();
}

void Engine::RequireRunning() const {
    if (stopping) {
        throw RuntimeError(ArSystemStopping);
    }
}

static void CheckTimeout(Duration timeout) {
    if (timeout.count() < 0 || timeout > std::chrono::hours(24 * 365 * 100)) {
        LogLine(LogLevel::Debug) << "invalid timeoutMs=" << timeout.count();
        throw RuntimeError(ArInvalidArgument);
    }
}

ActorRef Engine::AssignIdentity(Actor& actor, std::string name) {
    ActorRef ref(nextActor++);
    if (name.empty()) {
        name = "actor-" + std::to_string(ref.Id());
        while (names.count(name)) {
            ref = ActorRef(nextActor++);
            name = "actor-" + std::to_string(ref.Id());
        }
    }
    if (!ValidName(name)) {
        LogLine(LogLevel::Debug) << "invalid actor name name=" << name;
        throw RuntimeError(ArInvalidArgument);
    }
    if (names.count(name)) {
        LogLine(LogLevel::Warn) << "actor name in use name=" << name;
        throw RuntimeError(ArNameInUse);
    }
    actor.self = ref;
    actor.address = {config.name, std::move(name)};
    return ref;
}

ActorRef Engine::Register(std::unique_ptr<Actor> actor, ActorOptions options) {
    if (!actor || actor->generation != epoch) {
        LogLine(LogLevel::Debug) << "invalid actor instance";
        throw RuntimeError(ArInvalidArgument);
    }
    CheckTimeout(options.idleTimeout);
    std::shared_ptr<Cell> cell;
    std::lock_guard lock(mutex);
    RequireRunning();
    auto ref = AssignIdentity(*actor, std::move(options.name));
    const auto& name = actor->Name();
    if (instances.size() >= config.maxActors) {
        LogLine(LogLevel::Warn) << "actor limit reached limit=" << config.maxActors;
        throw RuntimeError(ArLimitReached);
    }
    auto& worker = *workers[nextWorker++ % workers.size()];
    cell = std::make_shared<Cell>(worker, std::move(actor), options.idleTimeout);
    names.emplace(name, ref.Id());
    try {
        instances.emplace(ref.Id(), cell.get());
        worker.actors.push_back(cell);
    } catch (...) {
        instances.erase(ref.Id());
        names.erase(name);
        throw;
    }
    worker.changed.notify_one();
    LogLine(LogLevel::Info) << "actor registered name=" << name << " id=" << ref.Id();
    return ref;
}

Cell* Engine::Lookup(ActorId id) const {
    auto it = instances.find(id);
    if (it == instances.end() || it->second->stopping) {
        return nullptr;
    }
    return it->second;
}

bool Engine::Configure(ActorRef ref, std::optional<Duration> timeout) {
    std::lock_guard lock(mutex);
    auto* cell = Lookup(ref.Id());
    if (!cell) {
        return false;
    }
    if (timeout) {
        CheckTimeout(*timeout);
        cell->idleTimeout = *timeout;
        cell->lastMessage = Clock::now();
        LogLine(LogLevel::Debug) << "actor idle timeout updated name=" << cell->actor->Name()
                                 << " timeoutMs=" << timeout->count();
    } else {
        cell->stopping = StopReason::Explicit;
        LogLine(LogLevel::Debug) << "actor stop requested name=" << cell->actor->Name()
                                 << " id=" << ref.Id();
    }
    cell->owner.changed.notify_one();
    return true;
}
}

namespace actor_runtime {
using namespace detail;

static void EnsureExitCleanup() {
    [[maybe_unused]] static const bool registered = [] {
        if (std::atexit(&ActorSystem::Stop) != 0) {
            LogLine(LogLevel::Warn) << "atexit cleanup registration failed";
            return false;
        }
        return true;
    }();
}

ActorSystem& ActorSystem::Shell() {
    static ActorSystem system;
    return system;
}

ActorSystem& ActorSystem::Start() {
    return Start(Config{});
}

ActorSystem& ActorSystem::Start(Config config) {
    if (lifecycleThread) {
        throw std::logic_error("Start inside system lifecycle");
    }
    if (RuntimeThread()) {
        throw std::logic_error("Start inside worker");
    }
    std::lock_guard lock(lifecycle);
    LifecycleScope lifecycleScope;
    if (IsRunning()) {
        throw std::logic_error("Already running");
    }
    auto& system = Shell();
    EnsureExitCleanup();
    auto engine = std::make_shared<Engine>(std::move(config));
    try {
        engine->Start();
    } catch (const std::exception& error) {
        LogSafe(LogLevel::Error,
                [&](std::ostream& out) { out << "system start failed: " << error.what(); });
        throw;
    }
    LogLine(LogLevel::Info) << "system started name=" << engine->config.name
                            << " workers=" << engine->config.workerCount
                            << " ipc=" << (engine->config.enableIpc ? 1 : 0);
    std::atomic_store(&running, std::move(engine));
    return system;
}

void ActorSystem::Stop() {
    if (lifecycleThread) {
        return;
    }
    if (RuntimeThread()) {
        if (stoppingInProgress.load()) {
            return;
        }
        throw std::logic_error("Stop inside worker");
    }
    std::lock_guard lock(lifecycle);
    LifecycleScope lifecycleScope;
    auto engine = std::atomic_load(&running);
    if (!engine) {
        return;
    }
    LogLine(LogLevel::Info) << "system stopping name=" << engine->config.name;
    engine->Stop();
    LogLine(LogLevel::Info) << "system stopped name=" << engine->config.name;
    std::atomic_store(&running, std::shared_ptr<Engine>{});
}

bool ActorSystem::IsRunning() {
    return !!std::atomic_load(&running);
}

ActorSystem& ActorSystem::Instance() {
    if (!IsRunning()) {
        throw std::logic_error("Not running");
    }
    return Shell();
}

std::string ActorSystem::Name() const {
    return Acquire()->config.name;
}

RuntimeStats ActorSystem::Stats() const {
    auto engine = Acquire();
    std::lock_guard lock(engine->mutex);
    size_t count = engine->liveFibers;
    return {engine->workers.size(), engine->instances.size(), count,
            engine->liveStacks,     engine->switches,         engine->calls.size(),
            engine->dropped,        engine->errors,           HasSanitizer()};
}

ActorRef ActorSystem::RegisterActor(std::unique_ptr<Actor> actor, ActorOptions options) {
    return Acquire()->Register(std::move(actor), std::move(options));
}

ActorRef ActorSystem::Ref(ActorId id) const noexcept {
    return ActorRef(id);
}

std::optional<ActorRef> ActorSystem::Find(std::string_view name) const {
    auto engine = Acquire();
    std::lock_guard lock(engine->mutex);
    auto found = engine->names.find(name);
    if (found == engine->names.end() || !engine->Lookup(found->second)) {
        return {};
    }
    return ActorRef(found->second);
}

bool ActorSystem::StopActor(ActorRef ref) {
    return Acquire()->Configure(ref, {});
}

bool ActorSystem::SetIdleTimeout(ActorRef ref, Duration timeout) {
    return Acquire()->Configure(ref, timeout);
}

Actor::Actor() : generation(Acquire()->epoch) {}

Actor::Actor(uint64_t generation) : generation(generation) {}

Actor::Actor(ActorSystem&) : Actor() {}

ActorId Actor::Id() const noexcept {
    return self.Id();
}

ActorRef Actor::Self() const noexcept {
    return self;
}

const std::string& Actor::Name() const noexcept {
    return address.name;
}

ActorAddress Actor::Address() const {
    return address;
}

FiberId Actor::Start(CoroutineBody body) {
    if (!currentCell || currentCell->actor.get() != this || currentCell->closing) {
        throw std::logic_error("Outside active actor");
    }
    return currentCell->Launch(std::move(body));
}

void Actor::SetIdleTimeout(Duration timeout) {
    ActorSystem::Instance().SetIdleTimeout(self, timeout);
}

void Actor::StopSelf() {
    ActorSystem::Instance().StopActor(self);
}

ActorRef::ActorRef(ActorId id) : id(id) {}

ActorId ActorRef::Id() const noexcept {
    return id;
}

ActorRef::operator bool() const noexcept {
    return id != 0;
}

bool ActorRef::IsAlive() const {
    auto engine = std::atomic_load(&running);
    if (!engine) {
        return false;
    }
    std::lock_guard lock(engine->mutex);
    return engine->Lookup(id);
}

ActorAddress ActorRef::Address() const {
    auto engine = Acquire();
    std::lock_guard lock(engine->mutex);
    auto cell = engine->Lookup(id);
    if (!cell) {
        throw RuntimeError(ArActorStopped);
    }
    return cell->actor->Address();
}
}
