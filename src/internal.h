#pragma once
#include "actor_runtime/actor_system.h"
#include "actor_runtime/coroutine_context.h"
#include "blocking.h"
#include "log.h"
#include "watchdog.h"
#include <array>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <list>
#include <map>
#include <mutex>
#include <sys/stat.h>
#include <thread>
#include <ucontext.h>

namespace actor_runtime::detail {
using Clock = std::chrono::steady_clock;
using Time = Clock::time_point;
using Duration = std::chrono::milliseconds;
using Config = ActorSystem::Config;
struct Cell;
struct Worker;
extern thread_local Cell* currentCell;
extern thread_local Fiber* currentFiber;
extern thread_local bool workerThread;
extern thread_local bool blockingThread;
extern thread_local bool watchdogThread;

struct WaitNode {
    explicit WaitNode(WaitSpec spec, const Fiber& owner);
    void Update(const Fiber& owner, const MessagePtr& message, Time now);
    bool Matches(const MessagePtr& message) const;
    void UpdateChild(const Fiber& owner);
    void UpdateBranches(const Fiber& owner, const MessagePtr& message, Time now);
    void Collect();
    Time NextDeadline() const;
    WaitSpec spec;
    bool done = false;
    WaitResult result{};
    std::vector<WaitNode> branches{};
};

struct Context {
    ucontext_t state{};
    void* fakeStack = nullptr;
    const void* bottom = nullptr;
    size_t size = 0;
};

struct Stack {
    explicit Stack(Engine& engine);
    Engine& engine;
    ~Stack();
    Stack(const Stack&) = delete;

    Stack& operator=(const Stack&) = delete;
    void* mapping{};
    size_t mappingSize{};
    Context context{};
};

struct Child {
    ChildLifetime lifetime{};
    std::optional<WaitResult> completion{};
};

struct Fiber {
    Fiber(Cell& cell, FiberId id, Actor::CoroutineBody body, FiberId parent);
    static void Enter();
    void Execute();
    void Suspend();
    void Resume();
    void Update(const MessagePtr& message, Time now);
    void Wake();
    void RequestCancel();
    void CancelDirectChildren();
    void CancelDescendants();
    std::list<FiberId>::iterator queuePosition{};
    void Finish();
    Cell& cell;
    FiberId id{};
    Actor::CoroutineBody body{};
    FiberId parent{};
    Stack stack;
    std::map<FiberId, Child> children{};
    std::unique_ptr<WaitNode> wait{};
    std::shared_ptr<BlockingOperation> blocking{};
    bool blockingReady = false;
    bool cancelled = false;
    bool done = false;
    WaitResult outcome{};
};

bool HasSanitizer() noexcept;

struct Cell {
    Cell(Worker& owner, std::unique_ptr<Actor> actor, Duration timeout);
    void UpdateWaits(const MessagePtr& message);
    void PollBlocking();
    void RespondWatchdog(const WatchdogProbe& probe);
    Time NextDeadline() const;
    FiberId Launch(Actor::CoroutineBody body, FiberId parent = 0);
    bool Cancel(FiberId id);
    void ResumeOne();
    void CancelAll();
    void Report(FiberId id, std::exception_ptr error);
    Worker& owner;
    std::unique_ptr<Actor> actor{};
    Duration idleTimeout{};
    Time lastMessage = Clock::now();
    bool starting = true;
    bool closing = false;
    std::optional<StopReason> stopping{};
    std::deque<MessagePtr> mailbox{};
    std::map<FiberId, std::unique_ptr<Fiber>> fibers{};
    std::list<FiberId> ready{};
    std::list<FiberId> parked{};
    WatchdogProbe watchdog{};
    bool preferMessage = false;
    bool preferWatchdog = false;
};

enum class Task { None, Start, Message, Resume, Timer, Stop, Watchdog };
struct Worker {
    explicit Worker(Engine& engine);
    void Run();
    bool Select();
    bool Scan(Time now, Time& wake);
    Task Inspect(Cell& cell, Time now, Time& wake);
    Task NextTask(Cell& cell, Time now, Time& wake);
    void Execute();
    void Close();
    Engine& engine;
    std::thread thread{};
    std::condition_variable changed{};
    std::list<std::shared_ptr<Cell>> actors{};
    Context scheduler{};
    std::shared_ptr<Cell> selected{};
    MessagePtr message{};
    WatchdogProbe watchdogProbe{};
    Task task = Task::None;
};

struct Destination {
    ActorAddress address{};
    ActorId instance = 0;
    uint64_t epoch = 0;
};

struct Packet {
    TypeId type{};
    MessageId id{};
    MessageId correlation{};
    Route source{};
    const void* data{};
    size_t size{};
};

struct Transport {
    explicit Transport(Engine& engine);
    ~Transport();
    Transport(const Transport&) = delete;

    Transport& operator=(const Transport&) = delete;
    void Listen();
    void Close();
    void ReleaseLock();
    void Send(const Destination& target, const Packet& packet);
    void Receive(std::vector<uint8_t>& buffer);
    Engine& engine;
    int socketFd = -1;
    int lockFd = -1;
    std::string path{};
    std::string lockPath{};
    struct stat boundSocket{};
    bool createdLock = false;
    std::thread thread{};
    std::atomic<bool> closed{false};
};

struct Pending {
    Time deadline{};
    ActorId localTarget = 0;
    bool stopped = false;
    std::condition_variable changed{};
    MessagePtr response{};
};

struct PayloadPool {
    using Buffer = std::vector<uint8_t>;
    explicit PayloadPool(size_t count);
    Buffer Copy(const void* data, size_t size);
    void Release(Buffer buffer);
    std::mutex mutex{};
    std::array<std::vector<Buffer>, 11> bins{};
};

struct Engine {
    explicit Engine(Config config);
    void Start();
    void Stop();
    void RequireRunning() const;
    ActorRef AssignIdentity(Actor& actor, std::string name);
    ActorRef Register(std::unique_ptr<Actor> actor, ActorOptions options);
    Cell* Lookup(ActorId id) const;
    Cell& Resolve(const Destination& target);
    bool Configure(ActorRef ref, std::optional<Duration> timeout);
    MessageId Send(const Destination& target, ArRequest request, MessageId correlation,
                   ActorId sender);
    void RoutePacket(const Destination& target, const Packet& packet);
    void Deliver(const Destination& target, const Packet& packet);
    MessagePtr Call(const ActorAddress& target, ArRequest request, Time deadline);
    void ReplyToCaller(MessagePtr message);
    void BindCaller(const Packet& packet, ActorId actor);
    void FailCalls(ActorId actor);
    void CheckPayloadSize(size_t size) const;
    std::vector<WatchdogTarget> WatchdogActiveTargets();
    std::vector<WatchdogTarget> WatchdogEnqueueRound(uint64_t expectedEpoch, uint64_t round);
    Config config{};
    uint64_t epoch{};
    std::mutex mutex{};
    bool stopping = false;
    std::vector<std::unique_ptr<Worker>> workers{};
    size_t nextWorker = 0;
    std::map<ActorId, Cell*> instances{};
    std::map<std::string, ActorId, std::less<>> names{};
    std::map<MessageId, Pending*> calls{};
    std::atomic<size_t> liveStacks{0};
    std::atomic<size_t> liveFibers{0};
    std::atomic<size_t> switches{0};
    std::atomic<size_t> dropped{0};
    std::atomic<size_t> errors{0};
    Transport transport;
    std::shared_ptr<PayloadPool> pool{};
    BlockingPool blockingPool;
    Watchdog watchdog;
};

inline constexpr ActorId anonymousId = 1;
std::shared_ptr<Engine> Acquire();
bool ValidName(std::string_view name);
}
