#include "internal.h"
#include <algorithm>
#include <cerrno>
#include <sys/mman.h>
#include <system_error>
#include <unistd.h>
#ifdef AR_ASAN
#include <sanitizer/common_interface_defs.h>
#endif

namespace actor_runtime::detail {
thread_local Fiber* currentFiber = nullptr;
static std::atomic<FiberId> nextFiber{1};

static void Unmap(void* mapping, size_t size) noexcept {
    // Best-effort release: munmap failure cannot be recovered during destruction or throw paths.
    (void)::munmap(mapping, size);
}

bool HasSanitizer() noexcept {
#ifdef AR_ASAN
    return true;
#else
    return false;
#endif
}

Stack::Stack(Engine& engine) : engine(engine) {
    const auto bytes = engine.config.fiberStackSize;
    const size_t page = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
    const size_t usable = (bytes + page - 1) / page * page;
    mappingSize = usable + 2 * page;
    mapping = ::mmap(nullptr, mappingSize, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mapping == MAP_FAILED) {
        LogLine(LogLevel::Error) << "fiber stack mmap failed size=" << mappingSize;
        throw std::bad_alloc();
    }
    auto* bottom = static_cast<char*>(mapping) + page;
    if (::mprotect(bottom, usable, PROT_READ | PROT_WRITE) != 0) {
        LogLine(LogLevel::Error) << "fiber stack mprotect failed size=" << usable
                                 << " errno=" << errno;
        Unmap(mapping, mappingSize);
        throw std::bad_alloc();
    }
    context.bottom = bottom;
    context.size = usable;
#ifdef __APPLE__
    constexpr size_t stackWalkPadding = 64;
    context.size -= stackWalkPadding;
#endif
    ++engine.liveStacks;
}

Stack::~Stack() {
    --engine.liveStacks;
    Unmap(mapping, mappingSize);
}

Fiber::Fiber(Cell& cell, FiberId id, Actor::CoroutineBody body, FiberId parent)
    : cell(cell), id(id), body(std::move(body)), parent(parent), stack(cell.owner.engine) {
    auto& state = stack.context.state;
    if (::getcontext(&state) != 0) {
        int code = errno;
        LogLine(LogLevel::Error) << "getcontext failed errno=" << code;
        throw std::system_error(code, std::generic_category());
    }
    state.uc_stack.ss_sp = const_cast<void*>(stack.context.bottom);
    state.uc_stack.ss_size = stack.context.size;
    state.uc_stack.ss_flags = 0;
    state.uc_link = &cell.owner.scheduler.state;
    ::makecontext(&state, &Fiber::Enter, 0);
}

static void Switch(Context& from, Context& to, [[maybe_unused]] bool finalExit = false) {
#ifdef AR_ASAN
    __sanitizer_start_switch_fiber(finalExit ? nullptr : &from.fakeStack, to.bottom, to.size);
#endif
    if (::swapcontext(&from.state, &to.state) != 0) {
        LogLine(LogLevel::Fatal) << "swapcontext failed errno=" << errno;
        std::terminate();
    }
#ifdef AR_ASAN
    __sanitizer_finish_switch_fiber(from.fakeStack, nullptr, nullptr);
#endif
}

void Fiber::Enter() {
    auto& fiber = *currentFiber;
    auto& scheduler = fiber.cell.owner.scheduler;
#ifdef AR_ASAN
    __sanitizer_finish_switch_fiber(nullptr, &scheduler.bottom, &scheduler.size);
#endif
    fiber.Execute();
    fiber.done = true;
    Switch(fiber.stack.context, scheduler, true);
    LogLine(LogLevel::Fatal) << "fiber resumed after permanent exit";
    std::terminate();
}

void Fiber::Execute() {
    CoroutineContext context(*this);
    try {
        context.ThrowIfCancelled();
        outcome.value = body(context);
        outcome.reason = WakeReason::ChildCompleted;
    } catch (const OperationCancelled&) {
        outcome.reason = WakeReason::Cancelled;
    } catch (...) {
        outcome.error = std::current_exception();
    }
}

void Fiber::Resume() {
    currentFiber = this;
    Switch(cell.owner.scheduler, stack.context);
    currentFiber = nullptr;
    cell.owner.engine.switches += 2;
}

void Fiber::Suspend() {
    Switch(stack.context, cell.owner.scheduler);
}

void Fiber::Update(const MessagePtr& message, Time now) {
    if (!wait || wait->done) {
        return;
    }
    try {
        wait->Update(*this, message, now);
    } catch (...) {
        wait->result.error = std::current_exception();
        wait->result.reason = WakeReason::Error;
        wait->done = true;
    }
    if (wait->done) {
        Wake();
    }
}

void Fiber::Wake() {
    cell.ready.splice(cell.ready.end(), cell.parked, queuePosition);
}

void Fiber::RequestCancel() {
    cancelled = true;
    LogLine(LogLevel::Debug) << "fiber cancelled actor=" << cell.actor->Name() << " fiber=" << id;
    if (wait && !wait->done) {
        wait->done = true;
        Wake();
    }
    if (blocking && !blockingReady) {
        blockingReady = true;
        cell.owner.engine.blockingPool.Cancel(blocking);
        Wake();
    }
}

void Fiber::CancelDirectChildren() {
    for (const auto& [childId, child] : children) {
        if (child.lifetime == ChildLifetime::CancelWithParent && !child.completion) {
            cell.fibers.at(childId)->RequestCancel();
        }
    }
}

void Fiber::CancelDescendants() {
    if (children.empty()) {
        return;
    }
    CancelDirectChildren();
    for (auto it = cell.fibers.upper_bound(id); it != cell.fibers.end(); ++it) {
        auto& younger = *it->second;
        if (younger.cancelled) {
            younger.CancelDirectChildren();
        }
    }
}

void Fiber::Finish() {
    if (!cancelled) {
        CancelDescendants();
    }
    auto found = cell.fibers.find(parent);
    if (found == cell.fibers.end()) {
        if (outcome.error) {
            cell.Report(id, outcome.error);
        }
        return;
    }
    auto& owner = *found->second;
    owner.children.at(id).completion = std::move(outcome);
    owner.Update(nullptr, Clock::now());
}

FiberId Cell::Launch(Actor::CoroutineBody body, FiberId parent) {
    if (!body) {
        throw std::invalid_argument("Empty coroutine");
    }
    auto& runtime = owner.engine;
    if (runtime.liveFibers.fetch_add(1) >= runtime.config.maxFibers) {
        --runtime.liveFibers;
        LogLine(LogLevel::Warn) << "fiber limit reached limit=" << runtime.config.maxFibers;
        throw RuntimeError(ArLimitReached);
    }
    auto id = nextFiber++;
    try {
        auto fiber = std::make_unique<Fiber>(*this, id, std::move(body), parent);
        auto& entry = *fibers.emplace(id, std::move(fiber)).first->second;
        entry.queuePosition = ready.insert(ready.end(), id);
    } catch (...) {
        fibers.erase(id);
        --runtime.liveFibers;
        throw;
    }
    return id;
}

void Cell::ResumeOne() {
    auto id = ready.front();
    parked.splice(parked.end(), ready, ready.begin());
    auto& fiber = *fibers.at(id);
    fiber.Resume();
    if (!fiber.done) {
        return;
    }
    fiber.Finish();
    parked.erase(fiber.queuePosition);
    fibers.erase(id);
    --owner.engine.liveFibers;
}

bool Cell::Cancel(FiberId id) {
    auto found = fibers.find(id);
    if (found == fibers.end() || found->second->cancelled) {
        return false;
    }
    found->second->RequestCancel();
    found->second->CancelDescendants();
    return true;
}

void Cell::CancelAll() {
    for (auto& entry : fibers) {
        entry.second->RequestCancel();
    }
    while (!ready.empty()) {
        ResumeOne();
    }
}

void Cell::UpdateWaits(const MessagePtr& message) {
    auto now = Clock::now();
    for (auto& entry : fibers) {
        entry.second->Update(message, now);
    }
}

void Cell::PollBlocking() {
    for (auto& entry : fibers) {
        auto& fiber = *entry.second;
        if (fiber.blocking && !fiber.blockingReady && fiber.blocking->Completed()) {
            fiber.blockingReady = true;
            fiber.Wake();
        }
    }
}

Time Cell::NextDeadline() const {
    auto time = Time::max();
    for (auto& entry : fibers) {
        auto& wait = entry.second->wait;
        if (wait) {
            time = std::min(time, wait->NextDeadline());
        }
    }
    return time;
}
}

namespace actor_runtime {
OperationCancelled::OperationCancelled() : std::runtime_error("Coroutine cancelled") {}

CoroutineContext::CoroutineContext(detail::Fiber& fiber) : fiber(fiber) {}

void CoroutineContext::CheckOwner() const {
    if (detail::currentFiber != &fiber) {
        throw std::logic_error("Inactive coroutine");
    }
}

ActorRef CoroutineContext::Self() const noexcept {
    return fiber.cell.actor->Self();
}

bool CoroutineContext::CancellationRequested() const noexcept {
    return fiber.cancelled;
}

void CoroutineContext::ThrowIfCancelled() const {
    if (fiber.cancelled) {
        throw OperationCancelled();
    }
}

bool CoroutineContext::Cancel(FiberId id) {
    CheckOwner();
    if (!fiber.children.count(id)) {
        throw std::invalid_argument("Unknown child");
    }
    return fiber.cell.Cancel(id);
}

FiberId CoroutineContext::Spawn(Actor::CoroutineBody body, ChildLifetime lifetime) {
    CheckOwner();
    ThrowIfCancelled();
    auto id = fiber.cell.Launch(std::move(body), fiber.id);
    try {
        fiber.children.emplace(id, detail::Child{lifetime, {}});
    } catch (...) {
        fiber.cell.ready.pop_back();
        fiber.cell.fibers.erase(id);
        --fiber.cell.owner.engine.liveFibers;
        throw;
    }
    return id;
}

WaitResult CoroutineContext::Await(WaitSpec spec) {
    CheckOwner();
    WaitResult result;
    if (!fiber.cancelled) {
        auto node = std::make_unique<detail::WaitNode>(std::move(spec), fiber);
        node->Update(fiber, nullptr, detail::Clock::now());
        if (node->done) {
            return std::move(node->result);
        }
        if (std::current_exception() || std::uncaught_exceptions()) {
            throw std::logic_error("Leave the exception handler before suspending");
        }
        fiber.wait = std::move(node);
        fiber.Suspend();
        result = std::move(fiber.wait->result);
        fiber.wait.reset();
    }
    if (fiber.cancelled) {
        result = WaitResult{};
        result.reason = WakeReason::Cancelled;
    }
    return result;
}
}
