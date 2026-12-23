#include "internal.h"
#include <exception>
#include <stdexcept>
#include <utility>

namespace actor_runtime::detail {
thread_local bool blockingThread = false;

BlockingOperation::BlockingOperation(Worker& owner, std::function<void()> task)
    : task_(std::move(task)), owner_(&owner) {}

void BlockingOperation::Run() {
    if (task_) {
        try {
            task_();
        } catch (...) {
        }
    }
    task_ = nullptr;
}

void BlockingOperation::Discard() noexcept {
    task_ = nullptr;
}

bool BlockingOperation::Completed() const noexcept {
    return completed_;
}

BlockingPool::BlockingPool(Engine& engine) : engine_(engine) {}

BlockingPool::~BlockingPool() {
    Stop();
}

void BlockingPool::Start(size_t threadCount, size_t capacity) {
    std::unique_lock lock(mutex_);
    if (started_ || stopping_) {
        throw std::logic_error("Blocking pool already started");
    }
    threadCount_ = threadCount;
    capacity_ = capacity;
    rejecting_.store(false);
    started_ = true;
    try {
        threads_.reserve(threadCount_);
        for (size_t i = 0; i < threadCount_; ++i) {
            threads_.emplace_back(&BlockingPool::WorkerLoop, this);
        }
    } catch (...) {
        rejecting_.store(true);
        stopping_ = true;
        auto threads = std::move(threads_);
        lock.unlock();
        changed_.notify_all();
        for (auto& thread : threads) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        throw;
    }
}

void BlockingPool::Stop() {
    rejecting_.store(true);
    std::vector<std::thread> threads;
    std::deque<std::shared_ptr<BlockingOperation>> pending;
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        pending.swap(queue_);
        threads.swap(threads_);
    }
    changed_.notify_all();
    for (auto& operation : pending) {
        operation->Discard();
    }
    pending.clear();
    for (auto& thread : threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}

void BlockingPool::RejectNew() noexcept {
    rejecting_.store(true);
}

void BlockingPool::CancelPending() {
    std::deque<std::shared_ptr<BlockingOperation>> pending;
    {
        std::lock_guard lock(mutex_);
        pending.swap(queue_);
    }
    for (auto& operation : pending) {
        operation->Discard();
    }
    pending.clear();
}

void BlockingPool::Submit(const std::shared_ptr<BlockingOperation>& operation) {
    std::lock_guard lock(mutex_);
    if (!started_ || stopping_ || rejecting_.load()) {
        throw RuntimeError(ArSystemStopping);
    }
    if (queue_.size() >= capacity_) {
        throw RuntimeError(ArLimitReached);
    }
    queue_.push_back(operation);
    changed_.notify_one();
}

void BlockingPool::Cancel(const std::shared_ptr<BlockingOperation>& operation) {
    if (operation) {
        std::lock_guard lock(mutex_);
        operation->cancelled_ = true;
    }
}

void BlockingPool::WorkerLoop() {
    blockingThread = true;
    for (;;) {
        std::shared_ptr<BlockingOperation> operation;
        bool skipped = false;
        {
            std::unique_lock lock(mutex_);
            changed_.wait(lock, [&] { return stopping_ || !queue_.empty(); });
            if (stopping_) {
                break;
            }
            operation = std::move(queue_.front());
            queue_.pop_front();
            skipped = operation->cancelled_ || rejecting_.load();
        }
        if (skipped) {
            operation->Discard();
            operation.reset();
            continue;
        }
        operation->Run();
        {
            std::lock_guard lock(engine_.mutex);
            operation->completed_ = true;
            operation->owner_->changed.notify_one();
        }
        operation.reset();
    }
}

BlockingStatus AwaitBlocking(Fiber& fiber, std::function<void()> task) {
    if (fiber.cancelled) {
        return BlockingStatus::Cancelled;
    }
    if (std::current_exception() || std::uncaught_exceptions()) {
        throw std::logic_error("Leave the exception handler before suspending");
    }
    auto operation = std::make_shared<BlockingOperation>(fiber.cell.owner, std::move(task));
    fiber.blocking = operation;
    fiber.blockingReady = false;
    try {
        fiber.cell.owner.engine.blockingPool.Submit(operation);
    } catch (...) {
        fiber.blocking.reset();
        fiber.blockingReady = false;
        throw;
    }
    fiber.Suspend();
    auto current = std::move(fiber.blocking);
    fiber.blockingReady = false;
    if (fiber.cancelled) {
        if (current) {
            fiber.cell.owner.engine.blockingPool.Cancel(current);
        }
        return BlockingStatus::Cancelled;
    }
    return BlockingStatus::Completed;
}
}
