#pragma once
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace actor_runtime::detail {
struct Engine;
struct Worker;

class BlockingOperation {
public:
    BlockingOperation(Worker& owner, std::function<void()> task);
    void Run();
    void Discard() noexcept;
    bool Completed() const noexcept;

private:
    friend class BlockingPool;
    std::function<void()> task_{};
    Worker* owner_{};
    bool cancelled_ = false;
    bool completed_{false};
};

class BlockingPool {
public:
    explicit BlockingPool(Engine& engine);
    ~BlockingPool();
    BlockingPool(const BlockingPool&) = delete;
    BlockingPool& operator=(const BlockingPool&) = delete;
    void Start(size_t threadCount, size_t capacity);
    void Stop();
    void RejectNew() noexcept;
    void CancelPending();
    void Submit(const std::shared_ptr<BlockingOperation>& operation);
    void Cancel(const std::shared_ptr<BlockingOperation>& operation);

private:
    void WorkerLoop();
    Engine& engine_;
    std::mutex mutex_{};
    std::condition_variable changed_{};
    std::deque<std::shared_ptr<BlockingOperation>> queue_{};
    std::vector<std::thread> threads_{};
    size_t threadCount_{};
    size_t capacity_{};
    bool started_ = false;
    bool stopping_ = false;
    std::atomic<bool> rejecting_{false};
};
}
