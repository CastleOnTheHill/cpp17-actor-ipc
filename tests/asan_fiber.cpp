#include "job.h"
#include <array>
#include <vector>
#ifdef AR_ASAN
#include <sanitizer/asan_interface.h>
#endif

struct BigPayload {
    uint8_t bytes[4096];
};

static void InspectBuffer(uint8_t* buffer, size_t length) {
#ifdef AR_ASAN
    Check(!__asan_region_is_poisoned(buffer, length));
    Check(__asan_address_is_poisoned(buffer + length));
#else
    (void)buffer;
    (void)length;
#endif
}

static std::any Stress(CoroutineContext& context) {
    auto owner = std::this_thread::get_id();
    std::array<uint8_t, 513> local{};
    std::vector<uint8_t> heap(8193, 93);
    InspectBuffer(local.data(), local.size());
    auto id = context.Self().Id();
    for (unsigned i = 0; i < 12; ++i) {
        local.fill(static_cast<uint8_t>(id + i));
        auto result = context.Await(WaitSpec::Timer(Clock::now() + 1ms));
        Check(result.reason == WakeReason::Timeout);
        Check(owner == std::this_thread::get_id());
        InspectBuffer(local.data(), local.size());
        Check(local.back() == static_cast<uint8_t>(id + i));
        Check(heap.back() == 93);
    }
    return 123;
}

static std::any Wave(CoroutineContext& context) {
    std::vector<WaitSpec> children;
    for (unsigned i = 0; i < 12; ++i) {
        children.push_back(WaitSpec::Child(context.Spawn(Stress)));
    }
    auto result = context.Await(WaitSpec::All(std::move(children)));
    result.RethrowIfError();
    for (auto& child : result.children) {
        Check(child.As<int>() == 123);
    }
    return {};
}

static std::any PayloadLifetime(CoroutineContext& context) {
    BigPayload payload{};
    payload.bytes[4095] = 129;
    context.Self().Send(5, payload);
    payload.bytes[4095] = 0;
    auto message = context.Await(WaitSpec::Message({5})).As<MessagePtr>();
    context.Await(WaitSpec::Timer(Clock::now() + 1ms));
    Check(message->Read(payload));
    Check(payload.bytes[4095] == 129);
    return {};
}

int main() {
    return Run([] {
        auto& system = ActorSystem::Start();
        for (int i = 0; i < 3; ++i) {
            TestJob(Wave);
        }
        TestJob(PayloadLifetime);
        auto stats = system.Stats();
        Check(stats.fiberSwitches >= 2 * 36 * 13);
        Check(stats.liveStacks == 0);
#ifdef AR_ASAN
        Check(stats.asanFiberHooks);
#endif
        std::cout << "Switches " << stats.fiberSwitches << ", hooks " << stats.asanFiberHooks
                  << '\n';
    });
}
