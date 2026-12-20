#include "job.h"
using Context = CoroutineContext;
using Wait = WaitSpec;
using Reason = WakeReason;

static std::any Park(Context& context) {
    context.Await(Wait::Message({80}));
    context.ThrowIfCancelled();
    return 4;
}

static std::any Fail(Context&) {
    throw std::domain_error("failed child");
}

static std::any Contract(Context& context) {
    Throws<std::invalid_argument>([] { Wait::Any({}); });
    Check(Wait::Child(1).Kind() == WaitKind::Child);
    Throws<std::invalid_argument>([&] { context.Cancel(0); });
    Throws<std::invalid_argument>([&] { context.Await(Wait::Child(9999)); });
    auto child = context.Spawn(Park);
    Check(context.Cancel(child));
    Check(!context.Cancel(child));
    auto fail = context.Spawn(Fail);
    auto both = context.Await(Wait::All({Wait::Child(child), Wait::Child(fail)}));
    Check(both.reason == Reason::Error);
    Throws<std::domain_error>([&] { both.RethrowIfError(); });
    auto again = context.Await(Wait::All({Wait::Child(fail), Wait::Child(child)}));
    Check(again.reason == Reason::Error);
    Check(context.Await(Wait::All({Wait::Child(child)})).reason == Reason::Cancelled);
    auto settled = context.Await(Wait::AllSettled({Wait::Child(child), Wait::Child(fail)}));
    settled.RethrowIfError();
    Check(settled.children[0].reason == Reason::Cancelled);
    Check(!context.Cancel(child));
    Throws<std::bad_any_cast>([&] { settled.As<int>(); });
    return {};
}

static std::any Nested(Context& context) {
    auto first = context.Spawn([](Context& child) {
        child.Self().Send(81);
        return Park(child);
    });
    auto second = context.Spawn([](Context& child) {
        child.Self().Send(82);
        return Park(child);
    });
    context.Await(Wait::All({Wait::Message({81}), Wait::Message({82})}));
    context.Self().Send(80);
    auto joined = context.Await(
        Wait::All({Wait::Any({Wait::Child(first), Wait::Timer(Clock::now() + 2s)}),
                   Wait::AllSettled({Wait::Child(second), Wait::Timer(Clock::now() + 5ms)})}));
    Check(joined.children[0].As<int>() == 4);
    Check(joined.children[1].children[0].As<int>() == 4);
    auto win = context.Await(Wait::Any({Wait::Child(first), Wait::Child(second)}));
    Check(win.branchIndex == 0);
    return {};
}

static std::any Cooperate(Context& context) {
    auto child = context.Spawn([&context](Context& other) {
        Throws<std::logic_error>([&] { context.Cancel(1); });
        other.Self().Send(83);
        auto result = other.Await(Wait::AllSettled({Wait::Message({7})}));
        Check(result.reason == Reason::Cancelled);
        Check(other.Await(Wait::Message({8})).reason == Reason::Cancelled);
        Throws<OperationCancelled>([&] { other.Spawn(Park); });
        return 5;
    });
    context.Await(Wait::Message({83}));
    Check(context.Cancel(child));
    Check(context.Await(Wait::Child(child)).As<int>() == 5);
    return {};
}

static void Detached() {
    auto detached = std::make_shared<std::atomic<int>>(0);
    TestJob([detached](Context& context) -> std::any {
        context.Spawn(
            [detached](Context& other) {
                other.Await(Wait::Timer(Clock::now() + 2ms));
                other.ThrowIfCancelled();
                ++*detached;
                return 0;
            },
            ChildLifetime::DetachedFromParent);
        context.Spawn(Park);
        return {};
    });
    Check(*detached == 1);
}

int main() {
    return Run([] {
        ActorSystem::Start();
        TestJob(Contract);
        TestJob(Nested);
        TestJob(Cooperate);
        Detached();
        ActorSystem::Stop();
        ActorSystem::Config config;
        config.maxFibers = 1;
        ActorSystem::Start(config);
        TestJob([](Context& context) -> std::any {
            Expect(ArLimitReached, [&] { context.Spawn(Park); });
            return {};
        });
    });
}
