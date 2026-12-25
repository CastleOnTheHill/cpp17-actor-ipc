#include "actor_runtime/actor_system.h"
#include "actor_runtime/coroutine_context.h"
#include <atomic>
#include <future>
#include <iostream>
#include <thread>

using namespace actor_runtime;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Context = CoroutineContext;
using Wait = WaitSpec;

enum class Scenario { Sale, OutOfStock, PaymentTimeout, CustomerCancel };
enum class Action : uint32_t { Answer, Ignore, Cancel };
enum : TypeId { Begin = 200, Query, Response, CancelOrder };
struct Request {
    int32_t value{};
    uint32_t action{};
};
struct Answer {
    int32_t value{};
};

struct Counters {
    std::atomic<int> opened{0};
    std::atomic<int> closed{0};
    std::atomic<int> cancelled{0};
};
struct Reservation {
    explicit Reservation(Counters& counts) : counts(counts) {
        ++counts.opened;
    }

    ~Reservation() {
        ++counts.closed;
    }
    Counters& counts;
};

static void Require(bool ok, const char* message) {
    if (!ok) {
        throw std::runtime_error(message);
    }
}

class Services final : public Actor {
    void OnMessage(MessagePtr message) override {
        Request request{};
        if (message->Type() != Query || !message->Read(request)) {
            return;
        }
        if (request.action == static_cast<uint32_t>(Action::Cancel)) {
            ActorSystem::Instance().Ref(message->Sender()).Send(CancelOrder);
        }
        if (request.action != static_cast<uint32_t>(Action::Answer)) {
            return;
        }
        Start([message, request](Context& context) -> std::any {
            context.Await(Wait::Timer(Clock::now() + 1ms));
            context.ThrowIfCancelled();
            message->Reply(Response, Answer{request.value});
            return {};
        });
    }
};

struct Session {
    Counters counts{};
    std::promise<Scenario> done{};
};

class Order final : public Actor {
public:
    Order(ActorRef service, Scenario scenario, std::shared_ptr<Session> session)
        : service(service), scenario(scenario), session(std::move(session)) {}

private:
    ActorRef service{};
    Scenario scenario{};
    std::shared_ptr<Session> session{};

    int Ask(Context& context, Request query) {
        Reservation resource(session->counts);
        auto id = service.Send(Query, query);
        auto result = context.Await(
            Wait::Any({Wait::Message({Response, id}), Wait::Timer(Clock::now() + 5s)}));
        if (context.CancellationRequested()) {
            ++session->counts.cancelled;
            context.ThrowIfCancelled();
        }
        Require(result.reason == WakeReason::Message, "Service timeout");
        Answer answer{};
        Require(result.As<MessagePtr>()->Read(answer), "Bad response");
        if (answer.value < 0) {
            throw std::out_of_range("Out of stock");
        }
        return answer.value;
    }

    FiberId QueryAsync(Context& context, int32_t value, Action action = Action::Answer) {
        return context.Spawn([this, value, action](Context& child) {
            return Ask(child, {value, static_cast<uint32_t>(action)});
        });
    }

    int BestQuote(Context& context) {
        auto fast = QueryAsync(context, 199);
        auto slow = QueryAsync(context, 210, Action::Ignore);
        auto first = context.Await(Wait::Any({Wait::Child(fast), Wait::Child(slow)}));
        Require(first.branchIndex == 0 && first.As<int>() == 199, "Unexpected quote");
        Require(context.Cancel(slow), "Quote already cancelled");
        auto settled = context.Await(Wait::AllSettled({Wait::Child(fast), Wait::Child(slow)}));
        Require(settled.children[1].reason == WakeReason::Cancelled, "Slow quote leaked");
        return first.As<int>();
    }

    static int Risk(Context& context) {
        auto score = context.Spawn([](Context& child) {
            child.Await(Wait::Timer(Clock::now() + 1ms));
            child.ThrowIfCancelled();
            return 7;
        });
        return context.Await(Wait::Child(score)).As<int>();
    }

    bool Available(Context& context) {
        auto quote = context.Spawn([this](Context& child) { return BestQuote(child); });
        auto inventory = QueryAsync(context, scenario == Scenario::OutOfStock ? -1 : 1);
        auto risk = context.Spawn(Risk);
        auto check = context.Await(
            Wait::All({Wait::Child(quote), Wait::Child(inventory), Wait::Child(risk)}));
        Require(check.children[0].As<int>() == 199 && check.children[2].As<int>() == 7,
                "Prerequisites out of order");
        try {
            check.RethrowIfError();
        } catch (const std::out_of_range&) {
            return false;
        }
        return check.children[1].As<int>() == 1;
    }

    bool Pay(Context& context) {
        auto action = Action::Answer;
        if (scenario == Scenario::PaymentTimeout) {
            action = Action::Ignore;
        }
        if (scenario == Scenario::CustomerCancel) {
            action = Action::Cancel;
        }
        auto bank = QueryAsync(context, 1, action);
        auto compliance = context.Spawn([this](Context& child) {
            Reservation resource(session->counts);
            child.Await(Wait::Timer(Clock::now() + 2ms));
            child.ThrowIfCancelled();
            return true;
        });
        auto approvals = context.Await(Wait::All({Wait::Child(bank), Wait::Child(compliance)}));
        context.ThrowIfCancelled();
        approvals.RethrowIfError();
        auto settlement =
            context.RunBlocking([amount = approvals.children[0].As<int>()] { return amount == 1; });
        return settlement && approvals.children[1].As<bool>();
    }

    Scenario Decide(Context& context) {
        if (!Available(context)) {
            return Scenario::OutOfStock;
        }
        auto payment = context.Spawn([this](Context& child) { return Pay(child); });
        auto limit = scenario == Scenario::PaymentTimeout ? 40ms : 2000ms;
        auto decision = context.Await(Wait::Any({Wait::Child(payment), Wait::Message({CancelOrder}),
                                                 Wait::Timer(Clock::now() + limit)}));
        decision.RethrowIfError();
        if (decision.branchIndex == 0) {
            Require(decision.As<bool>(), "Payment rejected");
            return Scenario::Sale;
        }
        Require(context.Cancel(payment), "Payment already finished");
        auto cleanup = context.Await(Wait::Child(payment));
        Require(cleanup.reason == WakeReason::Cancelled, "Payment leaked");
        return decision.branchIndex == 1 ? Scenario::CustomerCancel : Scenario::PaymentTimeout;
    }

    static void Settle(Context& context) {
        auto audit = context.Spawn([](Context&) { return std::string("saved"); });
        auto notify =
            context.Spawn([](Context&) -> std::any { throw std::runtime_error("Mail offline"); });
        auto result = context.Await(
            Wait::AllSettled({Wait::Child(audit), Wait::Child(notify), Wait::Timer(Clock::now())}));
        Require(result.reason == WakeReason::Settled, "Failed settlement");
        Require(result.children[0].As<std::string>() == "saved", "Audit missing");
        Require(result.children[1].reason == WakeReason::Error, "Error lost");
        Require(result.children[2].reason == WakeReason::Timeout, "Timeout lost");
    }

    void OnMessage(MessagePtr message) override {
        if (message->Type() != Begin) {
            return;
        }
        Start([this](Context& context) -> std::any {
            auto status = Decide(context);
            Settle(context);
            session->done.set_value(status);
            return {};
        });
    }

    void OnCoroutineError(FiberId, std::exception_ptr error) override {
        session->done.set_exception(error);
    }
};

static void Simulate(size_t workers, Scenario scenario) {
    ActorSystem::Config config;
    config.workerCount = workers;
    auto& system = ActorSystem::Start(config);
    auto session = std::make_shared<Session>();
    auto result = session->done.get_future();
    auto services = system.Spawn<Services>({"services"});
    auto order = system.Spawn<Order>({"order"}, services, scenario, session);
    order.Send(Begin);
    Require(result.wait_for(5s) == std::future_status::ready, "Order stalled");
    Require(result.get() == scenario, "Unexpected status");
    auto limit = Clock::now() + 2s;
    while (system.Stats().liveFibers && Clock::now() < limit) {
        std::this_thread::sleep_for(1ms);
    }
    auto stats = system.Stats();
    ActorSystem::Stop();
    auto& counts = session->counts;
    const bool cancelled =
        scenario == Scenario::PaymentTimeout || scenario == Scenario::CustomerCancel;
    Require(counts.cancelled == (cancelled ? 2 : 1), "Cancellation missing");
    Require(counts.opened == counts.closed, "Unreleased reservation");
    Require(!stats.liveFibers && !stats.liveStacks, "Unreleased stack");
    const char* names[] = {"成交", "缺货拒单", "支付超时", "用户撤单"};
    std::cout << workers << " workers, " << names[static_cast<int>(scenario)] << ", released "
              << counts.closed << '\n';
}

int main() {
    try {
        for (auto workers : {1U, 4U}) {
            for (auto scenario : {Scenario::Sale, Scenario::OutOfStock, Scenario::PaymentTimeout,
                                  Scenario::CustomerCancel}) {
                Simulate(workers, scenario);
            }
        }
    } catch (const std::exception& error) {
        ActorSystem::Stop();
        std::cerr << error.what() << '\n';
        return 1;
    }
}
