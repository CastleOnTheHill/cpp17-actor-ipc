#include "../src/frame.h"
#include "job.h"
#include <fcntl.h>
#include <fstream>
#include <sys/socket.h>
#include <sys/un.h>

class Sink final : public Actor {
    void OnMessage(MessagePtr message) override {
        if (message->Type() == 10) {
            StopSelf();
        }
        if (message->Type() == 11) {
            SetIdleTimeout(30ms);
        }
        if (message->Type() == 12) {
            message->Reply(13);
            StopSelf();
        }
    }
};

static void PendingCall() {
    auto& system = ActorSystem::Start();
    ArResponse reply{};
    system.Spawn<Sink>({"sink"});
    auto status = ArCall({nullptr, "sink"}, {10, nullptr, 0}, &reply, 500);
    Check(status == ArActorStopped);
    Check(system.Stats().pendingCalls == 0);
    system.Spawn<Sink>({"sink"});
    Check(ArCall({nullptr, "sink"}, {11, nullptr, 0}, &reply, 1000) == ArActorStopped);
    system.Spawn<Sink>({"sink"});
    Check(ArCall({nullptr, "sink"}, {12, nullptr, 0}, &reply, 1000) == ArOk);
    Check(reply.typeId == 13);
    system.Spawn<Sink>({"expired"});
    Check(ArCall({nullptr, "expired"}, {10, nullptr, 0}, &reply, 0) == ArTimeout);
}

static void AutomaticNames() {
    auto& system = ActorSystem::Start();
    auto first = system.Spawn<Sink>({"first"});
    auto reserved = "actor-" + std::to_string(first.Id() + 2);
    auto other = system.Spawn<Sink>({reserved});
    auto generated = system.Spawn<Sink>({});
    Check(generated.Address().name != reserved);
    Check(system.Find(reserved)->Id() == other.Id());
}

static void HandlerIsolation() {
    ActorSystem::Start();
    TestJob([](CoroutineContext& context) -> std::any {
        auto observer = context.Spawn([](CoroutineContext&) { return !std::current_exception(); });
        bool rejected = false;
        try {
            throw std::domain_error("active");
        } catch (const std::domain_error&) {
            try {
                Check(context.Await(WaitSpec::Timer(Clock::now())).reason == WakeReason::Timeout);
                context.Await(WaitSpec::Message({26}));
            } catch (const std::logic_error&) {
                rejected = true;
            }
        }
        Check(context.Await(WaitSpec::Child(observer)).As<bool>());
        Check(rejected);
        return {};
    });
}

static void Frames() {
    detail::Header header{};
    header.magic = detail::signature;
    header.source[0] = 'x';
    header.id = 1;
    header.senderEpoch = 42;
    header.receiver = 7;
    header.correlation = 1;
    auto valid = [&] { return detail::ValidFrame(header, sizeof(header), 100); };
    Check(!valid());
    header.receiverEpoch = 4;
    Check(valid());
    header.correlation = 0;
    Check(!valid());
    header.correlation = 1;
    header.target[0] = 'y';
    Check(!valid());
    header.receiver = 0;
    Check(!valid());
    header.receiverEpoch = 0;
    Check(valid());
    header.reserved = 1;
    Check(!valid());
    header.reserved = 0;
    header.id = 0;
    Check(!valid());
    header.id = 1;
    header.senderEpoch = 0;
    Check(!valid());
}

static std::any Chain(CoroutineContext& context, int depth) {
    if (depth == 0) {
        context.Self().Send(23);
        context.Await(WaitSpec::Message({24}));
    } else {
        auto id = context.Spawn([depth](CoroutineContext& c) { return Chain(c, depth - 1); });
        context.Await(WaitSpec::Child(id));
    }
    context.ThrowIfCancelled();
    return {};
}

static void DeepCancel() {
    ActorSystem::Config config;
    config.fiberStackSize = 65536;
    config.maxFibers = 400;
    ActorSystem::Start(config);
    TestJob([](CoroutineContext& context) -> std::any {
        auto child = context.Spawn([](CoroutineContext& c) { return Chain(c, 382); });
        context.Await(WaitSpec::Message({23}));
        Check(context.Cancel(child));
        Check(context.Await(WaitSpec::Child(child)).reason == WakeReason::Cancelled);
        return {};
    });
}

static void CreateFile(const std::string& path, std::string_view contents) {
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0600);
    Check(fd >= 0);
    auto count = ::write(fd, contents.data(), contents.size());
    Check(::close(fd) == 0);
    Check(count == static_cast<ssize_t>(contents.size()));
}

static void VerifyFile(const std::string& path, std::string_view expected) {
    std::ifstream input(path);
    Check(input.is_open());
    std::string value;
    input >> value;
    Check(value == expected);
    Check(::unlink(path.c_str()) == 0);
}

static void FileConflict(const ActorSystem::Config& config, const std::string& path) {
    CreateFile(path, "preserved");
    Expect(ArIpcError, [&] { ActorSystem::Start(config); });
    VerifyFile(path, "preserved");
}

static void StaleSocket(const ActorSystem::Config& config, const std::string& path) {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    Check(path.size() < sizeof(address.sun_path));
    std::memcpy(address.sun_path, path.c_str(), path.size() + 1);
    int fd = ::socket(AF_UNIX, SOCK_DGRAM, 0);
    Check(fd >= 0);
    Check(::bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
    Expect(ArNameInUse, [&] { ActorSystem::Start(config); });
    Check(::access(path.c_str(), F_OK) == 0);
    Check(::close(fd) == 0);
    ActorSystem::Start(config);
    ActorSystem::Stop();
    Check(::access(path.c_str(), F_OK) != 0);
}

static void ExistingFile() {
    ActorSystem::Config config;
    config.enableIpc = true;
    config.name = "occupied" + std::to_string(::getpid());
    auto base = "/tmp/actor17-" + std::to_string(::geteuid()) + "/" + config.name;
    auto socket = base + ".sock";
    auto lock = base + ".lock";
    ActorSystem::Start(config);
    ActorSystem::Stop();
    FileConflict(config, socket);
    FileConflict(config, lock);
    Check(::symlink(socket.c_str(), lock.c_str()) == 0);
    Expect(ArIpcError, [&] { ActorSystem::Start(config); });
    Check(::unlink(lock.c_str()) == 0);
    CreateFile(lock, "");
    StaleSocket(config, socket);
    VerifyFile(lock, "");
    ActorSystem::Start(config);
    for (const auto& path : {socket, lock}) {
        auto replacement = path + ".new";
        CreateFile(replacement, "new");
        Check(::rename(replacement.c_str(), path.c_str()) == 0);
    }
    ActorSystem::Stop();
    VerifyFile(socket, "new");
    VerifyFile(lock, "new");
}

struct Value {
    int number{};
    const Value* operator&() const {
        static const Value fallback{-1};
        return std::addressof(fallback);
    }

    Value* operator&() {
        static Value fallback{-1};
        return std::addressof(fallback);
    }
};

class EchoValue final : public Actor {
    void OnMessage(MessagePtr message) override {
        Value input{};
        Check(message->Read(input));
        message->Reply(6, input);
    }
};

static void RealAddress() {
    auto& system = ActorSystem::Start();
    system.Spawn<EchoValue>({"echo"});
    TestJob([&system](CoroutineContext& context) -> std::any {
        auto id = system.Send({"", "echo"}, 5, Value{99});
        auto reply = context.Await(WaitSpec::Message({6, id})).As<MessagePtr>();
        Value data{};
        Check(reply->Read(data) && data.number == 99);
        context.Self().Send(7, Value{42});
        auto message = context.Await(WaitSpec::Message({7})).As<MessagePtr>();
        Check(message->Read(data) && data.number == 42);
        return {};
    });
}

struct CopyFailure {
    explicit CopyFailure(std::shared_ptr<int> attempts) : attempts(std::move(attempts)) {}

    CopyFailure(CopyFailure&&) noexcept = default;

    CopyFailure(const CopyFailure& other) {
        ++*other.attempts;
        throw std::domain_error("copy failed");
    }
    std::shared_ptr<int> attempts{};
};

static void BranchIsolation() {
    ActorSystem::Start();
    TestJob([](CoroutineContext& context) -> std::any {
        auto attempts = std::make_shared<int>(0);
        auto child = context.Spawn([attempts](CoroutineContext& nested) {
            nested.Self().Send(21);
            return CopyFailure(attempts);
        });
        context.Await(WaitSpec::Message({21}));
        auto ready = WaitSpec::Timer(Clock::now());
        auto first = context.Await(WaitSpec::Any({ready, WaitSpec::Child(child)}));
        Check(first.reason == WakeReason::Timeout && *attempts == 0);
        auto both = context.Await(WaitSpec::AllSettled({WaitSpec::Child(child), ready}));
        Check(both.reason == WakeReason::Settled && *attempts == 1);
        Check(both.children[0].reason == WakeReason::Error);
        Throws<std::domain_error>([&] { both.children[0].RethrowIfError(); });
        Check(both.children[1].reason == WakeReason::Timeout);
        return {};
    });
}

static WaitSpec NestedWait(size_t depth) {
    auto wait = WaitSpec::Message({25});
    for (size_t level = 1; level < depth; ++level) {
        std::vector<WaitSpec> parts;
        parts.push_back(std::move(wait));
        wait = WaitSpec::All(std::move(parts));
    }
    return wait;
}

static void DepthBoundary() {
    ActorSystem::Config config;
    config.fiberStackSize = 65536;
    ActorSystem::Start(config);
    TestJob([](CoroutineContext& context) -> std::any {
        Throws<std::length_error>([] { NestedWait(WaitSpec::maxDepth + 1); });
        auto wait = NestedWait(WaitSpec::maxDepth);
        context.Self().Send(25);
        auto result = context.Await(wait);
        auto* cursor = &result;
        for (size_t i = 1; i < WaitSpec::maxDepth; ++i) {
            cursor = &cursor->children.at(0);
        }
        Check(cursor->reason == WakeReason::Message);
        auto copy = std::move(wait);
        Check(copy.Kind() == WaitKind::All);
        Throws<std::invalid_argument>([&] { context.Await(std::move(wait)); });
        return {};
    });
}

int main(int argc, char** argv) {
    struct Case {
        const char* name{};
        void (*test)(){};
    };
    Case cases[] = {
        {"pending", PendingCall}, {"names", AutomaticNames}, {"catch", HandlerIsolation},
        {"frame", Frames},        {"file", ExistingFile},    {"deep", DeepCancel},
        {"depth", DepthBoundary}, {"address", RealAddress},  {"branches", BranchIsolation}};
    int result = 0;
    for (auto& entry : cases) {
        if (argc > 1 && std::string(argv[1]) != entry.name) {
            continue;
        }
        std::cout << entry.name << std::endl;
        result |= Run(entry.test);
    }
    return result;
}
