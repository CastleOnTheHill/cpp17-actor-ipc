#include "../src/frame.h"
#include "check.h"
#include "protocol.h"
#include <spawn.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
extern char** environ;

static ActorSystem::Config IpcConfig(std::string name) {
    ActorSystem::Config config;
    config.name = std::move(name);
    config.enableIpc = true;
    return config;
}

static ArStatus Call(ArAddress target, TypeId type) {
    ArResponse response{};
    return ArCall(target, {type, nullptr, 0}, &response, 2000);
}

class Service final : public Actor {
public:
    Service(std::string other, std::atomic<bool>& quit) : other(std::move(other)), quit(quit) {}

private:
    void ForwardRequest(MessagePtr message) {
        Start([this, message](CoroutineContext& context) -> std::any {
            auto id = ActorSystem::Instance().Send({other, "echo"}, Echo, Sample{88, 0});
            auto result = context.Await(WaitSpec::Any(
                {WaitSpec::Message({Response, id}), WaitSpec::Timer(Clock::now() + 1s)}));
            auto answer = result.As<MessagePtr>();
            Check(answer->IsRemote() && answer->SenderSystem() == other);
            Check(answer->Sender() == 0 && answer->Id());
            Sample sample{};
            Check(answer->Read(sample) && sample.value == 89);
            message->Reply(Response);
            return {};
        });
    }

    void EchoRequest(MessagePtr message) {
        Sample sample{};
        Check(message->Read(sample));
        ++sample.value;
        if (!sample.delay) {
            message->Reply(Response, sample);
            return;
        }
        Start([message, sample](CoroutineContext& context) -> std::any {
            context.Await(WaitSpec::Timer(Clock::now() + std::chrono::milliseconds(sample.delay)));
            context.ThrowIfCancelled();
            message->Reply(Response, sample);
            return {};
        });
    }

    void OnMessage(MessagePtr message) override {
        switch (message->Type()) {
        case Echo:
            EchoRequest(message);
            break;
        case Forward:
            ForwardRequest(message);
            break;
        case Large: {
            Block block{};
            Check(message->Read(block));
            message->Reply(Response, block);
            break;
        }
        case Quit:
            message->Reply(Response);
            quit = true;
            break;
        case Empty:
            message->Reply(Response);
            break;
        case Report:
            message->Reply(Response, Number{received});
            break;
        case Ignore:
            ++received;
            break;
        default:
            break;
        }
    }
    std::string other{};
    std::atomic<bool>& quit;
    int received = 0;
};

static void Child(const std::string& name, const std::string& other) {
    std::atomic<bool> quit{false};
    Expect(ArNameInUse, [&] { ActorSystem::Start(IpcConfig(other)); });
    auto& restarted = ActorSystem::Start(IpcConfig(name));
    restarted.Spawn<Service>({"echo"}, other, quit);
    Until([&] { return quit.load(); });
    Check(!restarted.Stats().callbackErrors);
    ActorSystem::Stop();
}

static void LargeRequest(ArAddress target) {
    Block data{};
    data.bytes[0] = 44;
    data.bytes[sizeof(data) - 1] = 97;
    Block reply{};
    auto response = ArMakeResponse(&reply, sizeof(reply));
    Check(ArCall(target, {Large, &data, sizeof(data)}, &response, 2000) == ArOk);
    Check(!std::memcmp(&data, &reply, sizeof(data)));
}

static void Parallel(ArAddress target) {
    std::vector<std::future<void>> calls;
    for (int i = 0; i < 6; ++i) {
        calls.push_back(std::async(std::launch::async, [target, i] {
            Sample input{i, static_cast<uint32_t>(25 - i * 4)}, output{};
            auto response = ArMakeResponse(&output, sizeof(output));
            Check(ArCall(target, {Echo, &input, sizeof(input)}, &response, 2000) == ArOk);
            Check(output.value == i + 1);
        }));
    }
    for (auto& call : calls) {
        call.get();
    }
}

static void ValidateHeader() {
    detail::Header header{};
    header.magic = detail::signature;
    header.senderEpoch = 1;
    header.id = 1;
    auto valid = [&] { return detail::ValidFrame(header, sizeof(header), 4096); };
    Check(!valid());
    header.source[0] = 'x';
    Check(!valid());
    header.target[0] = 'y';
    Check(valid());
    header.source[47] = 'z';
    Check(!valid());
    header.source[47] = 0;
    header.target[47] = 'z';
    Check(!valid());
    header.target[47] = 0;
    header.size = 1;
    Check(!valid());
    header.size = 4097;
    Check(!valid());
}

static void InvalidFrames(const std::string& name) {
    int fd = ::socket(AF_UNIX, SOCK_DGRAM, 0);
    Check(fd >= 0);
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    auto path = "/tmp/actor17-" + std::to_string(::geteuid()) + "/" + name + ".sock";
    std::memcpy(address.sun_path, path.c_str(), path.size() + 1);
    uint8_t bytes[5000]{};
    for (auto length : {1, 200, 5000}) {
        auto count =
            ::sendto(fd, bytes, length, 0, reinterpret_cast<sockaddr*>(&address), sizeof(address));
        Check(count == length || errno == EMSGSIZE);
    }
    detail::Header header{};
    header.magic = detail::signature;
    header.senderEpoch = 1;
    header.id = 1;
    header.source[0] = 'x';
    header.target[0] = 'y';
    Check(::sendto(fd, &header, sizeof(header), 0, reinterpret_cast<sockaddr*>(&address),
                   sizeof(address)) == sizeof(header));
    Check(::close(fd) == 0);
    Until([] { return ActorSystem::Instance().Stats().droppedMessages >= 3; });
}

static void Client(ArAddress target) {
    Check(VerifyC(target) == 0);
    Number value{};
    auto response = ArMakeResponse(&value, sizeof(value));
    Check(ArCall(target, {Report, nullptr, 0}, &response, 2000) == ArOk);
    Check(value.value == 1);
    Check(Call(target, Forward) == ArOk);
    LargeRequest(target);
    Parallel(target);
}

static void Parent(char* path) {
    auto name = "main" + std::to_string(::getpid());
    auto other = "peer" + std::to_string(::getpid());
    std::atomic<bool> quit{false};
    auto& system = ActorSystem::Start(IpcConfig(name));
    system.Spawn<Service>({"echo"}, other, quit);
    ArAddress target{other.c_str(), "echo"};
    Check(ArSend(target, Empty, nullptr, 0, nullptr) == ArSystemNotFound);
    pid_t child{};
    char* args[] = {path, other.data(), name.data(), nullptr};
    Check(::posix_spawn(&child, path, nullptr, nullptr, args, environ) == 0);
    Until([&] { return Call(target, Empty) == ArOk; });
    Client(target);
    Client({nullptr, "echo"});
    ValidateHeader();
    InvalidFrames(name);
    Check(ArSend({"bad/name", "echo"}, Empty, nullptr, 0, nullptr) == ArSystemNotFound);
    Check(Call(target, Quit) == ArOk);
    int status{};
    Check(::waitpid(child, &status, 0) == child);
    Check(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    Check(!system.Stats().callbackErrors);
    ActorSystem::Stop();
}

int main(int argc, char** argv) {
    return Run([&] {
        if (argc == 3) {
            Child(argv[1], argv[2]);
        } else {
            Parent(argv[0]);
        }
    });
}
