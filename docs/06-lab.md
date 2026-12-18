# 06　动手实验 · 用一个 worker 接通同步调用和异步设备

[← 场景视图](05-scenarios.md) · [总览](README.md)

这是一段独立的教学程序，使用仓库已有的公开 API。实验只在本地运行，模拟设备不需要真实硬件。目标是让外部 C 接口得到温度读数，同时避免阻塞唯一的 worker。

## 1. 先预测三种结果

```mermaid
sequenceDiagram
    participant X as 外部线程
    participant G as Gateway
    participant S as Sensor
    X->>G: ArCall 请求温度，等待上限 2 秒
    G->>S: 发送采样请求，记住编号
    G->>G: Await 回复或 100 ms 定时器
    alt 设备响应
        S-->>G: SampleReady，关联采样编号
        G-->>X: TemperatureReady，附带温度
    else 设备沉默
        G->>G: 定时器唤醒协程
        G-->>X: SensorTimeout，空负载
    end
```

前两次调用都留出 2 秒等待网关结果。第三次把外部等待时间设为 0，观察同一条路径如何返回 `ArTimeout`。前两次返回的 `ArOk` 只表示 C 调用成功拿到了回复，业务含义由回复类型决定。

## 2. 编译一个完整程序

先在仓库根目录按[总览](README.md)建立 `build-docs`。将下面整个代码块保存为 `build-docs/gateway.cpp`。该路径在构建目录中，不参与运行库自身的编译。

```cpp
#include "actor_runtime/actor_system.h"
#include "actor_runtime/coroutine_context.h"
#include <chrono>
#include <cstdint>
#include <iostream>
#include <stdexcept>

using namespace actor_runtime;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

enum : TypeId {
    ReadTemperature = 300,
    TemperatureReady = 301,
    SensorTimeout = 302,
    SampleRequest = 303,
    SampleReady = 304
};

struct SampleOptions {
    uint32_t respond;
};

struct Temperature {
    int32_t milliCelsius;
    uint32_t sampleSequence;
};

class Sensor final : public Actor {
    void OnMessage(MessagePtr message) override {
        SampleOptions options{};
        if (message->Type() != SampleRequest || !message->Read(options))
            return;
        if (options.respond && message->CanReply())
            message->Reply(SampleReady, Temperature{23500, ++sequence});
    }

    uint32_t sequence = 0;
};

class Gateway final : public Actor {
public:
    explicit Gateway(ActorRef sensor) : sensor(sensor) {}

private:
    void OnMessage(MessagePtr request) override {
        SampleOptions options{};
        if (request->Type() != ReadTemperature || !request->CanReply())
            return;
        if (!request->Read(options))
            return;
        Start([this, request, options](CoroutineContext& context) -> std::any {
            auto queryId = sensor.Send(SampleRequest, options);
            auto result = context.Await(WaitSpec::Any({
                WaitSpec::Message({SampleReady, queryId}),
                WaitSpec::Timer(Clock::now() + 100ms)
            }));
            context.ThrowIfCancelled();
            result.RethrowIfError();
            if (result.reason == WakeReason::Timeout) {
                request->Reply(SensorTimeout);
                return {};
            }
            Temperature reading{};
            auto sample = result.As<MessagePtr>();
            if (!sample->Read(reading))
                throw std::runtime_error("Invalid sample size");
            request->Reply(TemperatureReady, reading);
            return {};
        });
    }

    ActorRef sensor;
};

static void ReadOnce(uint32_t respond, uint32_t timeoutMs) {
    SampleOptions options{respond};
    Temperature reading{};
    auto response = ArMakeResponse(&reading, sizeof(reading));
    ArRequest request{ReadTemperature, &options, sizeof(options)};
    auto status = ArCall({nullptr, "gateway"}, request, &response, timeoutMs);
    if (status != ArOk) {
        std::cout << "ArCall " << ArStrError(status) << '\n';
        return;
    }
    if (response.typeId == SensorTimeout && response.size == 0) {
        std::cout << "ArOk SensorTimeout\n";
        return;
    }
    if (response.typeId != TemperatureReady || response.size != sizeof(reading))
        throw std::runtime_error("Unexpected response");
    std::cout << "ArOk " << reading.milliCelsius << " mC, sample "
              << reading.sampleSequence << '\n';
}

int main() {
    try {
        ActorSystem::Config config;
        config.workerCount = 1;
        auto& system = ActorSystem::Start(config);
        auto sensor = system.Spawn<Sensor>({"sensor"});
        system.Spawn<Gateway>({"gateway"}, sensor);
        ReadOnce(1, 2000);
        ReadOnce(0, 2000);
        ReadOnce(0, 0);
        ActorSystem::Stop();
    } catch (const std::exception& error) {
        ActorSystem::Stop();
        std::cerr << error.what() << '\n';
        return 1;
    }
}
```

使用与构建运行库相同的 C++ 工具链。下列命令对应默认单配置构建，库文件位于 `build-docs`。

```sh
c++ -std=c++17 -Wall -Wextra -Wpedantic -Iinclude build-docs/gateway.cpp \
    build-docs/libactor_runtime.a -pthread -o build-docs/gateway
./build-docs/gateway
```

在调度没有被断点或长时间阻塞打断时，预期输出如下。

```text
ArOk 23500 mC, sample 1
ArOk SensorTimeout
ArCall Timeout
```

## 3. 逐行解释

| 哪次调用 | 内部发生了什么 | 外部能知道什么 |
|---|---|---|
| `ReadOnce(1, 2000)` | Sensor 回复 23500 毫摄氏度。Gateway 恢复，再回复原请求。 | 得到第 1 次样本，温度 23.5 °C。 |
| `ReadOnce(0, 2000)` | Sensor 有意忽略采样。约 100 ms 后 Gateway 发送一条空负载的 `SensorTimeout`。 | 网关明确报告采样超时。`ArCall` 本身返回 `ArOk`。 |
| `ReadOnce(0, 0)` | 外部截止时间已到。请求仍可能入队，随后程序开始停机。 | `ArTimeout` 只说明调用者没在期限内拿到回复，无法据此判断设备是否处理过请求。 |

重点看 `Start([this, request, options] ...)`。回调返回后，原来的形参变量已离开作用域。按值捕获使协程继续拥有原请求和采样选项。`this` 指向所属 Actor，运行库会在释放业务实例前处理这个 Actor 的协程。不要由此推断任意外部对象都能按引用捕获。

再看 `Gateway::OnMessage` 的类型过滤。`SampleReady` 抵达时，运行库先更新协程等待树，再把同一条消息送进回调。回调只接受 `ReadTemperature`，因此不会把设备回复当作新请求处理。真正的响应数据由恢复后的协程读取。

本例只为受控输入定义了成功和采样超时两种响应。长度错误的请求会被忽略，若读到异常样本则让协程报错。产品代码可以定义额外的错误响应，结合 `OnCoroutineError` 记录异常，避免让调用方只看到超时。

## 4. 四个小改动，验证自己的理解

每次只改一处，重新编译并运行。做完一项后恢复原代码，便于比较。

| 改动 | 预测 | 原因 |
|---|---|---|
| 将 `workerCount` 从 1 改为 2 | 三行结果通常相同 | 两个 Actor 可以分属两条线程，消息和等待语义保持一致。 |
| 将 `{SampleReady, queryId}` 改为 `{SampleReady, 0}`，并删除发送语句开头的 `auto queryId =` | 第一行也变成 `ArOk SensorTimeout` | 关联编号 0 精确匹配未关联消息，设备真正的回复关联的是非零请求编号。 |
| 将 `ArMakeResponse` 的容量参数换成 `1` | 第一行变成 `ArCall Insufficient capacity` | `ArBufferTooSmall` 时所需长度写入 `response.size`，原输出缓冲区未被部分覆盖。第二次是空响应，仍可成功。 |
| 把第二次调用改为 `ReadOnce(0, 10)` | 第二行变成 `ArCall Timeout` | 外部期限早于网关的采样期限。程序若继续运行，迟到的回复会被丢弃。 |

若要从实验走向真实设备，下一步是把协议定义放进 C 和 C++ 共用的头文件，为采样失败和设备离线增加响应类型。跨进程时把 `sensor` 句柄替换成逻辑地址，通过 `ActorSystem::Send` 发送，设备端继续调用原消息的 `Reply`。两端如何配置及验证见[物理视图](04-physical.md)。

[← 场景视图](05-scenarios.md) · [返回总览](README.md) · [下一篇　DFX 日志 →](07-dfx.md)
