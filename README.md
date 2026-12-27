# C++17 Actor IPC

单机多进程 Actor 运行时。运行库只依赖 C++17、POSIX 线程、Unix 域数据报和有栈协程 `ucontext`。目标平台为 Linux/glibc，同时支持 macOS arm64 开发。旧工程可以单独保留。

## 架构与源码导读

[4+1 架构视图](docs/README.md) 从一条消息的生命周期讲起，串联对象所有权、源码模块、线程调度和设备部署。可以先跟着[订单与跨进程场景](docs/05-scenarios.md)读现有测试，或用[单 worker 实验](docs/06-lab.md)亲手验证协程等待和超时。

## 快速验证

在本目录使用 CMake 3.16 及以上版本，安装支持 C++17 的 GCC 或 Clang。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
ctest --test-dir build --output-on-failure
./build/order_fulfillment
./build/ipc
```

`ipc` 自动启动另一个进程，两个进程各自创建名为 echo 的 Actor，测试双向请求、4096 字节消息和多线程同步调用。运行完成会关闭子进程。业务示例 [order_fulfillment.cpp](examples/order_fulfillment.cpp) 则在一个进程内使用 1 个和 4 个 worker 各跑四种订单结果。

## 最小示例

将本目录作为 CMake 子目录引入，链接目标 `actor_runtime`。由 C++ 主程序启动系统和注册 Actor，C 模块只需包含 [actor_runtime_c.h](include/actor_runtime/actor_runtime_c.h)。最终链接使用 C++ 链接器。

```cpp
#include "actor_runtime/actor_system.h"

using namespace actor_runtime;
using namespace std::chrono_literals;

struct Reading {
    int32_t value;
};

class Sensor final : public Actor {
    void OnMessage(MessagePtr request) override {
        Reading reading{};
        if (request->Type() == 10 && request->Read(reading)) {
            request->Reply(11, reading);
        }
    }
};

int main() {
    ActorSystem::Config config;
    config.name = "device";
    config.enableIpc = true;
    auto& system = ActorSystem::Start(config);
    auto sensor = system.Spawn<Sensor>({"sensor", 60s});
    system.SetIdleTimeout(sensor, 30s);

    Reading request{42}, result{};
    ArRequest query{10, &request, sizeof(request)};
    auto reply = ArMakeResponse(&result, sizeof(result));
    auto status = ArCall({"device", "sensor"}, query, &reply, 1000);
    ActorSystem::Stop();
    return status == ArOk && reply.typeId == 11 && reply.size == sizeof(result)
           && result.value == 42 ? 0 : 1;
}
```

跨进程调用时，两边各启用 IPC，系统名需不同。请求方使用 `{"device","sensor"}`，目标进程必须在调用期间运行。C 端的实际调用见 [client.c](tests/client.c) 和 [protocol.h](tests/protocol.h)。

## 对外约定

| 需求 | 入口与行为 |
|---|---|
| 单例 | `ActorSystem::Start` 重复启动抛出逻辑错误，`Stop` 可重复调用。运行时工作线程及阻塞调用线程不得调用这两个函数；系统停机期间，正在停机清理/析构的同线程及运行时线程重入 `Stop` 会安全返回，重入 `Start` 仍抛出逻辑错误。 |
| 本地实例 | `Spawn<T>` 或 `RegisterActor` 返回本地实例句柄。旧句柄在销毁后失效，重启和同名重建也不会复用它。 |
| 逻辑地址 | `system.Send({systemName, actorName}, type, payload)` 按名寻址。系统名为空时发往本地。系统中的 Actor 名称唯一，省略时自动分配并跳过已占用的名称。 |
| 名称规则 | 使用 1 至 47 个英文字母、数字、下划线、连字符或点。启用 IPC 后系统名必填。 |
| 消息 | `Send` 允许无负载或一个 C 结构体。框架在返回前复制数据。接收者先检查 `Type()`，再用 `Read(out)` 校验长度并复制。 |
| 回复 | `message->Reply(type, value)` 自动使用原请求的编号、源实例和系统世代。跨进程的 `Sender()` 为 0。外部 C++ 线程直接发送时没有可回复的 Actor，需要同步结果可用 `ArCall`。 |
| 生命周期 | `OnStart`、`OnMessage`、协程及 `OnStop` 在固定 worker 上串行执行。停止请求立即拒收新消息，丢弃尚未分发的消息，协作取消协程，完成 `OnStop` 后释放名称。 |
| 空闲回收 | 从注册、上次入队或上次配置时起计算。0 表示禁用。存在未分发消息或活跃协程时延迟回收。停止可调用 `StopSelf` 或 `StopActor`。 |
| 观察和错误 | `Stats()` 提供活跃栈数、协程数、切栈数、在途调用数、丢弃和回调异常计数。回调异常交给 `OnCoroutineError`，编号 0 表示普通回调。 |

C++ 消息发送失败会抛出 `RuntimeError`，可用 `Status()` 获取与 C 接口一致的错误码。程序错误还可能产生标准异常。回调和协程应当及时返回或让出执行权。永久阻塞会拖住该 worker 和停止过程。

## DFX 日志

包含 [log.h](include/actor_runtime/log.h) 后可设置日志级别和输出回调。级别从低到高为 `Debug`、`Info`、`Warn`、`Error`、`Fatal`，默认阈值 `Warn`。默认输出使用 `std::cout`，格式为 `[LEVEL] message`；通过 `Log::SetHandler` 注册非空回调后所有日志改由回调接收，不再写入 `std::cout`，传入空回调可恢复默认输出。所有运行库日志都经 `Log::Write` 统一输出，回调异常不会影响运行库。

```cpp
#include "actor_runtime/log.h"

actor_runtime::Log::SetLevel(actor_runtime::LogLevel::Info);
actor_runtime::Log::SetHandler([](actor_runtime::LogLevel level, std::string_view message) {
    // 接入已有日志系统；回调可能在任意线程执行。
    MyLogger.Write(actor_runtime::Log::LevelName(level), message);
});
```

日志点、级别设计和排障方法见 [DFX 日志](docs/07-dfx.md)。

## C 接口

**迁移提示**　原来有 8 个参数的 `ArCall` 现改为 `ArCall(target, request, &response, timeoutMs)`。请按新头文件修改调用点，并重新编译和链接所有调用模块。旧版目标文件与新接口的 ABI 不兼容。`ArSend` 的签名和进程间消息格式保持不变。

```c
ArRequest request = {Echo, &input, sizeof(input)};
ArResponse response = ArMakeResponse(&output, sizeof(output));
ArStatus status = ArCall(address, request, &response, 2000);
```

每个系统留出编号 1 作为统一匿名发送端，以原始请求编号区分各线程的在途调用。该端点由运行时直接分发回复，无需单独线程、用户 Actor 注册或协程栈。

- `ArSend` 异步发送。消息编号输出可传 NULL。成功表示已入本地队列或交给本机 IPC，远端接收及业务处理没有确认。
- `ArCall` 只阻塞外部调用线程。超时时间单位为毫秒，0 表示不等待。工作线程调用返回 `ArWouldDeadlock`。系统停止时等待者收到 `ArSystemStopping`。超时后仍可能发生远端业务操作，迟到回复会丢弃。
- 本地 `ArCall` 绑定投递时的 Actor 实例。若它在截止时间前退出且没有回复，调用返回 `ArActorStopped`，同名重建的实例不会接管旧请求。退出前已收到的有效回复仍然有效。此规则不提供远程退出通知。
- `ArRequest` 的 `typeId`、`data`、`size` 指定请求。仅当长度为 0 时允许数据指针为 NULL。请求和响应描述符仅在调用端使用，不进入 IPC 帧。
- `ArResponse*` 必填。通过 `ArMakeResponse(data, capacity)` 指定输出缓冲区。空响应可使用 `ArMakeResponse(NULL, 0)`。返回 `ArOk` 或 `ArBufferTooSmall` 时读取 `typeId` 和 `size`。容量不足会返回所需字节数，保留原容量和缓冲区内容。再次调用会发出新请求。
- 未知远端系统在发送阶段可报错。远端目标不存在、队列已满、协议不匹配等接收侧错误会计入对方的丢弃统计，同步调用方可能超时。业务需要自行决定重试和去重。

## 消息格式和资源

负载为原始字节，双方共享 C 头文件、ABI、字节序、字段宽度和布局。应初始化所有传输字节并避免未定义的填充内容。禁止嵌套指针、句柄、引用和动态容器。C++ 会检查类类型、标准布局和可平凡复制，无法递归识别结构体中的指针，也无法从长度判断业务类型。C 调用方负责传入合法内存范围。

Unix 域数据报使用当前有效用户的私有目录 `/tmp/actor17-<uid>`。绑定前锁定同名系统，保留已有的普通文件和活跃套接字。只有在连接被拒绝且路径仍指向原套接字时，才会清理残留套接字。停止时核对设备号和 inode，避免误删替换后的文件。接收时校验帧标识、长度、系统世代、请求编号、地址与发送路径。适用于同一设备、同一用户下的可信进程。没有跨主机传输、持久化或交付重试。实际数据报上限还受操作系统缓冲区限制。

| Config 字段 | 默认值 | 含义 |
|---|---:|---|
| workerCount | 2 | 工作线程数，至少 1 |
| fiberStackSize | 256 KiB | 单栈映射按页取整，两端另有保护页。允许 64 KiB 至 1 GiB |
| maxMessageSize | 4096 | 单条负载字节数，可配置 1 至 65536 |
| maxMailboxSize | 256 | 每个 Actor 待分发消息数 |
| maxActors | 1024 | 本地业务 Actor 数量 |
| maxFibers | 256 | 同时存在的协程数 |
| maxPendingCalls | 128 | 同时在途的 C 同步调用数 |
| cachedBuffersPerSize | 4 | 每个尺寸档的空闲缓冲区缓存量，设 0 禁用缓存 |
| blockingThreadCount | 2 | 阻塞调用线程数，至少 1 |
| maxBlockingQueue | 256 | 阻塞调用待执行队列容量，至少 1 |
| watchdogInterval | 5000 | 进程内 Actor 调度看门狗周期（毫秒）；0 禁用，负值或时间计算溢出非法 |

缓存按 64 字节至 64 KiB 的 2 次幂分档，按需分配。进程仍会使用堆分配。默认 256 个协程同时存在时，用户栈映射合计约 64 MiB，另需保护页、系统线程、邮箱及业务内存。嵌入式设备应根据实测栈深和并发调整配置。

## 协程语义

- `Actor::Start` 运行根协程。通过 `CoroutineContext::Spawn` 启动的子协程默认随父取消，也可显式选择 `DetachedFromParent`。不要让跨协程捕获的引用超过被引用对象的生存期。
- `Await` 挂起当前协程，同一个 Actor 可以处理其他消息。消息按类型与关联编号广播给已经注册的匹配等待者，之后仍交给 `OnMessage`。没有历史消息回放。
- 同一线程上的协程共享 C++ 异常处理状态。在 `catch` 或异常展开期间，`Await` 可以返回已就绪的结果，若需要挂起则抛出 `std::logic_error`。把需要挂起的操作移到异常处理块之外。
- `Any` 按输入顺序选出本次检查中首个就绪的分支，返回直接分支索引，跳过后续分支的结果复制，不自动取消其他子协程。`All` 等全部完成再按输入顺序聚合结果，错误优先于取消。`AllSettled` 保留所有分支结果。复制子协程返回值时抛出的异常记录在对应分支中，可通过 `RethrowIfError()` 重新抛出。
- 等待树可以混合消息、子协程和单调时钟定时器。为控制小栈的递归开销，`WaitSpec::maxDepth` 为 32，叶节点算 1 层，构造超限时抛出 `std::length_error`。这个上限只限制等待表达式的嵌套层数。升级时请重新编译并链接使用 `WaitSpec` 的 C++ 模块，其对象布局已变化。
- `Cancel` 迭代地向关联子协程传递取消请求，返回时清理可能仍在进行。需要确认清理完成时，使用 `Await(WaitSpec::Child(id))` 等待该子协程退出。被取消的协程可调用 `ThrowIfCancelled` 展开栈。子协程完成记录保留至父协程退出，以支持重复等待。长生命周期循环应避免无限创建子任务。
- `std::any` 只出现在协程内部返回值和等待结果中。消息负载始终采用 C 结构体。

## 阻塞调用

在协程中调用 `CoroutineContext::RunBlocking(callable)` 会把外部阻塞函数交给当前系统独立的阻塞线程池执行，当前协程挂起并让出 worker，其他 Actor 仍可在该 worker 上处理消息。支持按值返回（含仅可移动类型）、`void` 和原异常回传；异常在调用协程中按原类型重新抛出。引用返回（`T&`、`const T&`、`T&&`）会在编译期被 `static_assert` 拒绝，避免返回内部 callable 副本成员的悬垂引用。每个 Engine 都有自己的阻塞线程池，`Config::blockingThreadCount` 和 `Config::maxBlockingQueue` 分别控制线程数与待执行队列容量，两者都必须至少为 1。

```cpp
auto file = std::make_shared<File>(path);
auto bytes = context.RunBlocking([file] { return file->ReadAll(); });
```

- 必须从所属协程调用，且与 `Await` 一样不能在 `catch` 或异常展开期间挂起；此情况下抛出 `std::logic_error` 且不提交任务。
- 外部函数在阻塞线程池线程运行，不持有运行库锁，也不得访问当前协程栈、`CoroutineContext` 或依赖 worker 的线程局部状态；正常运行期间在其中调用 `ActorSystem::Start` 或 `ActorSystem::Stop` 会抛出 `std::logic_error`，系统停机期间运行时线程或停机清理/析构回调重入 `Stop` 会安全返回，重入 `Start` 仍抛出 `std::logic_error`。不要在阻塞函数中同步等待依赖该调用结果的 Actor 业务。
- 外部函数捕获的对象必须在调用返回前保持有效。协程取消或 Actor 关闭会及时结束等待并抛出 `OperationCancelled`，但已经在执行的外部调用不会被强行中断；若需要让迟到结果安全返回，应按值捕获 `shared_ptr` 等共享所有权对象，或由调用方保证对象存活到外部调用结束。
- 队列已满时 `RunBlocking` 立即抛出 `RuntimeError(ArLimitReached)`，不会阻塞调度线程；停机期间提交抛出 `RuntimeError(ArSystemStopping)`。
- 协程取消或 Actor 关闭会跳过尚未执行的待执行任务，并丢弃在途调用的迟到结果；被取消的排队任务在池线程取出或停机清理前仍占用队列名额。系统停机先拒绝新任务并取消待执行任务，再等待在途外部调用返回并回收线程；不强杀也不遗留分离线程，因此永久阻塞的外部调用会拖住 `ActorSystem::Stop`，调用方应自行保证外部调用最终返回或设置超时。

## Actor 调度看门狗

`Config::watchdogInterval` 启用进程内看门狗（默认 5000 毫秒，0 禁用），用于探测本 ActorSystem 内已注册业务 Actor 能否被调度并及时应答，不代表业务健康检查。每次启动由独立 Engine 拥有一个专职可靠性 Actor 和独立调度资源，由 Engine 在 `running` 发布前内部引导启动并等待就绪，不进入公开注册表或命名空间，无法被业务或 IPC 寻址。可靠性 Actor 通过真实 Actor 生命周期与 `steady_clock` 定时事件决定发探测、处理回应和判首次超时；不使用后台扫描线程、`IsAlive` 或业务 Worker 定时器，也不计入业务 Actor、Worker、协程限额和既有 `Stats()`。

探针和应答使用每目标有界的 Engine 内部任务及有界事件队列，与业务邮箱分离；队列满时丢弃内部事件并计入内部计数。响应时间戳和事件入队在事件队列锁内线性化，调度器在同一锁内切出当前批次并判定是否到期，先按实际应答时间处理批内响应再结算旧轮、发新轮；因此截止前已入队响应不会被跨截止批次误判，迟到响应不能消除超时，积压流量不会饿死到期判定。调度延迟不补发风暴，新一轮不会覆盖旧截止。目标从当前 `instances` 读取有效业务 Actor（包含启动回调阻塞或新增实例，排除可靠性 Actor、匿名端点以及已停止或关闭者），锁外不保留裸 `Cell` 指针；目标退出、同名重建或跨轮、重复、跨系统回应不会错误命中新实例。业务 Worker 必须选中目标 `Cell` 并在其执行上下文由框架默认应答，不调用业务 `OnMessage`、不更新 `Await`/关联调用、不刷新空闲回收时钟；即使业务邮箱已满也参与公平调度。

首次到达期限仍未按时应答时，按目标与轮次记录一次 `Warn` 日志，包含系统名、系统世代、目标 Actor 名称与编号、轮次、超时周期及超时量；只记录日志，不强杀、不重启、不改变 Actor 生命周期。无应答只说明该实例未及时获得调度，若多个 Actor 共享的 Worker 被业务回调卡住，可能同时出现多个告警，不能仅凭告警判断具体根因。停机先撤销探测、清理待处理和未决轮次，再唤醒并回收可靠性调度线程；重启使用新的系统世代，不保留旧轮次、待决回应或目标状态。可靠性调度线程与 worker、阻塞线程池一样带运行库线程身份：正常运行期间从该线程（包括看门狗日志回调）调用系统级 `Start`/`Stop` 会抛出 `std::logic_error`，不开放回调启停；外部停机期间该线程的 TLS 析构重入 `Stop` 会安全返回，避免与外层 `Stop` 形成自 join。看门狗依赖业务代码让出 Worker（例如正常 `Await`、`RunBlocking` 或快速返回）；永久占用 Worker 或返回的调用在恢复前无法被探测，并会拖住协作停机。

## 检查与复现

```sh
cmake -S . -B build-asan -DAR_ASAN=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-asan -j4
ctest --test-dir build-asan --output-on-failure --repeat until-fail:25

CC=clang CXX=clang++ cmake -S . -B build-cov -DAR_COVERAGE=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-cov --target coverage -j4
```

CTest 给 ASan 测试启用返回后栈访问检测，Linux 同时启用泄漏检测。每个 Fiber 使用独立的 ASan fake stack，永久退出时销毁它。macOS 在栈顶额外保留 64 字节供系统回溯器读取。GCC 的 ASan 会提示对 `makecontext/swapcontext` 支持有限，运行时保留该警告。

覆盖率依赖 Python 3、Clang 及匹配版本的 llvm-cov、llvm-profdata。统计包含 `src/` 和 `include/` 中映射到可执行代码的全部运行库文件，包含模板、C 接口和错误路径。行或分支覆盖低于 90% 会导致目标失败。详见 `build-cov/coverage/report.txt`、`summary.json` 和 `html/index.html`。

### 函数规模检查

每个函数最多 5 个显式参数，圈复杂度最大 8。`Spawn<T>` 将 `ActorOptions` 计为第 1 个参数，最多再转发 4 个构造参数。更多配置可放入业务配置结构体。

安装 Lizard 后重新配置 CMake，CTest 将自动加入 `function_limits`。可单独执行 `cmake --build build --target check_style` 或 `lizard -a 5 -C 8 -w src include examples tests`。运行库的构建和运行不依赖 Lizard。
