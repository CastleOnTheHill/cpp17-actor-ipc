# 02　开发视图 · 怎样从接口找到实现和测试

[← 逻辑视图](01-logical.md) · [总览](README.md) · [进程视图 →](03-process.md)

假设要增加一种传感器读数，第一步是找业务协议和 Actor。只有需要改变所有 Actor 共享的行为时，才需要进入运行库。本篇按这两种改动介绍依赖边界。

## 1. 编译单元与依赖方向

```mermaid
flowchart TB
    App["业务 C++ 源文件"] --> CPP["公开 C++ 头文件"]
    Client["C 模块 · client.c"] --> C["actor_runtime_c.h"]
    CPP --> C
    CPP -->|调用| Lib["actor_runtime 静态库"]
    C -->|C 链接接口| Lib
    Lib --> Core["系统与调度<br/>system / worker"]
    Lib --> Msg["收发与存储<br/>c_api / message / pool"]
    Lib --> Co["协程与等待<br/>fiber / wait"]
    Lib --> IPC["进程间通信<br/>transport / frame.h"]
    Core --> Private["内部类型 · internal.h"]
    Msg --> Private
    Co --> Private
    IPC --> Private
```

图中的四组实现按职责分组，CMake 只生成一个 `actor_runtime` 静态库。依赖关系和测试入口都在 [CMakeLists.txt](../CMakeLists.txt) 中。业务目标链接这个库就能获得公开包含目录和线程依赖。C 文件按 C11 编译，包含实现的最终程序使用 C++ 链接器。

运行时使用 C++17、POSIX 线程、Unix 域数据报和 `ucontext`。协程有自己的栈。代码里的 `Await` 是普通 C++ 函数调用，调度切换发生在 [fiber.cpp](../src/fiber.cpp) 中。

### 公开接口怎么选

| 要做的事 | 首选头文件 | 先找这些名字 |
|---|---|---|
| 启动系统、创建和回收 Actor | [actor_system.h](../include/actor_runtime/actor_system.h) | `Config`、`ActorOptions`、`Spawn`、`SetIdleTimeout`、`Stats` |
| 实现业务回调 | [actor.h](../include/actor_runtime/actor.h) | `OnStart`、`OnMessage`、`OnCoroutineError`、`OnStop`、`Start` |
| 保存本地实例或逻辑地址 | [actor_ref.h](../include/actor_runtime/actor_ref.h)、[actor_address.h](../include/actor_runtime/actor_address.h) | `ActorRef::Send`、`ActorAddress` |
| 验证、读取、回复 | [message.h](../include/actor_runtime/message.h) | `CheckPayload`、`MessagePtr`、`Read`、`Reply` |
| 创建任务，组合等待 | [coroutine_context.h](../include/actor_runtime/coroutine_context.h)、[wait.h](../include/actor_runtime/wait.h) | `Spawn`、`Await`、`Cancel`、`WaitSpec`、`WaitResult` |
| 让 C 调用方发送消息 | [actor_runtime_c.h](../include/actor_runtime/actor_runtime_c.h) | `ArAddress`、`ArRequest`、`ArResponse`、`ArSend`、`ArCall` |
| 调整日志级别或接入日志系统 | [log.h](../include/actor_runtime/log.h) | `LogLevel`、`Log::SetLevel`、`Log::SetHandler`、`Log::Write` |

C 头文件可直接给 C 编译器使用。系统生命周期和业务 Actor 注册仍由 C++ 宿主负责。[protocol.h](../tests/protocol.h) 演示如何让 C 和 C++ 共享类型编号、负载结构体和带 C 链接约定的函数。

### 实现分工

| 文件 | 首先读哪个函数 | 读完要掌握的约束 |
|---|---|---|
| [internal.h](../src/internal.h) | 先看 `Engine`、`Worker`、`Cell` 字段 | 分辨拥有对象的容器和只用于查询的索引。 |
| [system.cpp](../src/system.cpp) | `ActorSystem::Start` → `Engine::Register` | 何时发布引擎，何时分配实例编号、选择 worker，失败时怎样回滚。 |
| [message.cpp](../src/message.cpp) | `RoutePacket` → `Deliver` | 本地和远程在哪里分流，业务邮箱和匿名回复在哪里分流。 |
| [c_api.cpp](../src/c_api.cpp) | `ArCall` → `Guard` | 哪些参数由 C 层检查，异常怎样变成状态码，谁写输出缓冲区。 |
| [pool.cpp](../src/pool.cpp) | `SizeClass`、`Copy`、`Release` | 缓冲区按容量档复用，缓存对象与正在使用的消息有不同的生存期。 |
| [worker.cpp](../src/worker.cpp) | `Run` → `Select` → `Execute` | 选任务时持锁，进入业务代码前解锁。 |
| [fiber.cpp](../src/fiber.cpp) | `Launch` → `ResumeOne` → `Await` | 新建的协程何时执行，哪一次切换保存栈，何时释放。 |
| [wait.cpp](../src/wait.cpp) | `WaitNode::Update` → `UpdateBranches` | 叶子如何完成，组合如何短路或聚合。 |
| [transport.cpp](../src/transport.cpp)、[frame.h](../src/frame.h) | `Listen`、`Send`、`Receive`、`ValidFrame` | 套接字路径、固定帧头、接收端路由校验和退出清理。 |
| [blocking.cpp](../src/blocking.cpp)、[blocking.h](../src/blocking.h) | `Submit`、`WorkerLoop`、`AwaitBlocking` | 外部阻塞函数在独立线程池执行；池线程只更新独立操作状态并通知归属 worker，不直接接触 Fiber/Cell/Actor。 |
| [watchdog.cpp](../src/watchdog.cpp)、[watchdog.h](../src/watchdog.h) | `WatchdogActor::OnTimer`、`Watchdog::WaitForWork`、`Watchdog::Run`、`Engine::WatchdogEnqueueRound`、`Cell::RespondWatchdog` | 每个 Engine 的专职可靠性 Actor 与独立调度资源；目标探针独立于业务邮箱并在目标 Cell 上下文中框架应答；事件队列锁内统一切批与到期判定，批内响应先按时间戳仲裁再结算，首次超时只记 `Warn` 日志；线程身份覆盖回调与 TLS 析构，停机撤销探测并回收线程。 |
| [log.cpp](../src/log.cpp)、[log.h](../src/log.h) | `Log::Write`、`LogLine` | 所有日志的唯一下发入口；默认级别 `Warn`、默认输出 `std::cout`，回调按级别接收消息。 |

## 2. 练习沿一条调用链定位实现

从 [tests/client.c](../tests/client.c) 的 `VerifyC` 出发。把调试器断点放在下面四个位置。`ipc` 既调用对端服务，也调用本地服务，第一次定位本地请求时可观察 `target.system` 为空的情况。

```mermaid
flowchart TB
    A["1 · ArCall<br/>检查参数和计算截止时间"] --> B["2 · Engine::Call<br/>登记 Pending"]
    B --> R["RoutePacket"]
    R -->|本地| D["3 · Engine::Deliver"]
    R -->|跨进程| S["Transport::Send"]
    D -->|请求| W["Worker::Execute → Service::EchoRequest"]
    W --> M["Message::ReplyBytes → Engine::Send"]
    M --> R
    D -->|匿名回复| P["4 · ReplyToCaller"]
    P --> E["调用线程醒来并复制响应"]
```

| 断点 | 观察变量 | 预期 |
|---|---|---|
| `ArCall` | `request.typeId`、`request.size`、`response->capacity` | `Echo` 请求与结果缓冲区使用同一个 `Sample` 布局。 |
| `Engine::Call` | `packet.id`、`packet.source.actor`、`calls` | 在投递前登记请求，来源为匿名编号 1。这样即使服务立刻回复也能找到记录。 |
| `Engine::Deliver` | `target.instance`、`packet.correlation` | 本地按名称请求的实例字段为 0，回复时目标为 1，关联编号等于上一步的请求编号。 |
| `Engine::ReplyToCaller` | `message->CorrelationId()`、`pending.response` 对应的表项 | 运行库只保存有效回复并通知等待者。回到 `ArCall` 才写调用者的输出结构体。 |

断点暂停也会消耗单调时钟的超时预算。单步过久时优先记录编号、线程和时间后继续运行。`ArTimeout` 并不证明断点之后的函数从未执行。

## 3. 两种常见改动

### 新增业务消息

假设设备需要返回温度，单位为千分之一摄氏度。以下是业务共享头文件片段，编号只作示例，接入时先核对所在项目的编号表。

```c
#include <stdint.h>

enum { ReadTemperature = 300, TemperatureReady = 301 };

typedef struct Temperature {
    int32_t milliCelsius;
    uint32_t sampleSequence;
} Temperature;
```

1. 在业务协议中约定单位、无效值、编号和版本。双方共享该头文件。若要兼容旧进程，可以保留原类型编号和原布局，为新布局分配新编号。
2. 在 `OnMessage` 中检查请求类型和长度。零负载请求应为 `Size() == 0`。对有返回地址的请求，用 `Reply(TemperatureReady, value)` 发送值。
3. C 端用 `ArMakeResponse` 声明输出容量。先判断 `ArStatus`，再核对响应编号和字节数。若业务需要拒绝请求，为拒绝定义独立响应类型。
4. 本地验证正确请求、长度错误和小缓冲区。跨进程再验证旧版本行为和未知消息。若客户端会重发有副作用的命令，额外设计业务请求编号和去重策略。

这个扩展只涉及业务文件。无需改动 `Header`、`WaitKind` 或 `Engine`。完整程序见[动手实验](06-lab.md)。

### 修改运行库行为

假设要调整“目标退出时同步调用如何返回”。一次完整的审查需要经过以下位置。

1. [C 状态码](../include/actor_runtime/actor_runtime_c.h) 和 [ArStrError](../src/c_api.cpp) 按数值对应。检查旧值是否保持不变，错误文字是否同步。
2. [Pending](../src/internal.h) 和 [BindCaller](../src/message.cpp) 决定等待者绑定到哪个实例。绑定名字会把同名重建误当作同一个会话。
3. [Worker::Close](../src/worker.cpp) 调用 `FailCalls`。核对回复已到达、截止时间已过、系统整体停机三个分支。不能用一次通知替代条件变量谓词。
4. 检查 [PendingCall](../tests/adversarial.cpp)、[Late 和 Interrupt](../tests/boundaries.cpp) 和 [IPC 测试](../tests/ipc.cpp)。本地关闭可以直接看到实例表，远程进程没有共享这份表。增加跨进程退出通知会涉及协议设计。

## 4. 选择最小回归集

在总览建立的 `build-docs` 目录上运行。下面的 CTest 正则只执行等待、生命周期和边界回归，最后一条命令单独运行深层取消用例。

```sh
(cd build-docs && ctest -R '^(wait_semantics|lifecycle|adversarial)$' --output-on-failure)
./build-docs/adversarial deep
```

| 关注点 | 对应的测试与证据 |
|---|---|
| 生命周期、邮箱和并发生产者 | [lifecycle.cpp](../tests/lifecycle.cpp) 检查同名重建、旧句柄、停机、队列满和六个并发生产者。 |
| C 调用边界和进程间互通 | [boundaries.cpp](../tests/boundaries.cpp)、[ipc.cpp](../tests/ipc.cpp)、[client.c](../tests/client.c) 检查超时、容量、关联、双向转发和异常帧。 |
| 协程语义 | [wait.cpp](../tests/wait.cpp) 检查广播、取消、重复等待、错误优先级和分离子任务。 |
| 极端输入 | [adversarial.cpp](../tests/adversarial.cpp) 检查深层取消、小栈、复制异常、自动命名和路径冲突。 |
| 内存生命周期 | [asan_fiber.cpp](../tests/asan_fiber.cpp)、[asan_lifetime.cpp](../tests/asan_lifetime.cpp) 检查切栈、栈红区、缓存复用和停机释放。 |
| 多阶段业务 | [order_fulfillment.cpp](../examples/order_fulfillment.cpp) 验证相同流程在 1 和 4 个 worker 下的业务结果和清理计数。 |
| 日志与 DFX | [logging.cpp](../tests/logging.cpp) 检查级别过滤、默认 `std::cout`、回调替换与恢复、回调异常和并发记录。 |
| 调度看门狗 | [watchdog.cpp](../tests/watchdog.cpp) 检查周期探测、身份与轮次匹配、阻塞 Worker、启动阻塞、多 Worker 对照、正常挂起、满箱公平、空闲回收、动态目标、迟到/重复/跨系统回应、积压上界、停机重启、双进程隔离、到期批次仲裁、持续流量不饿死、启动失败回滚、回调启停拒绝与 TLS 析构重入有界子进程对照。 |

### 交付前检查

```sh
cmake -S . -B build-docs-asan -DCMAKE_BUILD_TYPE=Debug -DAR_ASAN=ON
cmake --build build-docs-asan -j4
(cd build-docs-asan && ctest --output-on-failure)

CC=clang CXX=clang++ cmake -S . -B build-docs-cov -DCMAKE_BUILD_TYPE=Debug -DAR_COVERAGE=ON
cmake --build build-docs-cov --target coverage -j4
```

覆盖率构建需要 Python 3、Clang 和匹配的 LLVM 工具。[coverage.py](../tools/coverage.py) 合并各测试进程的执行记录，检查运行库中有可执行映射的头文件和实现。行覆盖率、分支覆盖率任何一项低于 90% 都会失败。可从 `build-docs-cov/coverage/html/index.html` 定位遗漏的分支。

维护项目时，函数和类型使用大驼峰，变量用小驼峰。函数显式参数最多 5 个，圈复杂度最多 8，C/C++ 源码注释密度低于每千行 1 条。安装 Lizard 后可运行 `cmake --build build-docs --target check_style` 检查参数和复杂度。命名、注释以及资源所有权仍需人工审查。`Spawn<T>` 的 `ActorOptions` 占一个参数，另有编译期断言限制转发参数最多 4 个。`if`、`else`、`for`、`while` 的语句体即使只有一行也必须使用花括号并单独换行，`.clang-format` 已启用 `InsertBraces` 自动补齐。显式忽略的返回值只保留在无法恢复的清理路径（如 `close`、`unlink`、`munmap`），并在调用处注释原因；可能影响行为的返回值必须检查或经日志上报。DFX 日志接口、级别和日志点见 [DFX 日志](07-dfx.md)。

[← 逻辑视图](01-logical.md) · [返回总览](README.md) · [下一篇　进程视图 →](03-process.md)
