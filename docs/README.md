# 从一条消息读懂 C++17 Actor IPC

给熟悉 RAII、智能指针、线程和条件变量的 C++ 开发者。读完这组文档，你应该能解释一条消息经过了哪些对象、谁负责唤醒等待者，以及进程或 Actor 退出时还有哪些状态有效。

**先记住一条规则。** 发消息通常只完成投递。某个 worker 稍后才会运行目标 Actor。协程可以暂停函数，交还 worker，让同一线程继续处理其他消息。理解这三件事，就能读懂大部分调用栈。

## 先跑一遍

在仓库根目录执行以下命令。这里使用单配置的 CMake 构建目录，默认编译器需支持 C++17 和 C11。运行环境见[物理视图](04-physical.md)。

```sh
cmake -S . -B build-docs -DCMAKE_BUILD_TYPE=Debug
cmake --build build-docs -j4
./build-docs/order_fulfillment
./build-docs/ipc
(cd build-docs && ctest --output-on-failure)
```

- `order_fulfillment` 会输出八行结果。先看只有一个 worker 的四行。为什么等待报价时，提供报价的 Actor 还能运行？[进程视图](03-process.md)从切换点解释。
- `ipc` 会自行启动子进程，父子进程各注册一个 `echo`。正常退出码为 0；默认 `Warn` 级别下会在 stdout 看到启动探测、锁冲突和异常帧产生的告警日志，可在 [DFX 日志](07-dfx.md) 中查看各日志点。想看数据变化，从 [C 客户端的 42](../tests/client.c) 追到 [C++ 服务端的 43](../tests/ipc.cpp)。
- CTest 包含九组功能测试。配置时能找到 Lizard 还会多一项 `function_limits`。完整验证条件见[验收记录](../VERIFICATION.md)。

## 用 4+1 视图读同一个系统

四个视图分别解释对象、代码、运行时行为和部署。最后的“+1”用真实业务与故障场景把四个视图串起来。各图只画本节关注的对象，连线含义由图中的文字或图下注明。

| 阅读目的 | 从这里进入 | 读完可以回答 |
|---|---|---|
| 设计一个 Actor | [01 逻辑视图](01-logical.md) | 名称、实例、消息和等待结果各自代表什么？谁拥有数据？ |
| 修改或扩展运行库 | [02 开发视图](02-development.md) | 从哪个头文件进入，改动会影响哪些实现和测试？ |
| 排查乱序、卡住、取消 | [03 进程视图](03-process.md) | 哪个线程正在运行，何时持锁，何时让出执行权？ |
| 在设备上跑多个进程 | [04 物理视图](04-physical.md) | 两个系统如何找到彼此，报文长什么样，栈和队列占多少内存？ |
| 用执行结果核对设计 | [05 场景视图（+1）](05-scenarios.md) | 为什么请求能对应回复，为什么缺货只释放三份资源，迟到回复去哪了？ |
| 从零写一个小功能 | [06 动手实验](06-lab.md) | 怎样把同步 C 调用接到异步 Actor，并区分业务超时和调用超时？ |
| 接入日志、定位运行异常 | [07 DFX 日志](07-dfx.md) | 日志有哪些级别，默认输出到哪里，怎样用回调替换 `std::cout`，哪些关键路径会打日志？ |

第一次接触 Actor，建议先读 01，再看 05 的订单场景，带着问题回到 03。准备接入现有设备时，可直接从 04 和 06 开始。所有图均为 Markdown 内嵌 Mermaid，纯文本阅读时可沿图后的步骤和表格追踪。

## 先看消息的两条路

```mermaid
flowchart TB
    C["外部线程 · ArSend 或 ArCall"] --> R["Engine 路由"]
    A["Actor · Send 或 Reply"] --> R
    R -->|本地| D["Engine::Deliver"]
    R -->|其他系统| T["Transport::Send"]
    T -->|Unix 域数据报| U["对端 Transport::Receive"]
    U --> V["对端 Engine::Deliver"]
    D -->|业务实例| M["本地 Cell 邮箱"]
    M --> W["固定 worker 执行 OnMessage"]
    D -->|匿名端点| P["按关联编号查找 Pending"]
    P -->|有效回复| F["唤醒 ArCall 调用线程"]
```

图中对端的 `Deliver` 与本地遵循同样的分流规则。比如 A 进程用 `ArCall` 请求 B 进程的 `echo`，请求在 B 进入邮箱。B 返回的数据报到达 A 后直接查找在途请求，跳过 A 的业务邮箱。完整往返见[场景一](05-scenarios.md#s1)。

## 读代码时容易混淆的词

| 名称 | 在这个项目里的意思 |
|---|---|
| `ActorSystem` / `Engine` | 前者是进程内稳定的公开入口，后者保存某次启动的运行状态。 |
| `Actor` / `Cell` | 前者实现业务回调，后者在运行库里持有业务对象、邮箱和协程。 |
| worker / Fiber | worker 是操作系统线程。Fiber 是有独立栈、可在该 worker 上挂起和恢复的协程。 |
| `ActorSystem::Start` / `Actor::Start` | 前者启动整个系统，后者从当前 Actor 中排入一个根协程。 |
| `ActorSystem::Spawn` / `CoroutineContext::Spawn` | 前者创建业务实例，后者创建同一 Actor 内的子协程。 |
| `MessageId` / `CorrelationId()` | 前者标识一次发送，后者让回复指回原请求。 |
| `ArCall` / `Await` | 前者阻塞外部线程，后者在等待未满足时挂起当前协程。 |

正文中的函数名可以在对应源码链接内直接搜索。示意图里缩写的 A、B 和示例编号用于讲清路由，真实系统名和编号由配置及运行次序决定。

[返回仓库首页](../README.md) · [开始阅读逻辑视图 →](01-logical.md)
