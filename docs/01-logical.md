# 01　逻辑视图 · 谁拥有对象，消息发给谁

[总览](README.md) · [下一篇　开发视图 →](02-development.md)

假设有一个叫 `sensor` 的 Actor。它刚因空闲退出，系统又创建了一个同名 Actor。已经保存的 `ActorRef` 会发给谁？持有的旧消息还能读吗？这两个问题分别取决于**实例身份**和**数据所有权**。

## 1. 从公开对象走到运行时对象

业务侧通常只需要 [ActorSystem](../include/actor_runtime/actor_system.h)、[Actor](../include/actor_runtime/actor.h)、[ActorRef](../include/actor_runtime/actor_ref.h) 和 [Message](../include/actor_runtime/message.h)。出现等待时再引入 [CoroutineContext](../include/actor_runtime/coroutine_context.h)。图中的其余对象大多定义在 [internal.h](../src/internal.h)。

```mermaid
classDiagram
    class Cell {
        mailbox
        ready
        parked
    }
    class Actor {
        OnStart()
        OnMessage()
        OnStop()
    }
    ActorSystem ..> Engine : Acquire
    Engine "1" *-- "1..*" Worker : workers
    Engine "1" --> "0..*" Cell : instances
    Worker "1" o-- "0..*" Cell : actors / selected
    Cell "1" *-- "1" Actor : actor
    Cell "1" *-- "0..*" Fiber : fibers
    Cell o-- Message : mailbox
    Fiber *-- Stack : stack
    Fiber *-- "0..1" WaitNode : wait
    Actor ..> ActorRef : Self
```

实心菱形表示独占或成员所有权，空心菱形表示可以共享。`Engine::instances` 是非拥有索引。图中省略了指回所属对象的引用和 IPC 细节。

| 对象或字段 | C++ 表达方式 | 生命周期由谁控制 |
|---|---|---|
| 当前运行的 `Engine` | 对 `shared_ptr` 做原子加载与存储 | `Start` 发布，`Stop` 停机后清空。正在执行的 API 调用可以暂时保留引用，但仍须检查停机状态。 |
| `Worker::actors`、`selected` | `shared_ptr<Cell>` | 调度器从列表移除待关闭对象后，`selected` 仍保证关闭回调期间对象存活。 |
| `Engine::instances` | `ActorId → Cell*` | 查找时由引擎互斥量保护。淘汰索引后，不能继续持有这个裸指针。 |
| `Cell::actor`、`fibers` | `unique_ptr<Actor>`、按编号存放的 `unique_ptr<Fiber>` | 每个 Cell 独占业务实例和协程。父协程只追踪子协程编号、策略和完成记录。 |
| `MessagePtr` | `shared_ptr<const Message>` | 邮箱、回调、等待结果和异步任务可以共享同一条只读消息。 |
| `Message::pool` | `weak_ptr<PayloadPool>` | 消息自己拥有字节。最后一个引用释放时，池仍在就尝试归还缓存，否则正常释放内存。 |
| `Engine::calls` | `MessageId → Pending*` | `Engine::Call` 栈上创建记录，返回和异常退出前均先从表中移除。 |

**读代码的诀窍**　遇到裸指针时，先找真正拥有对象的容器，再找指针失效的时机。例如 `ActorRef` 只保存一个整数。多复制几份句柄也不会阻止 Actor 被回收。

## 2. 地址、实例与世代

[system.cpp](../src/system.cpp) 中 `AssignIdentity` 分配编号并检查名称，`Register` 在持锁状态下安装名称索引、实例索引和 worker 列表项。`Find` 只查本地。系统内业务 Actor 名称唯一，自动分配的 `actor-N` 会跳过已有名称。

| 手里有什么 | 应用场景 | 同名重建后的行为 |
|---|---|---|
| `ActorAddress{system, name}` | 每次都希望联系当前提供该服务的实例，可跨进程 | 每次投递重新按名称解析，可以到达新实例。 |
| `ActorRef` | 本地会话绑定到一个确定的实例 | 旧编号失效，不会转到新实例。系统运行期间向已失效句柄发送会报 `ArActorStopped`。 |
| 原请求的 `MessagePtr` | 回复发起请求的实例或匿名端点 | `Reply` 使用原来源的系统、实例和世代，避免把旧回复送给重启后的系统。 |

以同一个系统中的假设编号为例。

```mermaid
flowchart TB
    Name["按名发送 sensor"] --> Lookup["names 查询当前编号"]
    Lookup --> New["新实例 17"]
    Ref["旧 ActorRef 保存 12"] --> Old["instances 查找 12"]
    Old --> Error["ArActorStopped"]
    Request["旧请求保留返回地址"] --> Reply["Reply 定向投递"]
    Reply --> Check["校验世代和实例"]
```

- 系统名为空或等于本系统名时，本地投递。启用 IPC 时需要有效的系统名。系统和 Actor 的非空名称允许 1 至 47 个 ASCII 字母、数字、点、下划线或连字符。
- `Ref(id)` 构造一个按编号访问的句柄。`if (ref)` 只检查编号非零，`IsAlive()` 也只能说明检查当时的状态。发送仍要处理失败。
- `epoch` 标识本次系统运行。`Message::ReplyBytes` 检查持有消息的本地世代，`Engine::Deliver` 检查定向消息的接收世代。系统已停机时，`Acquire` 可先报告 `ArNotRunning`。重启后，旧消息的字节仍可读取，回复则会被拒绝。
- `ActorId`、`FiberId` 和 `MessageId` 均为 `uint64_t` 的别名。编译器无法识别误传。给变量取名时区分 `actorId`、`childId` 和 `requestId`。跨进程不能只用一个编号定位实例。

## 3. 谁可以收到回复

消息有独立的 `Id()` 和 `CorrelationId()`。假设请求编号是 41，响应会获得自己的发送编号，并把关联编号设为 41。两个进程各自分配发送编号，数值可能相同。响应匹配看关联编号。

| 原始调用方式 | 来源身份 | 应答去向 |
|---|---|---|
| 在 Actor 回调或协程内调用 C++ `Send` | 当前业务实例 | 回到这个 Actor 的邮箱，可用 `WaitSpec::Message({Response, requestId})` 等待。 |
| 普通外部线程调用 C++ `Send` | 来源编号 0 | `CanReply()` 为假，强行 `Reply` 会报 `ArInvalidArgument`。 |
| C 接口 `ArSend` | 匿名编号 1 | 只发送，不登记等待者。对端即使调用 `Reply`，本端也找不到该请求的等待记录。 |
| C 接口 `ArCall` | 同一个匿名编号 1 | 登记 `Pending`，有效回复由运行库直接唤醒外部线程。 |

远程消息的 `Sender()` 返回 0，但 `CanReply()` 仍可能为真。前者避免把对端实例号当成本地句柄，后者查看保存的原始来源。**回复请调用原消息的 `Reply`**。用 `Ref(message->Sender())` 自己拼返回路径会丢失系统和世代信息。可对照 [ForwardRequest](../tests/ipc.cpp) 和 [ReplyBytes](../src/message.cpp)。

## 4. 数据跨过边界时发生了什么

```mermaid
flowchart TB
    B["发送结构体"] --> P["Packet 暂借字节"]
    P -->|本地| C["PayloadPool::Copy"]
    P -->|跨进程| S["数据报"]
    S --> C
    C --> M["Message 持有字节"]
    M -->|Read| V["接收结构体"]
```

1. 发送函数返回后，调用方可以复用原结构体。内部的 `Packet` 暂借原始字节，投递时由 `PayloadPool::Copy` 复制。远程传输在接收端把接收缓冲区复制进消息，后续数据报不会覆盖已交给业务的字节。
2. C++ 模板只接受类类型、标准布局且可平凡复制的负载。`CheckPayload` 无法递归识别成员里的指针。即使 `struct Bad { const char* data; };` 能通过模板检查，指针指向的字符也不会被复制。
3. 协议双方使用相同的 C 结构体定义和布局。采用固定宽度字段、显式长度和固定容量数组，避免把未初始化填充字节送出去。类型编号标识业务含义，`Read(out)` 只检查字节数并复制。两个等长结构体互相误读仍可能返回成功。
4. 延迟处理时按值捕获 `MessagePtr`，或先 `Read` 到局部结构体后按值捕获。单独保存 `Data()`、引用回调参数或直接解引用强制转换后的指针都容易出错。

`std::any` 只用于同一运行时内部的协程返回值和等待结果。例如订单协程返回 `int` 报价，审计子协程返回 `std::string`。这些对象不进入消息报文。参见 [wait.h](../include/actor_runtime/wait.h) 和[订单模拟](../examples/order_fulfillment.cpp)。

## 5. 怎样选择等待方式

`WaitSpec` 描述条件，`WaitNode` 跟踪本次等待的进度，`WaitResult` 保存已经发生的结果。等待描述能复制并重复使用，每次 `Await` 都会新建运行状态。

| 条件 | 完成条件 | 取结果时关注 |
|---|---|---|
| `Message({type, id})` | 消息类型和关联编号都相等 | `reason == Message` 后取 `As<MessagePtr>()`。省略 id 表示精确匹配 0。 |
| `Child(id)` | 该直接子协程有完成记录 | 可重复等待。正常完成取约定类型，异常调用 `RethrowIfError()`，取消检查 `reason`。 |
| `Timer(deadline)` | 单调时钟到达绝对时间点 | `reason == Timeout`，没有业务值。 |
| `Any(parts)` | 本次更新中首个就绪的直接分支 | `branchIndex` 从 0 开始。返回胜出分支的结果，其他子协程仍可运行。 |
| `All(parts)` | 全部分支完成 | `children` 按输入顺序保存。错误优先于取消。定时器到期本身不会让聚合结果变为错误。 |
| `AllSettled(parts)` | 全部分支完成 | 聚合结果为 `Settled`，逐项读取成功、异常、取消或超时。 |

先检查取消，再处理异常和结果类型。`As<T>()` 对类型不匹配会抛出 `std::bad_any_cast`。对左值调用返回引用，引用不能超过结果对象的生存期。嵌套 `Any` 时，外层会写入自己的直接分支索引。

空组合、未知子协程会被拒绝。叶子算一层，组合树最多 32 层，超限抛出 `std::length_error`。树的深度、同时存活的协程数和父子链长度是三个不同的量。[边界测试](../tests/adversarial.cpp) 分别验证 32 层等待树与 384 个协程构成的取消链。

**回到开头的问题**　旧 `ActorRef` 不能命中新实例。旧 `MessagePtr` 仍拥有原始字节，能否回复取决于目标及系统是否还有效。可以在 [Reuse](../tests/lifecycle.cpp) 和 [Late](../tests/boundaries.cpp) 里对照这两种行为。

[返回总览](README.md) · [下一篇　开发视图 →](02-development.md)
