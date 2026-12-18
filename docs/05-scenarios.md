# 05　场景视图（+1）· 用实际执行结果检验架构

[← 物理视图](04-physical.md) · [总览](README.md) · [动手实验 →](06-lab.md)

选择一个场景，先预测消息走向和资源变化，再运行对应程序。以下命令假设已经按[总览](README.md)完成 Debug 构建。所有场景来自仓库已有代码。

| 场景 | 逻辑对象 | 源码入口 | 运行时要观察什么 | 部署 |
|---|---|---|---|---|
| [一　C 请求与双向转发](#s1) | 匿名端点、业务实例、关联编号 | [VerifyC](../tests/client.c)、[ForwardRequest](../tests/ipc.cpp) | 两种回复的分流点 | 两个进程，同名 Actor |
| [二　订单履约](#s2) | 父子协程、等待树、资源对象 | [Order::Decide](../examples/order_fulfillment.cpp) | 分支索引、异常、取消与析构 | 单进程，分别使用 1 和 4 个 worker |
| [三　退出、超时和重建](#s3) | 实例、世代、Pending | [PendingCall](../tests/adversarial.cpp)、[Late](../tests/boundaries.cpp) | 返回码和丢弃计数 | 本地调用，补充远端差异 |
| [四　小栈和停机](#s4) | Stack、Fiber、子任务记录 | [DeepCancel](../tests/adversarial.cpp)、[StopSuspended](../tests/asan_lifetime.cpp) | 取消传播与资源回收 | 单进程，ASan 构建 |

<a name="s1"></a>

## 场景一　从 C 发出 42，怎样收到 43

```sh
./build-docs/ipc
```

[Parent](../tests/ipc.cpp) 先启动系统 A，注册 `echo`。此时向尚未启动的 B 发送消息会得到 `ArSystemNotFound`。随后 `posix_spawn` 启动同一程序的子进程，子进程先验证 A 的系统名已被占用，再以 B 的名字注册自己的 `echo`。父进程用 `Empty` 请求检查就绪，先测远程地址，再测本地地址。

默认 `Warn` 级别下，这次运行会在 stdout 看到几条预期告警：子进程启动前的 `ipc target unreachable` 探测、子进程验证名称占用时的 `ipc lock busy` 和 `system start failed`，以及 `InvalidFrames` 发送异常帧产生的 `ipc datagram too short`、`ipc frame invalid` 和 `ipc source path mismatch`。退出码仍为 0；完整日志点见 [DFX 日志](07-dfx.md)。

### 第一次往返

```mermaid
sequenceDiagram
    participant C as A 调用线程
    participant A as A 的 Engine
    participant B as B 的 Engine
    participant E as B 的 echo
    C->>A: ArSend Ignore
    A->>B: 异步数据报
    B->>E: 分发 Ignore
    C->>A: ArCall Echo 42
    A->>A: 写入 calls，请求编号 q
    A->>B: 请求 q，来源实例 1
    B->>E: 分发到 echo 邮箱
    E->>E: Read，数值加一
    E->>B: Reply 43
    B->>A: 回复关联 q，接收实例 1
    A->>A: 检查截止时间
    A-->>C: ArCall 返回，输出 43
```

图按因果关系展开。`ArSend` 调用者无须等待 `received` 加一，随后就能提交 `ArCall`。`VerifyC` 检查输出类型、长度和数值。后续 `Report` 请求读取 `received == 1`，单独证明先前的异步消息被业务处理。

若多个请求同时在途，A 的所有调用线程共用匿名编号 1。`Parallel` 发出六笔不同延时的请求，每一笔都要得到自己的输入值加一。路由依赖 `calls[q]`，无需假设回复按发送顺序到达。

### 为什么 Forward 需要第二个编号

当 A 通过 `ArCall` 请求 B 的 `Forward` 时，B 的 `echo` 会反向请求 A 的 `echo`。此时 A 的调用线程还在等，A 的 worker 依然能工作。

```mermaid
sequenceDiagram
    participant C as A 外部线程
    participant E as B 的 echo
    participant F as B 的转发协程
    participant L as A 的 echo
    C->>E: 外层 Forward 请求 q
    E->>F: Start，保留外层 MessagePtr
    F->>L: 内层 Echo 请求 r，值为 88
    F->>F: 等待 r 或超时
    L-->>E: Reply，关联 r，值为 89
    E-->>F: 唤醒转发协程
    F->>F: 确认来源、类型和数值
    F-->>C: Reply 关联 q
```

| 观察点 | 内层请求 r | 外层请求 q |
|---|---|---|
| 真正等待的是谁 | B 的转发协程 | A 的外部线程 |
| 回复到达哪里 | B 的业务实例邮箱 | A 的匿名端点 |
| 唤醒机制 | `UpdateWaits → Wake → Resume` | `ReplyToCaller → notify_one` |
| 成功值 | `Sample{89, 0}` | 无负载的 `Response` |

q、r 属于不同进程的编号空间。即使数值恰巧相同，接收系统和接收实例仍有区别。内层消息 `IsRemote()` 为真，`Sender()` 为 0，测试通过 `SenderSystem()` 核对来源。外层的 `MessagePtr` 被按值捕获，转发协程恢复后还有正确的返回地址。

最后，测试还验证 4096 字节往返、异常帧和无效名称。父进程发送 `Quit` 后检查子进程的退出状态。若在故障定位时只打印 `MessageId`，很难区分两条链。建议同时记录系统名、目标、类型、消息编号和关联编号。

<a name="s2"></a>

## 场景二　读懂八行订单模拟输出

```sh
./build-docs/order_fulfillment
```

先看 [Simulate](../examples/order_fulfillment.cpp)。每种场景单独启动和停止系统，创建 `Services` 和 `Order`，再给订单发送 `Begin`。外部线程等待 `Session::done` 的 future，订单 Actor 在根协程里执行 `Decide` 和 `Settle`。模拟中的报价、库存和银行请求都发给同一个 `Services` 实例。

### 第一阶段　报价、库存、风控

```mermaid
flowchart TB
    A["Available · All"] --> Q["0 报价 BestQuote"]
    A --> I["1 库存 Ask"]
    A --> R["2 风控 Risk"]
    Q --> F["快报价 199"]
    Q --> S["慢报价 210"]
    F --> J["Any 选中快报价"]
    S -.-> J
    J --> K["取消慢报价<br/>AllSettled 确认清理"]
    I --> X["返回 1 或抛出异常"]
    R --> Y["等待后返回 7"]
```

上图表示任务分解与分支依赖。`Available` 的三个直接子任务组成一棵 `All` 等待树，`BestQuote` 和 `Risk` 在各自的协程里另外发起等待。

1. `QueryAsync` 启动运行 `Ask` 的子协程。`Ask` 构造一个栈上 `Reservation`，发送 `Query`，再等待对应的 `Response` 或 5 秒定时器。
2. `Services` 对 `Action::Answer` 启动短定时协程，约 1 ms 后回复。慢报价配置为 `Action::Ignore`，会一直等到被取消或自身超时。
3. `BestQuote` 检查 `Any` 的直接分支索引为 0、报价为 199。它显式取消慢报价，再用 `AllSettled` 确认慢分支为 `Cancelled`。快速分支可以再次读取，父协程仍然保留它的完成记录。
4. 库存为负时，`Ask` 抛出 `std::out_of_range`。`All` 等三个直接子任务都结束，再按输入顺序返回。`Available` 检查报价与风控结果，调用 `RethrowIfError()` 后才把缺货异常转换成 `false`。

**停下来预测**　如果去掉 `Cancel(slow)`，报价已经拿到，订单是否就能立即进入支付？不能。后面的 `AllSettled` 仍要等慢任务结束。忽略请求的慢分支可能拖到 5 秒超时，结果也不再满足原来的取消断言。

### 第二阶段　支付、撤单和业务截止时间

```mermaid
flowchart TB
    D["Decide"] --> A{"Available 成功？"}
    A -->|否| Out["OutOfStock"]
    A -->|是| Race["Any"]
    Race --> P["0 · Pay 完成"]
    Race --> M["1 · CancelOrder 消息"]
    Race --> T["2 · 业务定时器到期"]
    P --> Sale["校验审批结果，Sale"]
    M --> C["取消 payment，等待它完成"]
    T --> C
    C --> Result["按索引返回撤单或支付超时"]
    Out --> Finish["Settle"]
    Sale --> Finish
    Result --> Finish
```

`Pay` 内部用 `All` 等待银行和合规任务。银行请求走 `Ask`，合规任务自己持有一份 `Reservation`。`Decide` 在外层等待支付完成、撤单消息和定时器三者之一。

| 业务结果 | 输入与获胜条件 | `Ask` 中观察到的取消次数 | `released` |
|---|---|---:|---:|
| 成交 | 银行正常回复，支付分支 0 完成 | 1 | 5 |
| 缺货拒单 | 库存返回 −1，跳过支付 | 1 | 3 |
| 支付超时 | 银行忽略请求，40 ms 的分支 2 先完成 | 2 | 5 |
| 用户撤单 | 服务发回 `CancelOrder`，分支 1 先完成 | 2 | 5 |

通常的支付决策时限是 2000 ms，仅支付超时场景缩短为 40 ms。这和 `Ask` 自己的 5 秒超时处于不同层。模拟中撤单是另外一条关联编号为 0 的本地消息，服务通过 `Ref(message->Sender())` 找回本地订单 Actor。若要把它改成跨进程业务，需要另外定义可路由的订单地址和订单编号。

### 第三阶段　清理和结算

`released` 是 `Reservation` 析构次数。前置阶段有快报价、慢报价、库存三份资源。风控没有创建这类资源。进入支付后，银行和合规各增加一份。慢报价无论哪个场景都会被取消，因此 `counts.cancelled` 至少为 1。这个计数器只在 `Ask` 观察到取消时增加，不统计所有被取消的协程。

`Settle` 将审计成功、通知抛出 `Mail offline`、已经到期的定时器放在一次 `AllSettled` 中。它逐项核对 `"saved"`、`Error` 和 `Timeout`，随后根协程才把决策交给外部。`Simulate` 等待协程清空，验证 `opened == closed`、`liveFibers == 0`、`liveStacks == 0`。业务结果已经交付与栈全部回收之间可能存在一个短暂间隔。

```text
1 workers, 成交, released 5
1 workers, 缺货拒单, released 3
1 workers, 支付超时, released 5
1 workers, 用户撤单, released 5
4 workers, 成交, released 5
4 workers, 缺货拒单, released 3
4 workers, 支付超时, released 5
4 workers, 用户撤单, released 5
```

这里的 4 表示系统创建了四条 worker 线程。模拟只创建两个业务 Actor，单个订单内的子协程仍然归订单所在的那条线程。

<a name="s3"></a>

## 场景三　目标退出和调用超时，哪个结果生效

```sh
./build-docs/adversarial pending
./build-docs/boundaries
./build-docs/lifecycle
```

以本地 `ArCall` 为例，`Engine::Call` 先登记记录，`Deliver` 在入队时绑定目标编号。外部线程等待有效响应、停止通知或截止时间。下面按可观察结果区分边界。

| 发生的事 | 返回或观察结果 | 追踪函数 |
|---|---|---|
| 先回复，再 `StopSelf` | 已收到有效回复，正常返回 `ArOk` | `ReplyToCaller`、`FailCalls` |
| 目标未回复，主动退出或因空闲回收，关闭在截止前完成 | `ArActorStopped`，请求从在途表移除 | `Worker::Close`、`FailCalls` |
| 等待超过截止时间 | `ArTimeout`，迟到的回复增加丢弃计数 | `Engine::Call`、`ReplyToCaller` |
| 正在等待时整个系统停止且未收到有效回复 | `ArSystemStopping` | `Engine::Stop`、`RequireRunning` |
| 目标重建，沿用旧句柄发送 | 旧句柄失效，新实例有新的编号 | `Engine::Lookup`、`Resolve` |
| 输出容量不足 | `ArBufferTooSmall`，输出类型和所需长度有效，原缓冲区不被覆盖 | `ArCall` |

[Late](../tests/boundaries.cpp) 特意保留请求消息，让调用者先超时，再回复。它还修改了原始输入，证明消息持有独立副本。重启后继续读取仍然成功，尝试回复会因世代不匹配失败。

**不要把超时当作撤销。** 传入 0 毫秒也可能已经投递请求。远程目标停止时，本地没有它的实例表，无法按本地 `FailCalls` 路径同步唤醒。若需要业务取消，应发送带业务编号的取消命令，并处理已经执行完毕的情况。

<a name="s4"></a>

## 场景四　为什么要分别测深层取消和深层等待

先按[开发视图](02-development.md)完成 ASan 构建。下面通过 CTest 运行，使用项目给测试配置的消毒器环境。

```sh
(cd build-docs-asan && ctest -R '^(adversarial|asan_fiber|asan_lifetime)$' --output-on-failure)
```

| 测试入口 | 施加的压力 | 验证的边界 |
|---|---|---|
| `DeepCancel` | 64 KiB 单栈，含根协程共 384 个协程 | 沿父子关系传播取消，不让递归深度耗尽发起取消的栈。 |
| `DepthBoundary` | 64 KiB 单栈，组合树深度 32 和 33 | 32 层能构造、复制、等待和读取，33 层在构造时抛出 `length_error`。 |
| `HandlerIsolation`、`BranchIsolation` | 异常处理期间试图挂起、子结果复制抛异常 | 其他协程不继承活动异常，已选中的 `Any` 结果不被后续复制破坏。 |
| `Stress`、`PayloadLifetime` | 多次切换后访问栈数组、堆对象及 4096 字节负载 | 线程身份保持，ASan 红区与有效内存边界仍然正确。 |
| `StopSuspended` | 每轮 12 个 Actor 各挂起 4 个协程，执行三轮 | 所有 48 个资源都被析构，取消已观察到，引用计数恢复。 |

深层取消决定运行库如何遍历多个协程。深层等待决定单个协程会在自己的栈上递归多深。看到栈溢出时，先从回溯判断是哪条路径，再评估业务栈大小。调大 `maxFibers` 只改变并发数量上限。

[← 物理视图](04-physical.md) · [返回总览](README.md) · [下一篇　动手实验 →](06-lab.md)
