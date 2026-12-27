# 03　进程视图 · 一个 worker 怎样推进多个请求

[← 开发视图](02-development.md) · [总览](README.md) · [物理视图 →](04-physical.md)

设 `workerCount = 1`，订单和服务共享同一个线程。订单发送报价请求后，如果直接在该线程上等条件变量，服务就没有线程处理请求。项目的解法是让订单协程保存自己的调用栈，把线程交回调度器。

## 1. 先分清四种执行位置

```mermaid
flowchart TB
    E["外部调用线程"] -->|Send 或 ArCall| Q["Engine · 注册表和投递"]
    I["可选 IPC 接收线程"] -->|Deliver| Q
    Q -->|入队并通知| A["Worker 0"]
    Q -->|入队并通知| B["Worker 1"]
    A --> C["Cell A · Actor 和协程"]
    A --> D["Cell B · Actor 和协程"]
    B --> F["Cell C · Actor 和协程"]
```

这是两条 worker 线程的示意布局。实际运行时 `Register` 用 `nextWorker++ % workers.size()` 轮转分配，Actor 从注册到退出始终归同一条 worker 线程。没有工作窃取。两个不同 Actor 能否并行取决于它们是否分属不同 worker。

| 执行位置 | 可以做什么 | 容易犯的错误 |
|---|---|---|
| 外部线程 | 启停系统、创建 Actor、发送、同步 `ArCall` | 持有业务互斥量时调用 `ArCall`，而目标还需要同一把锁。 |
| IPC 接收线程 | 轮询套接字，核验报文，交给 `Deliver` | 把接收数据报理解为已经执行了业务回调。 |
| worker 的调度栈 | 选择任务、执行回调、更新等待、切换协程 | 在回调里做阻塞 I/O 或等待同一 worker 的其他任务。 |
| 阻塞线程池线程 | 执行 `CoroutineContext::RunBlocking` 提交的外部函数 | 直接访问协程上下文、Fiber/Cell/Actor 状态，或在其中重入 `ActorSystem::Start/Stop`。 |
| 可靠性 Actor 专属调度线程 | 运行内置可靠性 Actor 的生命周期，按配置周期发探测、处理应答并记录首次超时 | 用后台扫描线程、`IsAlive` 或业务 Worker 定时器代替；在日志回调或 TLS 析构中直接启停系统，或依赖线程自 join。 |
| 同一个 worker 上的协程栈 | 执行业务函数，在 `Await` 让出执行权 | 认为挂起期间 Actor 成员仍保持原值，或把当前上下文传给别的协程。 |

`currentCell`、`currentFiber`、`workerThread`、`blockingThread` 和 `watchdogThread` 是线程局部变量。前者让 C++ 发送路径知道当前来源 Actor，第二个用来校验 `CoroutineContext` 的归属，`workerThread` 让运行库拒绝 worker 内部的同步调用和系统启停，`blockingThread` 和 `watchdogThread` 分别让运行库拒绝阻塞线程池线程、看门狗调度线程在正常运行期间重入系统启停，并在线程退出清理与线程局部对象析构期间保持有效。worker 调用 `ArCall` 会得到 `ArWouldDeadlock`，worker、阻塞线程池线程或看门狗调度线程（包括看门狗日志回调所在线程）在正常运行期间调用系统级 `Start` 或 `Stop` 会抛出 `std::logic_error`；系统停机过程中的停机线程、运行时线程（含看门狗调度线程）、清理或析构回调重入 `Stop` 会被安全忽略，避免等待自身或线程自 join，重入 `Start` 仍抛出 `std::logic_error`。看门狗日志回调不是开放启停的入口，若需要检查该拒绝契约，应在回调调用侧捕获预期的 `std::logic_error`，不要把违约调用当作未捕获异常处理。

## 2. 调度循环如何选任务

打开 [worker.cpp](../src/worker.cpp)，按 `Run → Select → Scan → Inspect → NextTask` 读。以下判断是针对当前扫描到的一个 Cell。先看是否请求停止，再看是否需要执行启动回调，最后判断是否可空闲回收。只有正常运行的 Cell 进入 `NextTask`。

```mermaid
flowchart TB
    A["持锁扫描当前 Cell"] --> B{"Inspect"}
    B -->|已停止或应回收| StopTask["Stop"]
    B -->|待启动| StartTask["Start"]
    B -->|正常运行| E{"NextTask"}
    E -->|定时器已到期| TimerTask["Timer"]
    E -->|协程或消息就绪| Work["Resume 或 Message"]
    E -->|暂无工作| Next["记录唤醒时间<br/>继续扫描"]
    StopTask --> Run["解锁后执行一个任务"]
    StartTask --> Run
    TimerTask --> Run
    Work --> Run
```

- **跨 Actor**　选中的 Cell 通常被移到列表末尾，关闭任务则从列表移除。每轮只执行一个任务。整个列表都没有可运行工作时，worker 在条件变量上等待通知或最早截止时间。
- **同一 Actor 内**　已到期的定时器优先。就绪队列和邮箱都非空时，`preferMessage` 使两类工作交替获得机会。消息按邮箱入队顺序取出，协程按就绪队列顺序恢复。
- **时间语义**　定时器依赖 `steady_clock`，没有单独的定时线程。业务函数持续占用 worker 时，截止时间可以先过去，回调和协程要等线程重新进入调度循环才能推进。已入队的回复也可能输给到期定时器。

### 哪些数据受同一把锁保护

| 同步方式 | 保护对象 | 设计影响 |
|---|---|---|
| `lifecycle` 互斥量 | 系统启动、关闭的串行化 | 禁止 worker 自己发起会等待 worker 退出的操作。 |
| `running` 的原子读写 | 当前 `shared_ptr<Engine>` 的发布和获取 | 引擎对象还活着时也可能正在停止。`IsRunning()` 不能保证下一次发送成功。 |
| `Engine::mutex` | 注册表、worker 列表、邮箱、空闲时间、停止状态、在途调用 | 本地 `Deliver` 在进入这把锁之前复制负载。远程发送在锁内检查运行状态并用非阻塞 `sendmsg` 发送。 |
| worker 线程独占执行 | 同一 Cell 的业务回调、协程队列、等待树 | 调度时解锁后再执行用户代码。不同 worker 共享的业务对象仍需自行同步。 |
| `PayloadPool::mutex` | 各尺寸档的缓存列表 | `MessagePtr` 最后一次释放可以发生在其他线程。 |

`changed.wait` 和 `wait_until` 睡眠时会释放相应的锁，醒来后重新检查条件。`Worker::changed` 用来通知某个 worker 有工作，`Pending::changed` 只用来通知对应的外部调用者。

### 看门狗控制任务如何进入调度

`Config::watchdogInterval` 大于 0 时，`Engine::Start` 在 `running` 发布前内部引导独立可靠性 Actor 并等待其就绪，不经过公开注册与寻址；调度线程按 `steady_clock` 到期点先结算上一轮未决目标，再获取新一轮目标。内部探针、应答与应答事件队列均有界。`Engine::WatchdogEnqueueRound` 在 `Engine::mutex` 内从 `instances` 筛选有效业务 Actor，把每目标至多一条的 `WatchdogProbe` 放入 `Cell` 的独立控制槽；目标 Worker 在 `NextTask` 中以公平轮换选中 `Task::Watchdog`，在目标 `Cell` 的调度上下文中由 `Cell::RespondWatchdog` 默认回应，不调用业务 `OnMessage`、不更新等待或空闲回收 `lastMessage`。完成通知与应答经内部事件队列交给可靠性 Actor，由它按系统世代、Actor 实例编号、轮次和实际应答时间与截止仲裁；首次超时在锁外写 `Warn` 日志。响应时间戳与事件入队在事件队列锁内线性化，`Watchdog::WaitForWork` 在同一把锁内切出当前已入队事件并判定本轮是否到期，`Watchdog::Run` 先处理该批事件再在到期标记下结算，因此截止前已入队的按时响应不会被跨截止处理误判为超时，截止切点之后才到达的应答不能消除超时，持续事件流量也最多延迟一个批次而不会饿死到期判定。目标退出或关闭时撤销对应待决项；系统停止先清理探测并回收可靠性调度线程，重启更换系统世代且不残留旧状态。看门狗不占用业务 Actor/Worker/协程限额或既有统计。

## 3. 从一行 Await 看切栈

```mermaid
sequenceDiagram
    participant W as Worker 调度栈
    participant O as Order 协程栈
    participant S as Services 回调
    W->>O: ResumeOne，切入订单栈
    O->>O: Send(Query)，得到请求编号
    O->>O: 建立 Message 和 Timer 的 Any 等待树
    O-->>W: 尚未就绪，Suspend
    W->>S: 分发 Query
    S-->>W: 启动服务协程后返回
    W->>W: 服务协程到期，Reply 入订单邮箱
    W->>W: UpdateWaits 唤醒订单，再执行 OnMessage
    W->>O: 下一次 Resume，Await 返回
    O-->>W: 收到结果后继续执行或结束
```

图里三栏都可以在同一条线程上。服务协程的短定时等待为便于阅读合并为一步。重点观察 [fiber.cpp](../src/fiber.cpp) 里的五次状态变化。

1. `Actor::Start` 或 `CoroutineContext::Spawn` 调用 `Cell::Launch`。`Stack` 映射栈空间，`makecontext` 设置第一次进入的函数，编号进入 `ready` 队尾。此时业务函数尚未执行。
2. `ResumeOne` 把队首节点从 `ready` 移到 `parked`，再调用 `Resume`。所以 `parked` 含有正在执行的协程，不能直接把其长度当作睡眠任务数。
3. `Await` 在切换前调用一次 `WaitNode::Update`。若子任务已经结束或定时器已到，直接返回。否则保存等待树，`swapcontext` 回到调度栈。函数的局部对象继续存活。
4. 消息、定时器或子协程完成触发更新。等待树完成时，`Wake` 用 `list::splice` 把原节点移回 `ready`，避免唤醒阶段重新分配队列节点。业务代码等下一次调度才会继续。
5. 业务函数返回或异常展开后，`Fiber::Enter` 置完成标志并切回调度栈。`Finish` 交付结果，随后 `ResumeOne` 删除协程，`Stack` 析构并解除映射。协程不会在自己仍在使用的栈上释放那块内存。

### 切栈时 ASan 在跟踪什么

有栈协程切换时，同一条操作系统线程会先后使用不同的栈。只给编译器加上地址消毒选项，还需要让 ASan 知道当前栈的边界。

- 进入 `swapcontext` 前，`Switch` 调用 `__sanitizer_start_switch_fiber`，传入目标栈的起点和大小，并为可恢复的上下文保存 ASan 的 fake stack。它用于跟踪函数返回后的栈访问。
- 第一次进入新栈时，`Fiber::Enter` 调用 `__sanitizer_finish_switch_fiber` 并取得调度栈的边界。恢复已有上下文时，执行点回到先前的 `swapcontext` 之后，由 `Switch` 完成对应通知。
- 永久退出时，`finalExit` 让代码把空指针传给保存参数，告知 ASan 该栈不再恢复。实际映射仍由调度栈上的析构路径释放。

[asan_fiber.cpp](../tests/asan_fiber.cpp) 在切换前后同时检查局部数组内容、地址红区和线程身份。GCC ASan 对 `makecontext/swapcontext` 支持有限，测试日志会保留这项警告。

### 为什么可以先 Send 再 Await

在当前 Actor 的协程里连续调用这两个函数，中间没有让出执行权。即使另一个 worker 已把回复放进邮箱，当前 Actor 也要等这个协程让出之后才能分发回复。此时等待树已经安装。

若在两者之间先等待另一个事件，情况就不同了。回复可能在那次挂起期间被分发。`Worker::Execute` 对消息先执行 `UpdateWaits`，再调用 `OnMessage`。所有**已经登记且匹配**的等待者都有机会收到同一条消息，业务回调也会看到它。框架不回放历史消息。把同一笔业务处理同时放进等待者和回调可能重复记账。

## 4. 取消、异常和对象生存期

```mermaid
stateDiagram-v2
    [*] --> Ready : Launch
    Ready --> Running : Resume
    Running --> Waiting : Await 未就绪
    Waiting --> Ready : 条件满足或请求取消
    Running --> Finished : 返回或异常展开
    Finished --> [*] : 调度栈释放协程
```

取消标志与图中的运行状态独立。已就绪的任务也能被标记取消。`Cancel(childId)` 只接受当前协程的直接子任务。任务已经结束或已被取消时返回 `false`。刚启动但还未执行的任务会在进入业务函数前检查取消。

- 父协程结束会取消默认关联的子协程。`CancelDescendants` 利用子编号晚于父编号这一事实，按递增顺序传播请求，避免在小栈上进行深层递归。`DetachedFromParent` 跳过随父取消，Actor 关闭仍然会取消它。
- 已挂起的任务被取消时，`Await` 返回 `WakeReason::Cancelled`。业务代码调用 `ThrowIfCancelled()` 可触发 `OperationCancelled`，通过 RAII 释放资源。若业务选择忽略标志并正常返回，父任务仍可能得到普通完成值。见 [Cooperate](../tests/wait.cpp)。
- `Cancel` 返回只表示请求处理结果。若父任务还要观察子任务清理，继续 `Await(WaitSpec::Child(id))`。父任务自身已经被取消时，新的 `Await` 也会立即报告取消。不要把父任务栈上局部变量的引用留给可能比它活得更久的子任务。
- `Fiber::Execute` 把普通异常放入结果。父任务存在时通过子任务记录读取，父任务已不在或根任务失败时由 `Cell::Report` 通知 `OnCoroutineError`。普通回调异常以编号 0 报告。`OnStart` 抛出异常还会触发停止，`OnStop` 抛出的异常只增加错误计数。
- 同一线程上的 C++ 异常处理状态会影响该线程上的其他协程。在 `catch` 或异常展开中，已就绪的等待可以直接返回，需要挂起的等待会抛出 `std::logic_error`。要延时重试，可在 `catch` 中记录错误，离开异常处理块再 `Await`。

## 5. 空闲回收和系统关闭

```mermaid
stateDiagram-v2
    [*] --> Registered : 注册已完成
    Registered --> Active : OnStart
    Registered --> Stopping : 启动前收到停止请求
    Active --> Stopping : 显式停止、空闲或系统关闭
    Stopping --> Closing : worker 选中 Stop
    Closing --> Removed : 取消协程、OnStop、移除索引
    Removed --> [*]
```

空闲回收同时要求超时配置大于零、邮箱为空、没有存活协程，且 `lastMessage + idleTimeout` 已到。注册、成功入队和重新设置超时都会更新时间基准。协程完成不会重置这个时间，因此一个长任务结束后可能马上回收。只等待一条永远不来的消息会让 Actor 长期存活。

`StopActor` 接受停止请求后，新的投递会被拒绝。已选中的任务可能仍在执行，未分发的邮箱消息会丢弃。`Close` 取消并推进所有协程退出，执行 `OnStop`，然后在锁内处理本地等待者、移除名称和实例索引。`IsAlive() == false` 可能早于名称释放。需要立即同名重建时，应处理短暂的 `ArNameInUse`。

系统停机时，`Engine::Stop` 先标记停止并通知在途调用，再关闭 IPC，通知并等待 worker 退出。`ActorSystem::Stop` 最后清空当前引擎引用。业务回调若永不返回，或协程一直执行且不让出，停机也会等待。阻塞线程池在停机时拒绝新任务、取消待执行任务，并等待在途外部调用返回后回收线程；永久阻塞的外部调用同样会拖住停机。排查时先检查这个 worker 当前的业务栈。

**实践提示**　串行回调可以避免同一 Actor 两个回调同时写成员，但不能保证跨越 `Await` 的整段业务原子执行。例如扣减库存前先等待付款，恢复后要重新核对订单版本和库存。跨越挂起点持有普通互斥量还可能让下一次回调阻塞同一个 worker。

[← 开发视图](02-development.md) · [返回总览](README.md) · [下一篇　物理视图 →](04-physical.md)
