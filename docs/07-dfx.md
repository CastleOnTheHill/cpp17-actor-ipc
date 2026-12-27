# 07　DFX 日志 · 分级记录与日志后端接入

[← 动手实验](06-lab.md) · [总览](README.md) · [仓库首页](../README.md)

运行库在系统生命周期、Actor 调度、消息路由、协程等待、IPC 收发和错误路径上提供统一的 DFX 日志，不引入第三方依赖。所有日志最终都经过 [log.h](../include/actor_runtime/log.h) 中的 `Log::Write`，由它按级别过滤并选择输出目的：默认写入 `std::cout`，也可以注册回调接入已有日志系统；注册非空回调后，`std::cout` 不再收到日志。

## 1. 日志接口和级别

```mermaid
flowchart LR
    A["关键路径<br/>detail::LogLine"] --> W["Log::Write(level, message)"]
    W --> F{"level >= 阈值？"}
    F -->|否| D["丢弃，不调用输出端"]
    F -->|是| H{"已设置 LogHandler？"}
    H -->|是| C["调用回调<br/>不再写 std::cout"]
    H -->|否| O["std::cout 输出<br/>[LEVEL] message"]
```

| 接口 | 行为 |
|---|---|
| `Log::SetLevel(LogLevel)` / `Log::GetLevel()` | 设置和读取全局阈值，默认 `LogLevel::Warn`。阈值原子读写，可在运行期间从任意线程调整。 |
| `Log::IsEnabled(LogLevel)` | 判断某级别是否达到阈值，调用点可据此跳过昂贵的字段计算。 |
| `Log::SetHandler(LogHandler)` | 注册 `std::function<void(LogLevel, std::string_view)>`。非空回调完全替代 `std::cout`；传入空 `LogHandler{}` 恢复默认 `std::cout`。 |
| `Log::Write(LogLevel, std::string_view)` | 唯一的日志输出入口。先过滤级别，再写回调或 `std::cout`；任何内部异常都不会向外传播。 |
| `Log::LevelName(LogLevel)` | 返回 `DEBUG`、`INFO`、`WARN`、`ERROR`、`FATAL`；非法值返回 `UNKNOWN`。 |

| 级别 | 含义 | 典型事件 |
|---|---|---|
| `Debug` | 详细追踪，默认关闭 | 消息发送/投递/回复、调用完成或失败、协程取消、worker 线程启停、参数与配置校验失败、等待表达式非法 |
| `Info` | 正常生命周期 | 系统启动/停止、Actor 注册/启动/停止、IPC 开始监听、残留套接字清理 |
| `Warn` | 可恢复异常或资源压力 | 目标系统不可达、邮箱满、消息过大、回复被丢弃、在途调用/协程/Actor 数量达到上限、锁冲突、非法数据报、`setsockopt` 失败 |
| `Error` | 运行错误或关键失败 | 系统启动失败、回调/`OnCoroutineError`/`OnStop` 抛异常、IPC 创建/绑定/发送失败、目录或锁文件非法、协程栈映射失败、C API 未预期异常 |
| `Fatal` | 不可恢复的不变量破坏，通常紧接 `std::terminate()` | `swapcontext` 失败、协程永久退出后再次进入、worker 在无任务状态下被调度 |

`Fatal` 只表示最高严重级别，`Log::Write` 本身不会中止进程；终止行为由具体调用点决定（当前这些点在打印后调用 `std::terminate()`）。

默认 `std::cout` 输出格式为 `[LEVEL] message`，每条日志刷新输出流。默认阈值是 `Warn`，所以正常运行不产生日志，异常路径会在 stdout 给出提示。需要观察生命周期时打开 `Info`，排查消息流时打开 `Debug`：

```cpp
#include "actor_runtime/log.h"

int main() {
    actor_runtime::Log::SetLevel(actor_runtime::LogLevel::Info);
    // ...
}
```

### 接入其他日志系统

```cpp
#include "actor_runtime/log.h"

actor_runtime::Log::SetLevel(actor_runtime::LogLevel::Info);
actor_runtime::Log::SetHandler([](actor_runtime::LogLevel level, std::string_view message) {
    // 回调可能在任意线程执行，应转发给线程安全的日志后端。
    MyLogger.Write(actor_runtime::Log::LevelName(level), message);
});
```

- 设置非空回调后，运行库不再写入 `std::cout`；调用 `Log::SetHandler({})` 恢复默认行为。
- 回调在调用线程同步执行，并被内部锁串行化；同线程递归记录是允许的。不要保留 `message` 的视图，它只在回调期间有效。
- 不要在回调中调用会获取运行库内部锁的接口或执行阻塞操作，回调应尽快把日志转交给业务日志后端。看门狗超时日志回调运行在可靠性调度线程上；按运行库线程启停契约，正常运行期间在回调内直接调用 `ActorSystem::Start` 或 `ActorSystem::Stop` 属于违约用法，会抛出 `std::logic_error`，应在调用侧捕获预期拒绝异常而非依赖未捕获异常，不要把它当作系统启停入口；系统停机进行中重入 `Stop` 按运行时线程契约安全返回。
- 回调抛出的异常会被 `Log::Write` 吞掉，不影响业务线程和调度流程。系统停机期间看门狗调度线程的 TLS 析构重入 `ActorSystem::Stop` 由线程身份契约安全忽略，不会与外层停机形成自 join；其余 TLS 析构仍不应启停系统。

## 2. 日志点与级别

### 系统与生命周期

| 位置 | 事件与字段 | 级别 |
|---|---|---|
| [system.cpp](../src/system.cpp) `ActorSystem::Start` | `system started name=... workers=... ipc=0\|1` | `Info` |
| `ActorSystem::Start` | `system start failed: ...`（包含 IPC 监听等启动异常文本） | `Error` |
| `ActorSystem::Stop` | `system stopping name=...`、`system stopped name=...` | `Info` |
| `Engine::Register` | `actor registered name=... id=...` | `Info` |
| `Engine::AssignIdentity` | `actor name in use name=...` | `Warn` |
| `Engine::Register` | `actor limit reached limit=...` | `Warn` |
| [watchdog.cpp](../src/watchdog.cpp) `WatchdogActor::SettleRound` | `watchdog timeout system=... epoch=... actor=... id=... round=... timeoutMs=... overdueMs=...`（每目标每轮首次超时，锁外记录） | `Warn` |
| `Validate`、`CheckTimeout`、`AssignIdentity`、`Register` | 非法系统名、worker/栈配置、`maxMessageSize`、超时、Actor 名或过期实例 | `Debug` |
| `Engine::Configure` | 空闲超时更新 `timeoutMs=...`、停止请求 `name=... id=...` | `Debug` |
| `EnsureExitCleanup` | `atexit cleanup registration failed` | `Warn` |

### 调度看门狗

`WatchdogActor::SettleRound` 在应答期限到达且目标仍未按时应答时记录一次 `Warn`：字段包括系统名 `system`、系统世代 `epoch`、目标 Actor 名称 `actor` 与实例编号 `id`、轮次 `round`、配置周期 `timeoutMs` 以及超时量 `overdueMs`。只记录一次，不杀进程、不重启 Actor、不改变生命周期；共享 Worker 卡住可能引发多个目标的告警，不能仅据此判断根因。日志在释放运行时锁后写出；调度器内部异常不会传播到业务线程，启动阶段异常会使系统启动失败并回滚。

### Worker 与异常上报

| 位置 | 事件与字段 | 级别 |
|---|---|---|
| [worker.cpp](../src/worker.cpp) `Worker::Execute` | `actor started name=... id=...`（`OnStart` 正常返回后） | `Info` |
| `Worker::Close` | `actor stopping name=... id=... reason=explicit\|idle\|shutdown` | `Info` |
| `Cell::Report` | `actor callback error name=... fiber=... error=...` | `Error` |
| `Cell::Report` | `OnCoroutineError failed name=... fiber=... error=...` | `Error` |
| `Worker::Close` | `OnStop failed name=... error=...` | `Error` |
| `Worker::Run` | `worker started thread=...`、`worker stopped thread=...` | `Debug` |
| `Worker::Execute` | `worker selected no task; terminating` | `Fatal` |

### 消息与同步调用

| 位置 | 事件与字段 | 级别 |
|---|---|---|
| [message.cpp](../src/message.cpp) `Engine::Send` | `send id=... type=... size=... target=system/actor` | `Debug` |
| `Engine::Deliver` | `deliver id=... type=... name=...`（入队成功后） | `Debug` |
| `Engine::ReplyToCaller` | `reply accepted correlation=...` | `Debug` |
| `Engine::Call` | `call completed correlation=... type=...`、`call failed correlation=... stopped=...` | `Debug` |
| `Engine::FailCalls` | `call interrupted target actor=... correlation=...` | `Debug` |
| `Engine::Resolve` | `actor not found name=...`、`actor stopped id=... name=...` | `Debug` |
| `Engine::RoutePacket` | 目标 Actor 名非法、本地判定目标系统不可达 | `Debug` |
| `Message::ReplyBytes` | 无来源回复、旧世代回复 | `Debug` |
| `Engine::CheckPayloadSize` | `message too large size=... limit=...` | `Warn` |
| `Engine::Deliver` | `mailbox full name=... limit=...` | `Warn` |
| `Engine::Deliver` | `stale target epoch dropped id=... name=...` | `Warn` |
| `Engine::ReplyToCaller` | `reply dropped correlation=...`（无等待者、已停止、重复或超时） | `Warn` |
| `Engine::Call` | `pending call limit reached limit=...` | `Warn` |

### 协程与等待

| 位置 | 事件与字段 | 级别 |
|---|---|---|
| [fiber.cpp](../src/fiber.cpp) `Fiber::RequestCancel` | `fiber cancelled actor=... fiber=...` | `Debug` |
| `Cell::Launch` | `fiber limit reached limit=...` | `Warn` |
| `Stack::Stack` | `fiber stack mmap failed size=...`、`fiber stack mprotect failed size=... errno=...` | `Error` |
| `Fiber::Fiber` | `getcontext failed errno=...` | `Error` |
| `Switch` | `swapcontext failed errno=...` | `Fatal` |
| `Fiber::Enter` | `fiber resumed after permanent exit` | `Fatal` |
| [wait.cpp](../src/wait.cpp) `WaitSpec`、`WaitNode` | 空组合、超过最大深度、未知子协程 | `Debug` |

### IPC 与 C 接口

| 位置 | 事件与字段 | 级别 |
|---|---|---|
| [transport.cpp](../src/transport.cpp) `Transport::Listen` | `ipc listening system=... path=...` | `Info` |
| `RemoveStaleSocket` | `ipc stale socket removed path=...` | `Info` |
| `Claim` | `ipc lock file invalid path=...`、`ipc lock busy path=...` | `Warn` |
| `RemoveStaleSocket` | `ipc path exists and is not a socket path=...`、`ipc socket already in use path=...` | `Warn` |
| `SetBuffer` | `ipc setsockopt failed option=... errno=...` | `Warn` |
| `Transport::Send` | `ipc target unreachable system=... errno=...` | `Warn` |
| `Transport::Receive` | `ipc recvfrom failed errno=...`、`ipc datagram too short bytes=...`、`ipc frame invalid bytes=... magic=... type=...`、`ipc source path mismatch source=...` | `Warn` |
| `Transport::Close` | `ipc socket cleanup failed path=... errno=...` | `Warn` |
| `Transport::Listen` 与相关辅助函数 | 锁打开失败、目录非法、socket 创建/`fcntl`/`bind`/`lstat` 失败、残留套接字清理失败、IPC 发送失败（非目标不可达） | `Error` |
| `Address` | `ipc path too long bytes=...` | `Debug` |
| [c_api.cpp](../src/c_api.cpp) `ArCall` | worker 线程调用被拒绝、响应缓冲区非法 | `Debug` |
| `Guard` | `C API error status=... message=...`（`RuntimeError`） | `Debug` |
| `Guard` | `C API unexpected error`（未知异常转 `ArInternalError`） | `Error` |

## 3. 排障时的使用方式

- **系统无法启动**：默认级别下先看 `ipc lock busy`、`ipc path exists and is not a socket`、`ipc lock open failed` 与 `system start failed`。配置校验细节需要 `Debug`。
- **跨进程请求超时**：打开 `Debug`，按 `send` → `deliver` → `reply accepted` 或 `call failed` 追踪 `id` 与 `correlation`；默认 `Warn` 下可先检查 `ipc target unreachable`、`ipc frame invalid`、`mailbox full`、`message too large` 和 `reply dropped`。
- **回调或协程异常**：`Error` 级别会记录 `actor callback error`，以及 `OnCoroutineError`、`OnStop` 自身抛出的二次异常。业务子协程被父协程捕获的结果仍由等待树处理，不经过这里。
- **Actor 不退或过早回收**：用 `Info` 观察 `actor registered`、`actor started`、`actor stopping`，结合 `reason=explicit|idle|shutdown` 区分主动停止、空闲回收和系统关闭；worker 线程进出使用 `Debug` 的 `worker started/stopped`。
- **进程濒临终止**：`Fatal` 是 `terminate` 前最后一条运行库日志，用于定位切栈或调度不变量问题。
- 日志与 `ActorSystem::Stats()` 的计数器互补：日志给出事件上下文，计数器适合做趋势和健康检查。

## 4. 实现约定与测试

- 看门狗调度线程通过 `watchdogThread` 加入运行时线程启停防护：调度线程从入口到 TLS 析构保持身份，正常运行时拒绝 `Start`/`Stop`，外部停机 `StoppingScope` 生效期间安全忽略 `Stop` 重入，切断线程与外部停机线程的 join 循环。
- [src/log.cpp](../src/log.cpp) 用函数内静态对象保存全局阈值、锁和回调，并有意不释放日志状态，保证 `atexit` 和静态析构期间仍可记录日志。
- 写日志在任意线程安全；判断级别、写默认流和调用回调都由日志模块串行化，递归回调使用递归锁避免同线程自锁。
- `Log::Write` 在锁内对当前回调保存 `shared_ptr` 快照：回调中注销或替换自身不会提前销毁正在执行的闭包，旧闭包在回调返回后才释放，后续日志使用新的回调或恢复 `std::cout`。
- 错误处理路径使用内部 `detail::LogSafe`：先判断级别，再把异常文本提取、格式化和输出全部放进不抛异常的辅助函数，日志构造失败（例如 `std::bad_alloc`）不会改变原有的异常上报、`OnCoroutineError` 调用和清理流程。
- 关闭的级别不会格式化内部流，也不会调用回调或写 `std::cout`。
- 清理路径中明确忽略的返回值只保留在无法恢复的收尾动作（如 `CloseQuietly` 的 `close`、`Unmap` 的 `munmap`、`ReleaseLock` 的 `unlink`），并通过注释说明原因；可能影响行为或可观测的返回值会检查并转为日志或异常，例如 `setsockopt`、socket 清理、`atexit` 注册和测试中的 `close`。
- [tests/logging.cpp](../tests/logging.cpp) 作为 CTest 的 `logging` 用例，覆盖级别阈值与名称、默认 `std::cout` 输出、回调替换与恢复、回调异常吞噬、同线程重入、多线程并发、运行库 `Info` 生命周期日志，以及回调自行注销/替换和回调、`OnCoroutineError`、`OnStop` 异常路径下的日志分配失败注入。

[← 动手实验](06-lab.md) · [总览](README.md) · [仓库首页](../README.md)
