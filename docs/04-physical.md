# 04　物理视图 · 在一台设备上部署多个进程

[← 进程视图](03-process.md) · [总览](README.md) · [场景视图 →](05-scenarios.md)

这里的部署单位是操作系统进程。每个进程链接运行库、启动自己的系统、拥有独立的地址空间。进程之间通过 Unix 域数据报交换原始字节。目标环境是 Linux/glibc，也支持在 macOS arm64 上开发。已有验证范围见[验收记录](../VERIFICATION.md)。

## 1. 一台设备，两个系统，两个 echo

```mermaid
flowchart TB
    subgraph Device["同一设备 · 相同有效用户和可见目录"]
        subgraph A["进程 A · system = main"]
            CA["C 调用线程"] --> EA["Engine A"]
            EA --> WA["echo"]
            EA <--> TA["收发 A"]
        end
        subgraph B["进程 B · system = peer"]
            TBX["收发 B"] <--> EB["Engine B"]
            EB --> WB["echo"]
        end
        TA -->|请求| BS["peer.sock"]
        BS --> TBX
        TBX -->|回复| AS["main.sock"]
        AS --> TA
    end
```

图中 `main` 和 `peer` 为便于阅读的简名。[ipc.cpp](../tests/ipc.cpp) 在它们后面拼接父进程 PID，使并发测试各用自己的名字。每个系统只绑定一个接收套接字，业务 Actor 不逐个创建套接字。

| 在 A 进程中调用 | 实际目标 | 经过套接字吗 |
|---|---|---|
| `ArAddress{nullptr, "echo"}` | A 的 `echo` | 否 |
| `ArAddress{"main", "echo"}` | 同样是 A 的 `echo` | 否 |
| `ArAddress{"peer", "echo"}` | B 的 `echo` | 是 |
| `system.Find("echo")` | 只查询本地实例 | 否 |

`Config::enableIpc` 默认关闭。需要双向通信时，两个进程都要开启 IPC 并指定各自的系统名。进程可以只有外部 C 调用者而没有业务 Actor，匿名回复仍需要本端的系统和接收线程。

### 在实际设备上要核对什么

1. 目标 C 库提供项目使用的 `ucontext`、线程与内存映射接口。移植到其他 libc、RTOS 或裸机前需重新评估协程和传输实现。
2. 双方能访问同一个 `/tmp/actor17-<有效用户编号>` 目录。服务管理器若为两个进程提供了不同的私有 `/tmp`，即使用户编号相同，也可能互相找不到。
3. 每个进程按自己的资源预算配置 `workerCount`、栈、邮箱和在途请求数。开启 IPC 会再创建一条接收线程。运行库之外的主线程和业务线程另外计算。
4. 先启动被调用系统并注册业务 Actor，再发业务请求。进程已启动、套接字可达和 Actor 已可用是三个不同的时刻。可像 [Parent](../tests/ipc.cpp) 一样，用有截止时间的无副作用请求确认就绪。

## 2. 系统名怎样变成文件路径

[transport.cpp](../src/transport.cpp) 用 `geteuid()` 生成目录名。假设有效用户编号为 1000，系统名为 `peer`。

```text
/tmp/actor17-1000/
├── peer.lock
└── peer.sock
```

```mermaid
flowchart TB
    D["CheckDirectory 核验用户与目录权限"] --> L["Claim 打开锁文件并取得排他锁"]
    L --> P{"套接字路径现状"}
    P -->|不存在| B["bind 并记录文件身份"]
    P -->|已有普通文件| E["拒绝启动并保留文件"]
    P -->|已有套接字| C["尝试连接"]
    C -->|可连接或状态无法确认| E
    C -->|连接被拒且文件身份相同| R["删除残留套接字"]
    R --> B
    B --> T["启动接收线程"]
```

目录按 `0700` 创建，要求由当前有效用户拥有且组和其他用户没有访问权限。锁文件使用 `O_NOFOLLOW`，必须是空的普通文件，`flock` 以非阻塞方式独占。现有空锁文件可以复用，单凭文件存在无法判断系统是否在线。

`Close` 先通知并等待接收线程结束，再核对路径与已记录的设备号、inode，清理仍属于本次绑定的套接字。本次创建的锁文件也会核对身份后再删除。相关测试见 [ExistingFile 和 StaleSocket](../tests/adversarial.cpp)。运行时发现冲突时，先确认占用进程和目录配置，避免手工删除活跃套接字。

## 3. 报文中的地址与数据

[frame.h](../src/frame.h) 对 `sizeof(Header) == 160` 做静态断言。`Transport::Send` 把帧头和负载放入两个 `iovec`，一次 `sendmsg` 发出一条数据报。没有逐字段的序列化或字节序转换。

| 字节偏移 | 字段 | 用途 |
|---|---|---|
| 0–15 | `senderEpoch`、`receiverEpoch` | 两个 64 位系统世代。按名称请求时接收世代为 0。 |
| 16–31 | `sender`、`receiver` | 两个 64 位实例编号。接收编号为 0 时按名称路由，编号 1 是匿名端点。 |
| 32–47 | `id`、`correlation` | 本次发送编号和关联请求编号，各 64 位。 |
| 48–63 | `magic`、`type`、`size`、`reserved` | 四个 32 位字段。签名为 `0x41523101`，长度只包含负载，保留字段必须为 0。 |
| 64–111 | `source[48]` | 源系统名，留出字符串结尾。 |
| 112–159 | `target[48]` | 按名寻址时为目标 Actor 名，定向回复时为空。 |
| 160 起 | 业务负载 | `size` 个字节，允许为空。 |

**目标系统名在哪里？** 发送端用它选择目标 `.sock` 路径。帧头里的 `target` 是目标 Actor 名。回复时原消息已保存来源系统、世代和实例，接收方无须再次按 Actor 名查找。

例如 A 的匿名调用向 B 的 `echo` 发送 `Echo`，从头到尾有两条数据报。下表中的编号仅作示意。

| 字段 | A → B 请求 | B → A 回复 |
|---|---|---|
| 目标路径 | `peer.sock` | `main.sock` |
| `source / target` | `main / echo` | `peer / 空` |
| `senderEpoch / receiverEpoch` | `EA / 0` | `EB / EA` |
| `sender / receiver` | `1 / 0` | `B 的 echo 实例号 / 1` |
| `id / correlation` | `41 / 0` | `9 / 41` |
| `type / size` | `Echo / sizeof(Sample)` | `Response / sizeof(Sample)` |

接收线程一次读取最多 `160 + maxMessageSize + 1` 字节。多出的 1 字节用于让超长数据报露出长度不符。`ValidFrame` 检查签名、实际长度、名称、发送世代、编号、保留字段及路由组合。`Receive` 再比对实际源套接字路径，最后交给 `Deliver` 校验目标世代和实例。

这一设计面向同机、同一用户下相互信任的进程。路径校验不提供加密或对同用户恶意进程的强身份认证。双方必须约定相同的 ABI、字节序、字段宽度和结构体布局。只有 `Header` 长度相同仍不足以保证业务协议兼容。

## 4. 嵌入式预算怎么估

[默认配置](../include/actor_runtime/actor_system.h) 中，`workerCount = 2`，`maxActors = 1024`，`maxFibers = 256`，`maxPendingCalls = 128`。这些上限大多按系统计算，`maxMailboxSize` 单独按每个 Actor 计算。下面算的是映射量或负载量，实际常驻内存还受触页、分配器和业务对象影响。

| 资源 | 估算方法 | 代入默认值 |
|---|---|---|
| 协程栈映射 | 活跃协程数 ×（按页向上取整的栈大小 + 两页保护区） | 4 KiB 页、256 个活跃协程、每栈 256 KiB 时，映射共 66 MiB，含 2 MiB 保护页。 |
| 单个邮箱内的原始负载 | 排队条数 × 每条最大负载 | 256 × 4096 B = 1 MiB。 |
| 全部邮箱都满时的原始负载 | Actor 数 × 单邮箱负载 | 1024 个满邮箱可达 1 GiB。系统并不在启动时一次性预分配这些字节。 |
| 空闲消息缓存 | 每个已使用容量档最多缓存 `cachedBuffersPerSize` 个缓冲区 | 默认每档 4 个，64 至 4096 B 的档位全满，按档位合计约 31.75 KiB。 |
| IPC 接收缓冲区 | 帧头 + 最大负载 + 1 | 开启 IPC 时，默认 4257 B，另有内核套接字缓冲区。 |

**缩小配置的算例**　如果设备同时只需 16 个 Actor，每个邮箱最多 32 条，每条最多 256 B，同时最多 8 个协程，每栈 128 KiB。在 4 KiB 页上，协程栈映射为 `8 × (128 + 8) = 1088 KiB`，全部满邮箱的原始负载为 `16 × 32 × 256 = 128 KiB`。这只是两个分项。还要为 worker 线程栈、消息对象、容器、在途调用、等待树、内核缓冲和业务数据留空间。

- [Stack](../src/fiber.cpp) 支持 64 KiB 到 1 GiB。按实际调用深度和栈上数组测试下限。macOS 在栈顶额外留 64 字节给回溯器。保护页帮助暴露越界，不会自动扩容。
- [PayloadPool](../src/pool.cpp) 按 64 B 到 64 KiB 的 2 次幂分档。缓存量设为 0 仍会分配正在使用的消息。持有旧 `MessagePtr` 和保留子协程结果都可能让内存高于邮箱估算。
- `maxMessageSize` 可设为 1 到 65536 B。双方上限不同时，较大的报文可能在接收端被丢弃。内核数据报限制也会影响实际可发送大小。用目标设备和真实报文做边界测试。
- ASan 构建用于找内存错误，建议另用目标设备上的 Release 构建实测常驻内存和延迟。现有 Linux arm64 结果来自虚拟机。

## 5. 交付语义与排障

| 现象 | 哪一侧先查 | 判断依据 |
|---|---|---|
| 启动返回 `ArNameInUse` | 本进程与同名系统 | 是否已有活跃套接字、锁被占用，或本地注册了同名 Actor。 |
| `ArSystemNotFound` | 发送侧 | 是否启用 IPC、系统名是否正确、对端套接字是否存在且可达。 |
| `ArIpcError` | 发送侧或初始化现场 | 路径权限、锁文件类型、套接字和数据报容量。非阻塞发送失败也可能得到此状态。 |
| 本地 `ArMailboxFull` | 接收 Actor 所在 worker | 邮箱已满。先排查慢回调和流量峰值，再评估容量。 |
| 远程 `ArCall` 超时 | 双方 | 请求可能已执行。看两侧 `droppedMessages`、`callbackErrors` 的变化，并核对请求与回复编号。 |
| 本地 `ArActorStopped` | 目标实例 | 句柄已失效，或尚未回复的实例在截止前结束。远程退出没有对应的直接通知。 |

异步发送成功表示本地已入队或内核已接收数据报。远程接收端找不到 Actor、邮箱已满、帧不合法时，可能仅在接收侧统计丢弃。运行库没有持久化、交付重试和业务去重。对下单、扣款等有副作用的请求，先约定幂等键和结果查询，再设计超时重试。

排查上述现象时可以引入 [log.h](../include/actor_runtime/log.h)：默认 `Warn` 级别会输出目标系统不可达、锁冲突、邮箱满、消息过大、回复丢弃和非法帧等告警；`Log::SetLevel(LogLevel::Debug)` 可打印 `send`、`deliver`、`reply` 与调用结果，`Log::SetHandler` 可把日志转发给已有日志系统并替代默认 `std::cout`。完整的日志点与级别对照见 [DFX 日志](07-dfx.md)。

[← 进程视图](03-process.md) · [返回总览](README.md) · [下一篇　场景视图 →](05-scenarios.md)
