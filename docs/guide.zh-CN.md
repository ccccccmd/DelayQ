# DelayQ 接入与升级指南

DelayQ 是基于 Redis 的 .NET 延迟队列。下单时可以安排 30 分钟后检查订单，付款后取消检查。若消息已进入 Redis Stream，处理器仍要核对支付状态。

DelayQ 支持 .NET 8、9、10、11。Redis 需为 5.0 或更高版本，支持 Stream、ZSET、Hash 和 Lua。

[中文首页](../README.zh-CN.md) · [订单流程](https://ccccccmd.github.io/DelayQ/zh-CN/#demo) · [架构图](../README.zh-CN.md#工作原理) · [示例程序](../samples/WorkerServiceSample) · [配置定义](../src/DelayQ/DelayQueueOptions.cs) · [基准测试](benchmarks.md)

## 1. 选择部署方式

生产者和 Worker 可以分进程部署。两端的队列名、键前缀、消费组、消息类型和 JSON 配置必须一致。一个物理队列只允许一个消费组，组内可运行多个 Worker 副本。若多个业务都要收到同一事件，分别建队列。

### 注册订单超时队列

在 .NET Worker Service 中同时注册生产者和 Worker。用环境变量 `ConnectionStrings__Redis` 传入连接字符串，避免把凭据写进仓库。

```csharp
using DelayQ;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.MaxConcurrency = 4;
    q.MaxRetries = 3;
    q.ConfigureDefaults(o => o.ConsumerGroup = "orders");
    q.AddQueue<OrderTimeout, OrderTimeoutHandler>(o => o.QueueName = "order-timeout-quickstart");
});
await builder.Build().RunAsync();

public record OrderTimeout(string OrderId);

public sealed class OrderTimeoutHandler(ILogger<OrderTimeoutHandler> logger)
    : IDelayMessageHandler<OrderTimeout>
{
    public Task HandleAsync(DelayMessage<OrderTimeout> message, CancellationToken ct)
    {
        logger.LogInformation("检查订单 {OrderId}，第 {Attempt} 次执行",
            message.Payload.OrderId, message.RetryCount + 1);
        // 重新确认订单尚未支付，再以条件更新实现幂等。
        return Task.CompletedTask;
    }
}
```

每次投递都有独立的异步作用域，处理器可以注入 `Scoped` 服务。实现类需要公开构造函数或已注册的工厂。注入自己的 `IDelayMessageHandler<T>` 会造成循环依赖。装饰器可直接注入实现类。

### 复用 Redis 连接

应用已有不带键的 `IConnectionMultiplexer` 单例时，省略 `UseRedis` 即可复用。

使用 `UseRedis` 时，同一根容器内、同一次 `AddDelayQ` 注册的队列共用一个私有连接。分两次注册，即使连接字符串相同也会各建一个连接。宿主解析默认连接或枚举具名连接时看不到它们。

根容器首次解析生产者、管理接口或 Worker 时建立连接，销毁时释放。首次连接失败可能阻止 Worker 启动。

### 多个消息类型与自动扫描

可用 `q.AddQueue<TMessage, THandler>()` 逐个注册队列，也可用 `q.AddHandlersFromAssemblyContaining<Program>()` 扫描 `Program` 所在程序集。扫描只选公开的处理器类，跳过抽象类和开放泛型，按消息类型注册生产者、Worker 和管理接口。

| 注册方式 | 结果 |
| --- | --- |
| 只扫描程序集 | 默认用消息类型的短名称作为队列名。同一次 `AddDelayQ` 内重复扫描会去重。 |
| 同一次 `AddDelayQ` 内显式注册并扫描 | 显式注册优先，与顺序无关。 |
| 扫描要注册的类型已由旧接口或之前的 `AddDelayQ` 注册 | 整批注册失败。把显式注册和扫描放在同一次调用中。 |
| 同一消息类型有多个处理器 | 扫描无法自动选择。用 `AddQueue` 分别注册，每个队列使用不同的名称。 |

物理队列重名时整批注册失败。显式注册可避开扫描。项目尚未验证完整裁剪和 Native AOT 兼容性。

### 默认值和单队列配置

[Worker 示例](../samples/WorkerServiceSample/Program.cs) 用 [QueueSettings](../samples/WorkerServiceSample/QueueSettings.cs) 读取 [appsettings.json](../samples/WorkerServiceSample/appsettings.json)。请一并复制这个示例类。开发环境默认连接 `localhost:6379`，其他环境需设置 `ConnectionStrings__Redis`。

```csharp
var settings = new DelayQ.Sample.QueueSettings(builder.Configuration);

builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.ConfigureDefaults(settings.Apply);
    q.AddHandlersFromAssemblyContaining<Program>();
});
settings.ValidateMatches();
```

DelayQ 先应用 `q.MaxConcurrency` 和 `q.MaxRetries`，再依次执行 `ConfigureDefaults`，最后执行单队列回调。回调中只修改传入的选项，修改 `q` 会抛异常。各队列可独立修改默认配置传入的 `JsonSerializerOptions` 副本。

示例先绑定 `DelayQ:Defaults`，再按消息类型名覆盖默认值。比如 `DelayQ:Queues:OrderMessage` 对应 `OrderMessage` 类，节内的 `QueueName` 指定 Redis 队列名 `order-timeout`。

| 消息类型 | Redis 队列名 | 每副本并发 | 额外重试次数 |
| --- | --- | ---: | ---: |
| `OrderMessage` | `order-timeout` | 4 | 3 |
| `PaymentReminder` | `PaymentReminder` | 2 | 3 |

每个队列单独限制并发。上例每个副本可同时执行 6 个处理器。10 个队列都设为 4 时，合计可执行 40 个。DelayQ 没有额外的进程级并发上限。

`DelayQ:Defaults` 必填，`DelayQ:Queues` 可省略。沿用默认值时，新增公开处理器即可。未知字段、配置结构错误或没有匹配处理器的配置项会导致示例启动失败。重命名消息类型时，同步修改配置节名并保留原 `QueueName`。重启后配置生效。

### 分进程部署

在各进程的 `AddDelayQ` 中按角色注册。三种方式都提供管理接口。

| 所在进程 | 注册方式 | 获得的能力 |
| --- | --- | --- |
| API | `q.AddProducer<OrderTimeout>()` | 入队、取消 |
| Worker | `q.AddConsumer<OrderTimeout, OrderTimeoutHandler>()` | 调度、消费 |
| 单进程 | `q.AddQueue<OrderTimeout, OrderTimeoutHandler>()` | 入队、取消、调度、消费 |

原有的 `AddDelayQueue(redis, ...)` 使用传入的连接，由调用方释放。如果宿主没有默认连接，这个实例也会成为默认连接。

同一消息类型只有一个生产者时，直接注入 `IDelayQueue<T>` 即可。多个生产者需按队列名注入。下例使用开头注册的 `order-timeout-quickstart`。

```csharp
public sealed class Checkout(
    [FromKeyedServices("order-timeout-quickstart")] IDelayQueue<OrderTimeout> queue)
{
    public Task<string> ScheduleAsync(string orderId) =>
        queue.EnqueueAsync(new OrderTimeout(orderId), TimeSpan.FromMinutes(30), $"timeout-{orderId}");

    public Task<bool> CancelAsync(string orderId) =>
        queue.CancelAsync($"timeout-{orderId}");
}
```

## 2. 投递、取消与重试

DelayQ 按至少一次投递设计。如果进程关单后没来得及向 Redis 确认就退出，其他 Worker 接管后会再次执行处理器。用条件更新、唯一约束或幂等记录避免重复操作。

`EnqueueAsync` 接受相对延时或指定时刻。到期时间按 UTC 毫秒向上取整，各节点要保持时钟同步。实际执行时间还受轮询、积压和并发限制影响。

| 操作 | 结果 |
| --- | --- |
| 同一 `MessageId` 再次入队 | 仍在 ZSET 中时，新时间和内容覆盖旧值。旧消息已进入 Stream 时，两次投递都可能执行。 |
| 调用 `CancelAsync` | 只能取消 ZSET 中的调度。返回 `false` 时需核实业务状态。 |
| 旧消息在新消息入队后才处理完 | Worker 比对原始信封，避免误删新调度。若旧处理器执行失败，旧消息以 `superseded` 原因进入死信。 |
| 重试或手工回放 | 重试沿用原 `DeliveryId`，新入队和回放生成新值。旧版消息允许该字段为空。 |

### 批量入队

批量入队和扫描默认每批最多 200 条，单次脚本最多 1,000 条。`MaxBatchPayloadBytes` 默认 1 MiB，按序列化后的信封大小分批，超限单条独立处理。积压时 Worker 连续扫描。已知下一条消息将在轮询前到期时，Worker 会缩短等待。

`EnqueueBatchAsync` 自动生成消息 ID。中途取消或失败时，已提交的批次仍在 Redis 中，整批重发可能产生重复消息。需要重发时，用 `EnqueueAsync` 逐条指定业务 ID，并让处理器支持幂等。

### 消费和接管

Worker 把到期消息移入 Stream 后唤醒本地读取端。其他副本定期轮询。读取端按剩余并发数取消息，每次交接最多 64 条，也受 `MaxBatchPayloadBytes` 限制。

读取端和处理端使用不同的消费者名称。确认消息前，Worker 核对消费者和投递次数，避免消费组重建后旧处理器误确认新记录。

默认每 20 秒左右续期一次，未确认消息空闲满 60 秒后可被接管。`PelClaimAfter` 要覆盖网络延迟、运行时暂停和续期等待。Worker 检测到租约丢失时会触发取消令牌。处理器应及时响应，避免阻塞取消回调。

每轮接管扫描先固定最大条目 ID，只暂存候选 ID。只有当前并发数低于上限时，Worker 才复核空闲时间并接管。即使 `MaxConcurrency` 为 1，也会交替尝试读取新消息和接管旧消息。扫描间隔按实际经过的时间计算，避免时钟回拨推迟扫描。

### 自定义重试

默认最多重试 3 次，依次等待 5、10、20 秒。断线或进程退出引起的重新投递不增加业务重试次数。重试和回放保留原始 `Payload` 和未知字段。自定义 JSON 契约需保留可读写的调度字段。

下例遇到 `ArgumentException` 就停止重试，其他异常按重试次数计算延时。

```csharp
options.RetryMaxDelay = TimeSpan.FromMinutes(15);
options.UseRetryJitter = true;
options.RetryDelayProvider = (retry, error) =>
    error is ArgumentException ? null : TimeSpan.FromSeconds(10 * retry);
```

`retry` 从 1 开始。延时先封顶，再随机取其 50% 到 100%，所以上例首次重试等待 5 到 10 秒。返回 `null` 直接进入死信。策略抛异常或返回负值时，死信原因是 `retry_policy_error`。

## 3. 观察积压和处理死信

`GetDeadLettersAsync` 按时间从早到晚返回死信。翻页时把最后一条的 `EntryId` 传给 `afterId`，下一页会跳过该条。

```csharp
var admin = provider.GetRequiredKeyedService<IDelayQueueAdmin<OrderTimeout>>("order-timeout-quickstart");
var stats = await admin.GetStatisticsAsync();
var page = await admin.GetDeadLettersAsync(count: 50);
if (page.Count > 0)
{
    var nextPage = await admin.GetDeadLettersAsync(count: 50, afterId: page[^1].EntryId);
}
```

| 指标 | 含义 |
| --- | --- |
| `ScheduledCount` | 仍在等待调度的消息数，含重试 |
| `OverdueCount` | 已到期但仍在 ZSET 中的消息数 |
| `ScheduleLag` | 最早一条调度的逾期时长。尚未到期时为零，ZSET 为空时为 `null` |
| `ReadyCount` | 消费组尚未读取的 Stream 条目数 |
| `PendingCount` | 已读取、尚未确认的条目数 |
| `OldestPendingEntryAge` | 最早一条未确认消息从写入 Stream 至今的时长，包含等待读取的时间 |
| `DeadLetterCount` | 仍保留的死信数 |

`GetStatisticsAsync` 分次读取 Redis，各项计数可能对应不同时间点。连接故障会抛异常。统计未读数时优先用 Redis 7 起提供的 [group lag](https://redis.io/docs/latest/commands/xinfo-groups/)。若取不到该值，Lua 脚本在服务端按固定上界分页计数。积压较多时应降低采集频率。

### 回放和删除

回放和删除都用死信的 `EntryId`。`ReplayAsync(entryId, delay)` 成功时重新入队并删除原死信。同一 `MessageId` 仍有待调度或在途消息、死信已处理或正文无效时，调用返回 `false`。`DeleteDeadLetterAsync(entryId)` 永久删除该条死信。管理接口可见正文，应限制访问。

| 原因 | 处理建议 |
| --- | --- |
| 业务异常类型名、`retry_policy_error` | 修复业务代码或重试策略，回放前核对业务状态。 |
| `superseded` | 旧消息已失效。核对新消息的处理结果，再决定是否回放。 |
| `deserialization_error`、`serialization_error` | 检查序列化选项、自定义转换器、消息类型、消息 ID 和重试次数，修复后再回放。 |
| `missing_payload`、`missing_stream_entry` | 最新在途条目被裁剪时，Worker 会把 Hash 中留存的对应正文写入死信。若无正文，按业务记录核对补偿。 |

### OpenTelemetry

订阅名为 `DelayQ` 的 `Meter` 和 `ActivitySource`。指标只按队列名区分，追踪通过消息信封传递父级标识。

- 计数器包括 `delayq.enqueued`、`delayq.processed`、`delayq.failed`、`delayq.retried`、`delayq.reclaimed` 和 `delayq.dead_letters`。
- `delayq.handler.duration` 记录处理器执行时长。`delayq.schedule.lag` 记录开始处理时距计划执行时间的差值。两个直方图都以秒为单位。

## 4. 升级与运维

从旧版源码升级前，先看 [1.0.0 的不兼容变更](../CHANGELOG.md#breaking-changes)。新旧版本对未确认消息的清理规则不同，**同一队列的新旧 Worker 不能混跑。**

### 升级已有队列

1. 核对键前缀、队列名、消息类型、JSON 配置和消费组，记录未读、未确认和死信数量。队列应独占这些键。Worker 发现其他消费组时会停止处理。
2. 保留 `rdq:<队列名>:` 下的 `delay`、`payloads`、`ready` 和 `dlq`，为新增的 `inflight` Hash 授权。它按 Stream 条目跟踪同一消息 ID 的各次投递，确认后删除对应记录。运行中不要单独清理或裁剪这五个键。
3. 检查服务账号权限、持久化和故障切换配置。为积压和死信预留内存，避免键被淘汰。Worker 逐条删除已确认的消息，不再按长度裁剪。`StreamMaxLength` 和 `ScanLockExpiry` 已不生效。
4. 停掉旧版 Worker，确认原消费组仍在，再启动新版 Worker。若组丢失，Worker 从 `0-0` 重建，旧版留存的已确认消息可能再次投递。
5. 新版 Worker 首次读取或接管旧条目时才补写 `inflight`。处理完旧版的未读和未确认消息后，再开放手工回放。

### 切换 Redis Cluster

启用 `UseClusterHashTag` 后，`rdq:orders:ready` 会变成 `rdq:{orders}:ready`，同一队列的键落在[同一哈希槽](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)。DelayQ 不会复制或删除旧键。

切换前先停写，排空待调度、未读和未确认的消息并处理死信，或迁移全部五个键。所有进程同时切换。回切前也要处理新键上的增量。

### Redis 权限和故障排查

用服务账号验证 ZSET、Hash、Stream 和消费组命令，重点检查 `XPENDING`、`XCLAIM`、`XACK`、`XDEL`、`XINFO` 和 `XGROUP CREATE`。Redis 7 起，脚本可在关键写入前预检权限，旧版本需逐项验证。[Lua 脚本](https://redis.io/docs/latest/develop/programmability/eval-intro/) 执行期间其他命令无法插入，出错时已成功的命令不会回滚。

脚本缓存默认启用，需要 `EVAL`、`EVALSHA` 和 `SCRIPT LOAD` 权限。缓存失效后，StackExchange.Redis 可重新加载脚本。若只允许 `EVAL`，在所有进程设置 `UseScriptCache = false`。应用账号无需清空缓存的权限。

.NET 11 的 [Host.StopAsync 和 RunAsync](https://learn.microsoft.com/dotnet/core/compatibility/extensions/11/ihost-runasync-stopasync-throw-backgroundservice-failure) 可能在停机时重新抛出后台服务异常。保留 Worker 最初的错误日志，便于排查键类型、权限和消费组冲突。

## 5. 本地验证

| 构建环境 | 库和测试目标 | Worker 示例 |
| --- | --- | --- |
| .NET 11 SDK | net8.0、net9.0、net10.0、net11.0 | net11.0 |
| .NET 10 SDK | net8.0、net9.0、net10.0 | net10.0 |

用 .NET 11 SDK 生成包含四个目标框架的发布包。切换 SDK 后重新还原和构建。要跑全套测试，还需安装四个版本的运行时、Docker 和 PowerShell 7.3 或更高版本。

未设置 `DELAYQ_TEST_REDIS_PORT` 时，`dotnet test` 只运行单元测试。不要把该变量指向共享 Redis。`run-redis.ps1` 每次启动一个临时容器，只监听本机随机端口，数据存放在内存文件系统中。脚本退出时停止并删除容器。

```powershell
dotnet build DelayQ.sln -c Release
dotnet test tests/DelayQ.Tests -c Release --no-build
pwsh -File tests/run-redis.ps1 -NoBuild
pwsh -File tests/run-redis.ps1 -NoBuild -Tag 5.0-alpine
pwsh -File tests/run-redis.ps1 -NoBuild -Cluster
pwsh -File tests/run-redis.ps1 -NoBuild -Permissions
pwsh -File tests/run-redis.ps1 -NoBuild -ScriptCache
pwsh -File tests/run-redis.ps1 -NoBuild -ScriptCache -Tag 5.0-alpine
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark -Tag 5.0-alpine
```

默认集成测试覆盖并发扫描、重新调度、续期、宕机接管、测试连接中断、消费组丢失、死信恢复和旧消息兼容。以下模式需要分别运行。

| 参数 | 验证范围 |
| --- | --- |
| `-Cluster` | 用一个持有全部哈希槽的临时节点验证队列键。跨节点迁移和主从切换需要另行演练。 |
| `-Permissions` | 在临时 Redis 7 或更高版本上验证受限账号。 |
| `-ScriptCache` | 核对容器内的随机标记后，通过独立连接清空该实例的脚本缓存。各目标框架串行运行。 |
| `-Benchmark` | 只在当前 SDK 支持的最高目标框架上运行[吞吐量和恢复测试](benchmarks.md)。 |
