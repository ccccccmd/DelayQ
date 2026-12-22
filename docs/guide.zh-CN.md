# DelayQ 接入与升级指南

DelayQ 适合订单超时、预约提醒和延迟补偿。库支持 .NET 8、9、10、11，使用 Redis 5.0 及以上提供的 Stream、ZSET、Hash 和 Lua。

| 构建环境 | 库和测试目标 | Worker 示例 |
| --- | --- | --- |
| .NET 11 SDK | net8.0、net9.0、net10.0、net11.0 | net11.0 |
| .NET 10 SDK | net8.0、net9.0、net10.0 | net10.0 |

生成包含四个目标框架的发布包时使用 .NET 11 SDK。切换 SDK 后重新还原和构建，避免沿用上次的目标文件。

[架构图](../README.md#architecture) · [示例程序](../samples/WorkerServiceSample) · [配置定义](../src/DelayQ/DelayQueueOptions.cs) · [基准测试](benchmarks.md)

## 1. 选择部署方式

所有进程使用同一套队列名、Redis 前缀、消费组名、序列化配置和消息类型。一个物理队列只允许一个业务消费组，组内可以启动多个副本。需要把同一事件投递给不同业务时，为每个业务单独建队列。

在 .NET Worker Service 中设置环境变量 `ConnectionStrings__Redis`，在一次 `AddDelayQ` 调用中注册业务队列。应用已有未指定键的 `IConnectionMultiplexer` 单例时，省略 `UseRedis` 即可复用。

显式调用 `UseRedis` 时，每个根容器为每批队列按需创建并释放一个独立连接。即使连接字符串相同，两次 `AddDelayQ` 也分别创建连接。宿主解析默认连接或枚举具名连接时不会访问这些私有连接。首次解析生产者或启动 Worker 时才会连接 Redis，首次连接失败可能阻止启动。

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

每条消息在独立的异步作用域中执行，Handler 可以注入 scoped 服务。使用有公开构造函数的实现类，也可以提前为实现类注册工厂。不要把 `IDelayMessageHandler<T>` 本身当成实现类型，也不要在 Handler 的构造函数里注入它自己的默认接口。装饰器可以注入具体实现。不要把真实凭据提交到仓库。

### 多个消息类型与自动扫描

每增加一种消息，可以再写一行 `q.AddQueue<TMessage, THandler>()`。业务类型较多时，可以在上面的 `AddDelayQ` 中加入 `q.AddHandlersFromAssemblyContaining<Program>()`。它只扫描标记类型所在程序集的公开 Handler 类，跳过抽象类和开放泛型。发现的每种消息都会注册生产者、消费者和管理接口。

- 扫描默认用消息类型的短名称作为队列名。已有队列要保留原队列名、前缀和消费组，重命名消息类前先固定队列名。
- 在同一次 `AddDelayQ` 调用中，显式注册的消息类型会跳过自动注册，先后顺序不影响优先级。重复扫描相同程序集不会重复启动消费者。
- 如果之前已用旧接口或另一次 `AddDelayQ` 注册同一消息类型，扫描尝试再次注册该类型时会报错。迁移时把相关显式注册与扫描放进同一次调用，避免意外启动额外的消费者。
- 同一消息类型有多个 Handler 时，为所需的每个 Handler 显式指定不同的队列名。无法确定路由或物理队列重名时，整批注册失败。显式注册可以避开程序集扫描，完整的裁剪和 Native AOT 兼容性尚未验证。
- 并发按队列、按副本计算。单个进程里 10 个队列都设为 4，合计最多可同时执行 40 个 Handler。DelayQ 当前没有独立的进程总并发上限。

### 从配置文件读取默认值和例外

[Worker 示例](../samples/WorkerServiceSample/Program.cs)中的 [QueueSettings](../samples/WorkerServiceSample/QueueSettings.cs) 通过宿主自带的配置绑定读取 [appsettings.json](../samples/WorkerServiceSample/appsettings.json)。这个类属于示例，使用下面的代码时请一并复制。开发环境默认连接 `localhost:6379`，其他环境请提供 `ConnectionStrings__Redis`。新增普通队列只需在同一程序集添加一个公开的 Handler。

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

注册时先应用 `q.MaxConcurrency` 和 `q.MaxRetries`，再按声明顺序执行每个 `ConfigureDefaults`，最后应用单队列回调。回调中只修改传入的 `o`，此时再修改 `q` 会报错。默认值提供的 `JsonSerializerOptions` 会在后续覆盖前复制，队列之间可以分别修改序列化选项。

示例只接受 `DelayQ:Defaults` 和可选的 `DelayQ:Queues`，先用消息类型名查找覆盖项，再依次绑定共享配置和覆盖项。出现未知字段、节结构错误或 `Queues` 里有无法匹配的消息类型时，示例会停止启动。重命名消息类型时要同步修改配置的节名，并保留原 `QueueName`。配置变更需要重启应用。

| 消息类型 | Redis 队列名 | 每副本并发 | 额外重试次数 |
| --- | --- | ---: | ---: |
| `OrderMessage` | `order-timeout` | 4 | 3 |
| `PaymentReminder` | `PaymentReminder` | 2 | 3 |

### 分进程部署

在各自的 `AddDelayQ` 中按角色注册，两个进程使用相同的队列配置。原有的单队列扩展方法也可以继续使用。旧版 `AddDelayQueue(redis, ...)` 始终使用传入实例。宿主没有默认连接时，该实例也会成为后续注册使用的默认连接，由提供实例的一方负责释放。

| 所在进程 | 注册方式 | 获得的能力 |
| --- | --- | --- |
| API | `q.AddProducer<OrderTimeout>()` | 入队、取消、管理 |
| Worker | `q.AddConsumer<OrderTimeout, OrderTimeoutHandler>()` | 调度、消费、管理 |
| 单进程 | `q.AddQueue<OrderTimeout, OrderTimeoutHandler>()` | 以上全部 |

同一种消息可注册多个不同名称的队列。只有一个匹配队列时可继续直接注入 `IDelayQueue<T>`。有多个匹配队列时用具名注入。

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

## 2. 明确投递和取消语义

- 入队支持相对延时和绝对时间。按 UTC 毫秒向上取整，各节点应保持时钟同步。实际执行还受轮询、积压和并发限制影响。
- 同一 `MessageId` 在等待调度期间再次入队会替换时间和内容。已转入 Stream 的旧消息仍可能执行。取消只影响尚在 ZSET 中的调度，返回 `false` 需要业务侧重新核实状态。
- 每次新入队产生 `DeliveryId`，业务重试沿用该值，手工回放产生新值。旧版消息允许该值为空。旧任务完成时会比对原始信封，避免误删新消息。
- 按至少一次投递设计。业务已成功、确认前进程中断时可能再次执行。涉及扣款、关单、发送通知等操作时，使用业务唯一约束、条件更新或幂等记录。
- 默认失败后等待 5、10、20 秒，最多重试 3 次。重试和回放只改调度元数据，保留原始 Payload 和未知字段。自定义 JSON 契约需保留可读写的调度字段。基础设施故障不会增加业务重试次数。进程中断后的重新投递与业务重试分开计数。
- 批量入队和扫描默认每批最多 200 条，单次脚本最多 1,000 条。`MaxBatchPayloadBytes` 默认 1 MiB，按序列化后的信封字节数分批，超限单条独立处理。扫描器遇到积压会连续扫描，已知到期时间更早时缩短等待。
- 取消或失败时已提交的块会保留。当前批量 API 自动生成 ID，需要安全重发时请用单条接口指定业务 ID，并让下游支持幂等。

### 消费和接管

同一 Worker 的读取端和处理端使用不同的消费者名称。读取端按空闲并发数取消息，随后分批交接给处理端，每次最多 64 条，也受信封字节软上限约束。每条都要复核所属消费者和投递次数。这样在消费组被删除重建后，原处理器无法确认重建后的记录。本机扫描有结果会唤醒读取端，其他副本仍会定期轮询。

默认空闲 60 秒的 Pending 可被接管，活跃任务约每 20 秒续期。每轮回收固定上界，只暂存候选 ID，在有空闲处理槽时核验空闲时间后再接管。新消息与接管消息共享并发额度，即使仅有一个处理槽也会交替尝试。恢复间隔使用经过时间，避免系统时钟回拨延误扫描。

收到归属变更时，处理器的取消令牌会被触发。处理器应响应取消，并避免长时间阻塞取消回调。将 `PelClaimAfter` 设为足以覆盖网络延迟、运行时暂停和续期等待的时长。业务执行与 Redis 确认无法组成一个事务，仍需业务幂等。

### 自定义重试

可按异常类型停止重试，也可用自定义策略返回固定延时。

```csharp
options.RetryMaxDelay = TimeSpan.FromMinutes(15);
options.UseRetryJitter = true;
options.RetryDelayProvider = (retry, error) =>
    error is ArgumentException ? null : TimeSpan.FromSeconds(10 * retry);
```

`retry` 从 1 开始。返回 `null` 直接进死信。策略自身异常或返回负值时记录 `retry_policy_error`。启用抖动后会在封顶延时的 50%～100% 之间取值。

## 3. 观察积压和处理死信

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
| ScheduledCount | 仍在等待调度的总数，含重试 |
| OverdueCount、ScheduleLag | 已到期仍在 ZSET 的数量、最早一条的逾期时间。空队列的延迟为空 |
| ReadyCount | 消费组尚未读取的 Stream 记录 |
| PendingCount | 已读取、尚未确认的记录 |
| OldestPendingEntryAge | 最早一条 Pending 从写入 Stream 起经过的时间，包含就绪等待，不等于领取后的空闲时间 |
| DeadLetterCount | 仍保留的死信 |

多个指标分次读取，可能看到并发变化。优先使用 Redis 7 起提供的 [group lag](https://redis.io/docs/latest/commands/xinfo-groups/)，不可用时用 Lua 在服务端按固定上界分页计数，避免把历史正文传回客户端。大积压时应降低统计采集频率。连接故障会抛异常。

死信按 Stream 条目 ID 操作，`ReplayAsync(entryId, delay)` 成功时重新入队并删掉原死信。同 ID 有任务、死信已处理或正文无效时返回 `false`。`DeleteDeadLetterAsync(entryId)` 会永久删除该条。管理接口可见正文，应在业务应用中限制访问。

| 原因 | 处理建议 |
| --- | --- |
| 业务异常类型名、`retry_policy_error` | 先修复业务或策略，再核对幂等状态和回放 |
| `superseded` | 旧任务已被替换或已失去当前信封。核对后再决定是否回放 |
| `deserialization_error`、`serialization_error` | 检查序列化选项、自定义转换器、类型、消息 ID 和重试次数，修复后再回放 |
| `missing_payload`、`missing_stream_entry` | 若最新在途记录被裁剪且 Hash 仍有对应正文，回收时保留在死信里。没有正文时请按业务系统核对补偿 |

接入 OpenTelemetry 时同时订阅名为 `DelayQ` 的 Meter 和 ActivitySource。计数器记录 enqueued、processed、failed、retried、reclaimed 和 dead_letters，直方图记录 `delayq.handler.duration` 和 `delayq.schedule.lag`，单位为秒。指标只按队列名区分，追踪通过消息信封传递父级标识。

## 4. 升级与运维

1. 核对现有键名、消息类型、组名、未读数量、Pending 和死信。确认队列使用独立键空间，一个物理队列只供一个组使用。发现其他组会停止处理，避免误删共享记录。
2. 停止旧 Worker，避免新旧清理规则同时执行。默认保留 `rdq:队列名:delay`、`payloads`、`ready` 和 `dlq`。保持原组名。新建组从 `0-0` 开始，若原组丢失，旧版仍保留的已确认历史可能被重放。
3. 为新增的 `rdq:队列名:inflight` Hash 预留权限和内存。它按 Stream 条目跟踪同 ID 的所有在途实例，确认后释放对应记录。旧版已经转入 Stream 的条目在首次领取或接管时补登记。先排空这部分旧未读记录和 Pending，再开放人工回放。禁止在运行中单独清理或裁剪这五个键。
4. 切换 Cluster 时先停写、排空旧调度和 Pending、处置死信，或制定独立的数据迁移方案。所有进程同时启用 `UseClusterHashTag`。键形如 `rdq:{orders}:ready`，同队列各键落在[同一 Slot](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)。切回前同样要处理新键上的增量。库不会自动拷贝或删除旧键。
5. 预留积压与死信所需内存，避免键被淘汰。保证 Redis 持久化和故障切换满足业务要求。旧属性 `StreamMaxLength`、`ScanLockExpiry` 仅为兼容保留。成功确认后按条清理，未处理消息不会按长度裁剪。
6. 确保服务账号能在队列键上执行所需的 ZSET、Hash、Stream、消费组及查询命令，尤其是 `XPENDING`、`XCLAIM`、`XACK`、`XDEL`、`XINFO`、`XGROUP CREATE`。Redis 7 及以上会在关键写入前预检相关权限。旧版本缺少相同的预检能力，上线前要用实际权限验证所有路径。[Lua](https://redis.io/docs/latest/develop/programmability/eval-intro/) 保障执行期间的隔离，运行错误不会自动回滚已经成功的命令。
7. 默认 `UseScriptCache = true`，为脚本授予 `EVAL`、`EVALSHA` 和 `SCRIPT LOAD`。StackExchange.Redis 在服务端脚本缓存失效后可以恢复。若脚本命令只允许 `EVAL`，在所有相关进程中设置 `UseScriptCache = false`。应用账号无需清空脚本缓存的权限。
8. .NET 11 的 [Host.StopAsync 和 RunAsync](https://learn.microsoft.com/dotnet/core/compatibility/extensions/11/ihost-runasync-stopasync-throw-backgroundservice-failure) 可能在停机时重新抛出后台服务异常。保留最初的 Worker 错误信息，排查数据类型、权限和消费组冲突。

## 5. 本地验证

完整测试矩阵需要 .NET 11 SDK、.NET 8、9、10、11 运行时、Docker 和 PowerShell 7.3+。脚本仅使用临时容器的随机本机端口，容器内数据放在内存文件系统，退出时停止并自动删除。不要把测试环境变量指向共享库。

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

没有 `DELAYQ_TEST_REDIS_PORT` 时直接运行 `dotnet test` 只执行独立单元测试。集成测试覆盖并发扫描、重排、续期、宕机接管、主动断开测试自己的连接、组丢失、死信恢复和旧消息。Cluster 检查使用一个持有全部槽的临时节点，跨节点迁移和真实主从切换需要另行演练。

`-Permissions` 在临时 Redis 7 上验证受限账号。`-ScriptCache` 会核对容器内的随机标记，再通过独立连接清空该临时实例的脚本缓存。该模式串行执行各个目标框架，避免互相影响。`-Benchmark` 只跑当前 SDK 支持的最高目标框架。工作负载、统计方法和结果解读见[基准测试说明](benchmarks.md)。
