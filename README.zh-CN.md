<p align="center"><a href="https://ccccccmd.github.io/DelayQ/zh-CN/"><img src="delayq-logo.png" width="76" height="76" alt=""></a></p>
<h1 align="center">DelayQ</h1>
<p align="center">基于 Redis 的延迟队列，支持 .NET 8、9、10 和 11。</p>
<p align="center">
  <a href="https://www.nuget.org/packages/DelayQ/"><img src="https://img.shields.io/nuget/v/DelayQ.svg?label=NuGet" alt="NuGet"></a>
  <a href="https://github.com/ccccccmd/DelayQ/actions/workflows/ci.yml"><img src="https://github.com/ccccccmd/DelayQ/actions/workflows/ci.yml/badge.svg?branch=main" alt="DelayQ CI"></a>
</p>
<p align="center">
  <a href="README.md" lang="en">English</a> ·
  <a href="https://ccccccmd.github.io/DelayQ/zh-CN/">官网</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="samples/WorkerServiceSample">Worker 示例</a> ·
  <a href="https://github.com/ccccccmd/DelayQ/releases/tag/v1.0.0">发布说明</a> ·
  <a href="LICENSE">MIT</a>
</p>

下单 30 分钟后检查付款状态。顾客提前付款，就用消息 ID 取消检查。如果处理订单的 Worker 在确认消息前退出，其他 Worker 可以接管。

在[订单流程](https://ccccccmd.github.io/DelayQ/zh-CN/#demo)中对照正常到期、提前付款、失败重试和进程中断四种情况。要连接 Redis 查看实际日志，可以运行 [Worker 示例](#快速开始)。

[多队列注册](#多队列注册) · [投递与恢复](#投递与恢复) · [接入与升级指南](docs/guide.zh-CN.md) · [基准测试](docs/benchmarks.md) · [版本记录](CHANGELOG.md)

## 工作原理

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="diagram/architecture.svg">
  <img src="diagram/architecture.light.svg" width="100%" alt="生产者安排投递，Worker 接管到期或空闲的消息。处理成功后确认消息，失败则重试或移入死信队列。">
</picture>

生产者把消息写入 Redis Hash，把到期时间写入有序集合。消息到期后，Lua 脚本将它移入 Redis Stream。Worker 读取消息，执行处理器，并在成功后确认消息。DelayQ 采用**至少一次投递**，处理器需要保证幂等。

## 快速开始

准备 Docker 和 .NET 10 或 11 SDK，在仓库根目录运行下面的命令。[示例](samples/WorkerServiceSample)直接引用仓库里的项目，使用临时 Redis 容器。

```sh
docker run --rm -d --name delayq-sample -p 127.0.0.1:16379:6379 redis:7.4-alpine
dotnet run --project samples/WorkerServiceSample --no-launch-profile -- --ConnectionStrings:Redis=127.0.0.1:16379
```

看到 `Cancel order-002 → SUCCESS`，说明第二笔订单的检查已取消。搜索 `fail-me` 可以看到前两次处理失败，第三次成功。按 Ctrl+C 停止 Worker，再运行 `docker stop delayq-sample` 清理容器。

### 在应用中注册队列

在 Worker Service 项目目录中安装 [DelayQ 1.0.0](https://www.nuget.org/packages/DelayQ/1.0.0)。从早期源码版本升级前，先看[不兼容变更](CHANGELOG.md#breaking-changes)。

```sh
dotnet add package DelayQ --version 1.0.0
```

用环境变量 `ConnectionStrings__Redis` 传入连接字符串。Redis 需为 5.0 或更高版本，支持 Streams 和 Lua。不同环境使用独立的数据库或键前缀。

```csharp
using DelayQ;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.MaxConcurrency = 4;
    q.MaxRetries = 3;
    q.ConfigureDefaults(o => o.ConsumerGroup = "orders");
    q.AddQueue<OrderTimeout, OrderHandler>(o => o.QueueName = "order-timeout-quickstart");
});

await builder.Build().RunAsync();

public record OrderTimeout(string OrderId);

public sealed class OrderHandler(ILogger<OrderHandler> logger) : IDelayMessageHandler<OrderTimeout>
{
    public Task HandleAsync(DelayMessage<OrderTimeout> message, CancellationToken ct)
    {
        logger.LogInformation("检查订单 {Id}，第 {Attempt} 次执行",
            message.Payload.OrderId, message.RetryCount + 1);
        // 重新检查付款状态，只更新仍未付款的订单。
        return Task.CompletedTask;
    }
}
```

注入 `IDelayQueue<OrderTimeout>`，下例把它命名为 `queue`。下单时保存返回的 ID，收到付款通知后用它取消检查。批量入队适合不需要自定义消息 ID 的场景。

```csharp
string id = await queue.EnqueueAsync(new OrderTimeout("A42"), TimeSpan.FromMinutes(30), "timeout-A42");
// 在付款回调中使用下单时保存的 ID。
bool cancelled = await queue.CancelAsync(id);
await queue.EnqueueBatchAsync([
    (new OrderTimeout("B12"), TimeSpan.FromMinutes(10)),
    (new OrderTimeout("C07"), TimeSpan.FromMinutes(20))
]);
```

## 多队列注册

每种消息都可以单独调用 `AddQueue<TMessage, THandler>()`，也可以扫描程序集。下面的订单队列最多并发执行 4 个处理器，扫描发现的其他队列各自最多执行 2 个。

```csharp
builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.MaxConcurrency = 2;
    q.ConfigureDefaults(o => o.ConsumerGroup = "orders");
    q.AddQueue<OrderTimeout, OrderHandler>(o =>
    {
        o.QueueName = "order-timeout-quickstart";
        o.MaxConcurrency = 4;
    });
    q.AddHandlersFromAssemblyContaining<Program>();
});
```

- 同一次 `AddDelayQ` 中，显式注册优先于扫描，与调用顺序无关。同一消息类型要建多个队列时，逐个显式注册并指定不同的队列名。
- DelayQ 先应用 `MaxConcurrency` 和 `MaxRetries`，再按顺序执行 `ConfigureDefaults`，最后应用单队列设置。并发上限按队列、按进程计算。
- 同一次 `AddDelayQ` 中使用 `UseRedis`，这些队列在同一根容器中共用一个连接。应用已有不带键的 `IConnectionMultiplexer` 单例时，省略 `UseRedis` 即可复用。
- API 和 Worker 分开部署时，分别注册 `AddProducer<TMessage>()` 和 `AddConsumer<TMessage, THandler>()`。两端的队列名、键前缀、消费组和序列化配置要一致。

详见[配置示例](samples/WorkerServiceSample/appsettings.json)、[选项定义](src/DelayQ/DelayQueueOptions.cs)和[完整接入指南](docs/guide.zh-CN.md)。

## 投递与恢复

| 场景 | 处理方式 |
| --- | --- |
| 调整到期时间 | 对仍在等待调度的消息，使用同一消息 ID 再次入队可以替换内容和到期时间。 |
| 顾客提前付款 | `CancelAsync` 只有移除调度时才返回 `true`。消息进入 Stream 后仍可能执行，关单前要再查一次付款状态。 |
| 处理器抛出异常 | 默认等待 5、10、20 秒后重试，沿用原始消息内容和 `DeliveryId`。重试耗尽后进入死信队列。 |
| Worker 意外退出 | 默认每 30 秒检查一次待确认消息。空闲满 60 秒的消息可被接管。正常处理时，Worker 会定期续期。 |
| 重复投递 | 一个物理队列只允许一个消费组。确认前崩溃会导致再次投递，关单时只更新仍待付款的订单。 |
| 批量入队中断 | 之前写入的分块可能已生效。需要安全重试时，逐条入队并提供稳定的业务 ID。 |

通过 `IDelayQueueAdmin<T>` 查询积压、分页查看死信。排除故障并核对业务状态后，再调用 `ReplayAsync` 回放。Redis 持久化、内存淘汰和故障转移策略都会影响消息能否恢复。

## 升级已有队列

升级到 1.0.0 前，**先停掉同一队列的所有旧 Worker**。保留队列名、键前缀、消费组和 JSON 配置。核对 Redis 权限，确认旧的未读和待确认消息处理完毕后再回放死信。迁移前请阅读[不兼容变更](CHANGELOG.md#breaking-changes)和[升级步骤](docs/guide.zh-CN.md#4-升级与运维)。

## 构建与协作

.NET 11 SDK 可以构建全部四个目标框架，.NET 10 SDK 只构建 .NET 8、9 和 10。集成测试使用 Docker 和 PowerShell 7.3 或以上版本。

[本地验证](docs/guide.zh-CN.md#5-本地验证) · [贡献指南](CONTRIBUTING.md) · [行为准则](CODE_OF_CONDUCT.md) · [安全反馈](SECURITY.md) · [官网维护](docs/website.md) · [发布流程](docs/releasing.md)
