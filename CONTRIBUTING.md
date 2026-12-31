# Contributing · 参与开发

Issues and pull requests are welcome in English or Simplified Chinese. Start with a small reproduction. For a change to the public API, Redis keys, defaults or delivery guarantees, describe the migration path before writing the patch.

欢迎用中文或英文提交 Issue 和 PR。报告问题时请附最小复现步骤。若改动涉及公共 API、Redis 键名、默认值或投递语义，请先说明已有队列如何迁移。

## Development · 本地开发

Use the .NET 11 SDK for all four targets. Install the .NET 8, 9, 10 and 11 runtimes to run every test. SDK 10 builds and tests the first three. Start with [the sample](README.md#quick-start) or the [Chinese guide](docs/guide.zh-CN.md).

使用 .NET 11 SDK 构建全部四个目标框架，运行完整测试需要对应的四个运行时。使用 .NET 10 SDK 时只覆盖前三个目标框架。先运行 [Worker 示例](README.zh-CN.md#快速开始)熟悉入队、取消和重试。

```sh
dotnet build DelayQ.sln -c Release -warnaserror
dotnet test tests/DelayQ.Tests -c Release --no-build
pwsh -File tests/run-redis.ps1 -NoBuild
pwsh -File tests/run-redis.ps1 -NoBuild -Tag 5.0-alpine
```

The last two commands need Docker and PowerShell 7.3+. The script starts a disposable Redis container and selects a free local port. Leave `DELAYQ_TEST_REDIS_PORT` unset outside the script. Never run the suite against a shared server.

最后两条命令需要 Docker 和 PowerShell 7.3 或以上版本。脚本会创建临时 Redis 容器，选择本机随机端口，并在结束时清理。不要在脚本外设置 `DELAYQ_TEST_REDIS_PORT`，也不要连接共享 Redis 跑测试。

| Change · 改动 | What to verify · 验证重点 |
| --- | --- |
| Scheduling, retries, recovery · 调度、重试、接管 | Cover both success and interruption. Check for missing or duplicate deliveries. 验证正常和中断路径，核对消息是否丢失或重复。 |
| Lua, ACLs, Cluster · 脚本、权限、集群 | Run the relevant [isolated modes](README.md#build-and-test) separately. 分别运行 `-ScriptCache`、`-Permissions` 或 `-Cluster`。 |
| Throughput · 性能 | Use the [benchmark procedure](docs/benchmarks.md). Report payload size, concurrency, Redis version and both results. 保持测试条件一致，列出调整前后的数据。 |
| Website · 官网 | Run `python site/test_build.py` and check both [local pages](docs/website.md). 验证两种语言、深浅主题和手机布局。 |

## Pull requests · 提交改动

Keep one purpose per PR. Include the commands you ran and any checks you skipped. Document public changes in [both](README.md) [languages](README.zh-CN.md), the [package guide](docs/nuget.md) and [changelog](CHANGELOG.md) as appropriate. Leave generated sites, packages, logs and credentials out of Git.

一次 PR 解决一个问题，写明验证命令和未覆盖的场景。对外行为发生变化时，同步更新相关的中英文说明、NuGet 包文档和版本记录。不要提交构建产物、日志或凭据。

[Conduct · 行为准则](CODE_OF_CONDUCT.md) · [Security · 安全反馈](SECURITY.md) · [Releases · 发布流程](docs/releasing.md)
