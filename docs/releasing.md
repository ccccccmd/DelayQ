# Release process · 发布流程

A normal push builds and tests DelayQ. An annotated `vX.Y.Z` tag creates a GitHub draft after CI passes. A maintainer uploads that package to NuGet.org. A separate manual workflow verifies the public package before publishing the GitHub release.

普通提交只构建和测试。推送带注释的 `vX.Y.Z` 标签，通过 CI 后生成 GitHub 草稿。维护者审核并上传 NuGet.org，最后手动运行工作流，核对线上包并公开 GitHub Release。仓库无需保存 NuGet 密钥。

## 1. Prepare · 准备

Update `Version` in [DelayQ.csproj](../src/DelayQ/DelayQ.csproj), the [changelog](../CHANGELOG.md), [package README](nuget.md) and both [English](../README.md) and [Chinese](../README.zh-CN.md) instructions. Keep one `## X.Y.Z` heading per stable version. Its body becomes the release notes. Include breaking changes, Redis migration steps and compatibility.

同步版本号、版本记录、包说明和中英文指南。每个正式版本只写一个 `## X.Y.Z` 小节，正文会自动提取为发布说明。明确不兼容变更、Redis 迁移顺序和支持范围。

Use a clean checkout with the .NET 11 SDK. Run the [isolated tests](../CONTRIBUTING.md), then verify packaging. The SDK 10 fallback omits the .NET 11 assembly.

使用干净工作区和 .NET 11 SDK，先跑隔离测试，再核对包内容。SDK 10 构建的包缺少 .NET 11 程序集，不能用于发布。

```sh
dotnet build DelayQ.sln -c Release -warnaserror
dotnet pack src/DelayQ/DelayQ.csproj -c Release --no-build -o dist/package -p:RepositoryCommit="$(git rev-parse HEAD)"
python scripts/test_release.py
python scripts/release.py check
```

## 2. Draft · 建立草稿

After [CI](https://github.com/ccccccmd/DelayQ/actions/workflows/ci.yml) passes on `main`, tag that reviewed commit. Substitute the actual version in both commands. Keep main on that commit through publication.

主分支检查通过后，给审核过的提交打带注释的标签。将以下示例中的版本号换成本次版本，只推送该标签。发布完成前保持主分支指向这个提交。

```sh
git tag -a vX.Y.Z -m "DelayQ X.Y.Z"
git push origin refs/tags/vX.Y.Z
```

The tag build tests both Redis versions and the SDK 10 fallback. The draft reuses the .NET 11 package from the Redis 7.4 job. It contains `DelayQ.X.Y.Z.nupkg` and `SHA256SUMS.txt`. Review the notes and download both files. Verify the local SHA-256 against the manifest and the package digest printed by the tag CI job.

标签构建会重新验证两个 Redis 版本及 SDK 10 回退路径。草稿直接使用 Redis 7.4 任务生成的完整包。下载两个附件，用下列命令计算本地包摘要，并与校验文件和标签构建日志逐一核对。检查发布说明、包元数据和四个目标框架。

```powershell
(Get-FileHash ./DelayQ.X.Y.Z.nupkg -Algorithm SHA256).Hash.ToLowerInvariant()
```

## 3. Publish · 正式发布

1. Confirm the package ID, version, owner and source commit. Upload the reviewed draft package via [NuGet.org](https://www.nuget.org/packages/manage/upload). Wait for indexing and test an exact-version install in a clean project.
2. Open [Publish GitHub release](https://github.com/ccccccmd/DelayQ/actions/workflows/publish.yml) on `main`. Enter the tag and the SHA-256 of the downloaded **draft** package. The workflow checks the annotated tag, commit, draft assets and public NuGet contents. It ignores only NuGet's added signature when comparing package entries.
3. Verify [Releases](https://github.com/ccccccmd/DelayQ/releases), the NuGet page and both [website links](website.md). Update installation links in both READMEs for the first public package.

确认包名、版本、归属账号和源提交后，在 NuGet.org 上传审核过的草稿包。等待索引完成，在干净项目中按版本安装。然后在主分支手动运行发布工作流，输入标签和**草稿包**的 SHA-256。NuGet 会加入签名，工作流逐项核对其余内容。完成后检查 GitHub、NuGet 和官网。首次发布后同步更新两份 README 的安装链接。

If NuGet indexing is pending, retry only the manual workflow. A content mismatch requires investigation. Never replace published packages or move a published tag. Ship corrections as a new version.

NuGet 尚未完成索引时，等索引完成再重跑手动工作流。内容不一致时先查明原因。已发布的包和标签保持不变，修复另发新版本。
