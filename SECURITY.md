# Security · 安全反馈

If you suspect a vulnerability, use [GitHub's private reporting form](https://github.com/ccccccmd/DelayQ/security/advisories/new). If the form is unavailable, open an issue requesting a private reporting channel. Keep the vulnerability details out of public issues and pull requests.

发现可能的安全漏洞时，请通过 [GitHub 私密报告](https://github.com/ccccccmd/DelayQ/security/advisories/new)联系维护者。入口不可用时，可在 Issue 中请求开通私密反馈渠道。不要在公开 Issue 或 PR 中描述漏洞细节。

Include the DelayQ version or commit, .NET and Redis versions, deployment mode, affected operation and observed impact. Use synthetic messages and remove connection strings, ACL secrets, raw Redis keys, production payloads and customer identifiers from logs.

请提供 DelayQ 版本或提交号、.NET 和 Redis 版本、部署方式、涉及的操作和实际影响。用虚构数据复现，删除日志里的连接字符串、访问凭据、真实 Redis 键、生产消息和客户标识。

For ordinary bugs such as a reproducible scheduling error with no security impact, use the [bug template](https://github.com/ccccccmd/DelayQ/issues/new?template=bug_report.md).

普通调度错误等不涉及安全风险的问题，请使用[缺陷模板](https://github.com/ccccccmd/DelayQ/issues/new?template=bug_report.md)。
