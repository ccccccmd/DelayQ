# Website · 官网维护

[English](https://ccccccmd.github.io/DelayQ/) · [简体中文](https://ccccccmd.github.io/DelayQ/zh-CN/) · [Pages workflow](../.github/workflows/pages.yml)

Both pages come from [one template](../site/index.html) and the [English](../site/en.json) and [Chinese](../site/zh.json) dictionaries. Edit both dictionaries together. Keep each translation key unique and reuse a key when the same text appears twice. The interactive demo runs entirely in the browser. The site serves its fonts, scripts and logo locally.

中英文页面共用一份模板。改文案时一起更新两份词条，重复文字复用同一个键。官网只在浏览器里模拟消息投递，不访问 Redis。字体、脚本和原始 Logo 随站点发布。[第三方许可](../site/assets/NOTICE.txt)随资源一起保留。

## Local preview · 本地预览

Use Python 3.11+ from the repository root. No package installation is required.

在仓库根目录运行以下命令，使用 Python 3.11 或以上版本，无需安装额外依赖。

```sh
python site/test_build.py
python site/build.py
python -m http.server 8000 --bind 127.0.0.1 --directory dist
```

Visit [English](http://127.0.0.1:8000/site/) and [简体中文](http://127.0.0.1:8000/site/zh-CN/). Serving the parent directory catches broken links under a project path. Generated files stay in `dist/site/`.

启动后打开上面两个地址。使用子目录可以提前发现路径问题。构建结果位于 `dist/site/`，无需提交。

- Switch languages in the middle of a retry. The timer, selected code and theme should stay put. 播放失败重试时切换语言，检查倒计时、代码页签和主题。
- Check all four scenarios, copy a snippet and follow the docs links. 试用四种演示场景，复制代码，检查文档链接。
- Check the ink animation on desktop and mobile in both themes. Pause it and try reduced motion. 检查墨色流沙在桌面端和手机端的深浅主题、暂停和减少动态效果。

## Deployment · 部署

The repository uses **Settings → Pages → GitHub Actions**. A pull request affecting `site/`, the logo or the Pages workflow builds both languages. A push to `main` with those changes deploys only `dist/site/` to the `github-pages` environment. Use [Actions → Pages](https://github.com/ccccccmd/DelayQ/actions/workflows/pages.yml) to rebuild the current main branch. To roll back, revert the website change on main and check both URLs.

仓库已选择 GitHub Actions 作为 Pages 来源。修改官网、Logo 或部署工作流的 PR 只构建和检查。合入 `main` 后只发布 `dist/site/`。需要重新部署时在 Pages 工作流选择 `main` 手动运行。回滚时在主分支还原相关改动，再检查中英文入口。
