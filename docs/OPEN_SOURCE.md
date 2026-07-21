# Fork 开源与上游回流

## 仓库关系

| 名称 | 地址 | 用途 |
| --- | --- | --- |
| `origin` | `https://github.com/TTW-F/grokcli-2api-sub2api.git` | 自己的公开 fork，推送分支、PR 和镜像 |
| `upstream` | `https://github.com/HM2899/grokcli-2api.git` | 原项目，只拉取更新和提交回流 PR |

当前开发分支为 `optimize/high-performance-v2`，基线是上游 v2.0.3。旧 `optimize/high-performance` 分支仅保留 v1.9.91 历史，不应合并到 Go v2。

## 私有数据边界

公开仓库只保存通用代码、测试、文档和占位配置。以下内容仅留在本地部署目录：

- `.env`、本地 compose override 和私有运维脚本；
- 账号、SSO、API Key、代理凭据与邮箱服务密钥；
- `data/`、数据库卷、Redis 数据、导出文件和事故日志；
- IP 池文档及本机工具目录。

不要使用 `git add -A`。先运行 `git status --short`，再按明确路径暂存。`scripts/check_public_tree.py` 会扫描已跟踪和未忽略的新文件，但它不能替代人工审查。

## Fork 内合并流程

```bash
git fetch --all --prune
git switch optimize/high-performance-v2
git rebase upstream/main
python scripts/check_public_tree.py
python scripts/build_admin_assets.py
git diff --exit-code -- static
go test ./...
docker build -t grokcli-2api:release-candidate .
git push --force-with-lease origin optimize/high-performance-v2
```

然后在 GitHub 创建：

```text
base repository: TTW-F/grokcli-2api-sub2api
base: main
head: optimize/high-performance-v2
```

CI 全绿并完成代码审查后，用 GitHub 的 Squash and merge 合并 fork 内 PR。不要直接覆盖 `main`。

## 回流上游

上游更容易审查小而独立的 PR，建议按以下顺序拆分：

1. 可复现静态资源构建；
2. Go Top-K、随机/轮询公平性和 Redis 原子 inflight；
3. EWMA 质量调度与共享传输故障隔离；
4. 公开树扫描与 CI。

每个 PR 从最新 `upstream/main` 建新分支，只 cherry-pick 对应主题提交，重新跑完整门禁，再从 `TTW-F:<branch>` 向 `HM2899:main` 创建 PR。PR 描述应包含问题、行为变化、兼容性、测试和基准，不要混入本地部署配置或无关 UI 改动。

如密钥曾进入 Git 历史，即使后来删除也应立即轮换，并在公开前清理历史。
