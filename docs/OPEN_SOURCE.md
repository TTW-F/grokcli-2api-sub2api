# 开源与私有部署隔离

## 目录边界

公开仓库只保存通用代码、测试、文档和不含真实凭据的 `.env.example`。

以下内容只保留在私有部署目录，不加入 Git：

- `.env`、`docker-compose.override.yml` 和 `*.private.*`
- 账号、SSO、API Key、代理账号与邮箱服务密钥
- `data/`、PostgreSQL 数据卷、Redis 数据卷和导出备份
- 本地运维脚本、IP 池文档和事故日志

建议让公开代码工作树与生产部署目录使用不同路径。生产目录通过镜像版本或明确提交部署，不直接在运行目录开发。

## GitHub 结构

- `origin`：自己的公开 fork，用于推送开发分支和发布。
- `upstream`：原项目，只用于拉取原项目更新。
- `main`：已经验证、可以公开的稳定代码。
- `feature/*`：单个优化主题；通过 Pull Request 合并到 `main`。

本仓库当前约定：

- `origin`：`https://github.com/TTW-F/grokcli-2api-sub2api.git`
- `upstream`：`https://github.com/HM2899/grokcli-2api.git`
- 当前综合优化分支：`optimize/high-performance`

首次连接 fork 时：

```bash
git remote rename origin upstream
git remote add origin https://github.com/TTW-F/grokcli-2api-sub2api.git
git fetch --all --prune
git switch -c optimize/high-performance
```

执行这些命令前应先确认当前工作树不是 detached HEAD，并整理已有未提交修改。不要在包含生产 `.env` 或运行数据的目录执行 `git add -A`。

## 发布门禁

`scripts/check_public_tree.py` 检查已跟踪文件中的运行时敏感文件和常见密钥形态。GitHub Actions 同时执行公开树检查、Python 编译和回归测试。

该检查用于阻止常见误提交，不能替代发布前人工审查。发布前仍需检查：

```bash
git status --short
git diff --check
git diff --cached
python scripts/check_public_tree.py
python -m unittest discover -s tests -v
docker build -t grokcli-2api:release-candidate .
```

推送优化分支后，在 GitHub 上从 `TTW-F:optimize/high-performance` 向
`TTW-F:main` 创建 Pull Request。fork 内验证稳定后，再从
`TTW-F:main` 向 `HM2899:main` 提交上游 Pull Request；上游回流前应把
综合提交拆成可审查的主题，避免把私有部署配置或无关 UI 改动混入后端 PR。

如凭据曾进入 Git 历史，即使后来删除文件也应立即轮换凭据，并在发布前清理历史。
