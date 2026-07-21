# v1 优化到 Go v2 的迁移矩阵

旧分支 `optimize/high-performance` 基于上游 v1.9.91。当前分支 `optimize/high-performance-v2` 基于上游 v2.0.3，后者已将公开 API、管理台和账号调度重写为 Go，因此不直接 cherry-pick 旧综合提交。

| v1 优化项 | Go v2 处理 | 当前状态 |
| --- | --- | --- |
| HTTP 连接池与流式超时 | v2 已内置共享 Go Transport、连接上限、首响应超时及流式无总超时 | 上游已覆盖 |
| 首字节故障切换 | v2 已有 sticky-first 和有界并行首字节探测 | 上游已覆盖 |
| PostgreSQL 候选快照 | v2 已有短 TTL + singleflight；本分支将固定候选窗由 32 扩到 256 | 已增强 |
| Top-K 调度 | 将全量 `sort` 改为有界堆，故障链最多 6 个账号 | 已移植为 Go |
| `random` 策略 | v2 原实现为确定性排序；本分支实现带权无放回随机 | 已修复 |
| 多 Worker 轮转 | 接入已有 `g2a:rr:index`，与 inflight 在一个 Redis pipeline 读取 | 已完成 |
| 原子并发槽 | Redis Lua 同步占用/释放，只处理真正尝试的账号 | 已移植为 Go |
| 错误率与 TTFT EWMA | Redis Lua 更新，调度 pipeline 批量读取，1 小时有效 | 已移植为 Go |
| 会话粘性 | v2 已有 prompt cache / response 链；本分支增加显式 `Preferred` 调度标记 | 已增强 |
| TLS 有限重试 | v2 通过多账号 failover 和并行首字节探测处理；传输故障不再惩罚账号 | 等价实现 |
| YYDS 域名隔离 | 属于 Python 注册 sidecar；v2.0.3 已包含邮箱槽位隔离和注册恢复 | 上游已覆盖 |
| 管理台深浅主题与移动端 | v2.0.3 已具备主题、移动导航和响应式管理台 | 上游已覆盖 |
| 静态哈希清理 | 本分支修复 Windows UTF-8/LF 可复现构建并清理旧哈希 | 已移植 |
| 开源卫生与 CI | 新增公开树扫描、Go/Python/静态资源/基准质量门禁 | 已移植 |

任何标记为“上游已覆盖”的能力都不会在本分支复制第二套实现，避免 Go/Python 双重状态与协议回归。
