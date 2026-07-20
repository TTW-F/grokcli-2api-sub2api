# 大账号池调度器

## 目标

请求调度需要同时满足三件事：冷却或失效账号不进入故障链，并发请求不集中到同一账号，近期慢或不稳定的账号不再长期占据首选。

当前实现保留现有账号池、协议转换和会话粘性接口，不引入额外调度服务。多 Worker 共享状态由 Redis 承担；单 Worker 或文件存储模式使用进程内降级状态。

## 调度流程

1. 硬过滤禁用、额度耗尽、冷却、Token 过期和模型不可用账号。
2. 批量读取 Redis 中的 inflight、soft last-used、错误 EWMA 和 TTFT EWMA。
3. 综合持久健康计数、实时并发、使用量和运行质量计算惩罚分。
4. 使用最小堆选出 Top-K，复杂度为 `O(n log k)`。
5. 在 Top-K 内按分数加权、无放回生成故障链，避免单个最高分账号长期垄断。
6. 使用 Redis Lua 原子占用首账号并发槽；只有真实故障切换时才占用链尾账号。
7. 粘性账号达到并发上限，或近期错误率、TTFT 超阈值时，自动切换到健康账号。

账号级冷却、模型封锁和 Token 状态仍是硬约束。运行质量只参与排序，不会把已被硬过滤的账号重新放回请求链。

## 配置

| 环境变量 | 默认值 | 说明 |
| --- | ---: | --- |
| `GROK2API_SCHED_TOP_K` | `12` | 参与加权排列的候选数 |
| `GROK2API_ACCOUNT_MAX_INFLIGHT` | `6` | 单账号软并发上限；全池满载时允许最低负载首选溢出以维持可用性 |
| `GROK2API_STICKY_MAX_INFLIGHT` | `4` | 粘性账号触发逃逸的并发阈值 |
| `GROK2API_STICKY_MAX_ERROR_EWMA` | `0.35` | 至少 3 个样本后触发粘性逃逸的错误率 |
| `GROK2API_STICKY_MAX_TTFT_MS` | `15000` | 至少 3 个样本后触发粘性逃逸的 TTFT |
| `GROK2API_RUNTIME_QUALITY_TTL_SEC` | `3600` | 动态质量样本的有效时间 |
| `GROK2API_POOL_SNAPSHOT_TTL` | `5` | Worker 内账号状态快照整表刷新周期；本 Worker 的行更新会直接合并进快照 |

阈值修改后需要重启应用进程。

## 实现与开源边界

此调度器借鉴了现代网关常用的 Top-K、动态质量评分和原子并发槽设计，并针对本项目的数据模型独立实现。项目没有复制 Sub2API 的 LGPL-3.0 调度源码，也没有引入其内部仓储、计费或账号分组代码。

关键实现：

- `grok2api/pool/account_pool.py`：过滤、评分、Top-K、粘性逃逸和本地降级。
- `grok2api/store/pool_redis.py`：Redis 原子并发槽与跨 Worker EWMA 状态。
- `grok2api/app.py`：从实际请求链路回报成功、失败和 TTFT。
- `tests/test_registration_resilience.py`：分散、降权、逃逸和原子占位回归测试。
