# Go 大账号池调度器

## 目标

本分支针对多会话并发时请求集中、固定候选窗口和错误归因不准确的问题，优化 Go 2.x 主链路。调度器继续使用 PostgreSQL 作为账号权威数据源、Redis 作为跨 Worker 热状态，不引入新的服务。

## 请求流程

1. PostgreSQL 过滤禁用、额度耗尽、冷却和过期账号，返回最多 256 个低失败、低使用候选。
2. Redis 用一个 pipeline 同时取得集群选取序列、候选 inflight 和一小时内的错误率/TTFT EWMA。
3. inflight 与运行质量折算为排序惩罚；显式 `Preferred` 会话账号始终保持第一位。
4. 使用有界堆直接生成最多 6 个账号的故障链，复杂度为 `O(n log k)`，不再全量排序。
5. `random` 使用带权指数竞速实现无放回随机；`round_robin` 对同权重、同负载账号使用集群序列轮换；`least_used` 保持最低使用优先。
6. 真正开始尝试某个账号时，Redis Lua 原子增加 inflight 并更新 soft-used；未尝试的链尾账号不会被占用或释放。
7. 请求终态更新错误率和 TTFT EWMA。TLS、DNS、连接中断等共享传输故障不归因到单个账号。

冷却、额度耗尽、Token 过期和模型封锁仍是硬过滤条件。EWMA 只改变健康账号之间的优先级，不会把不可用账号重新放回请求链。

## Redis 热状态

| Key | 作用 | 生命周期 |
| --- | --- | --- |
| `g2a:rr:index` | 多 Worker 共用的调度序列 | 持久计数 |
| `g2a:inflight:{account}` | 当前账号并发请求数 | 90 秒兜底 TTL |
| `g2a:soft_used:{account}` | 最近一次尝试时间 | 45 秒 |
| `g2a:runtime:error_ewma` | 账号近期错误率 | 读取时仅采用 1 小时内样本 |
| `g2a:runtime:ttft_ewma` | 账号近期首字节耗时 | 读取时仅采用 1 小时内样本 |
| `g2a:runtime:samples` | 质量样本数 | 用于置信度缩放 |
| `g2a:runtime:updated_at` | 最后质量更新时间 | 判断样本是否过期 |

EWMA 的 `alpha` 为 `0.2`。少于 5 个样本时按样本数降低惩罚置信度，避免单次抖动永久压低账号排序。

## 性能验证

仓库包含 10,000 账号、故障链长度 6 的 Go 基准：

```bash
go test -run '^$' -bench BenchmarkChainLargePool -benchmem ./internal/pool
```

本地同一环境改造前约 `5.23 ms/op`，改造后连续三次约 `0.37-0.45 ms/op`，约提升 11.6-14.1 倍。该结果用于相对回归，不代表不同硬件的绝对性能。

## 开源边界

实现基于本项目 Go 2.x 数据模型独立编写，没有复制 Sub2API 的源码、仓储、计费或账号分组实现。许可证仍以仓库根目录 `LICENSE` 为准。
