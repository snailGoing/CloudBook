# CloudBook 技术方案与架构设计

本文以《云书架服务端核心技术文档 v7（PolarDB MySQL 版）》为设计基线，并结合当前仓库代码、测试和本地 Compose 拓扑，说明 CloudBook 已落地的架构、云同步流程及实现边界。本文不是对 v7 的原文复制；涉及“当前实现”的结论均可在仓库代码中找到对应落点。

如需从程序入口开始系统学习业务类、模块依赖、调用时序和状态流转，请参阅 [`business-architecture-guide.md`](business-architecture-guide.md)。

文中使用以下状态标识：

- **v7 目标**：生产环境应遵守的协议、一致性或容量要求。
- **当前实现**：本仓库已有代码和自动化测试覆盖的行为。
- **环境替代**：本地验证使用的等价组件，不代表生产部署规格。

## 1. 设计目标与核心原则

- PolarDB MySQL 是书架状态、账号版本和 Outbox 事件的唯一事实源。
- Redis 只保存多页 `pull` 的不可变分页会话，不保存当前书架、账号版本或用户锁。
- Kafka 通过 Transactional Outbox 异步投递；Kafka 故障不回滚已经提交的书架状态。
- 客户端同步固定执行 `pull -> 原子应用 -> upload`，任何失败都保留未确认的 pending。
- 单次 `pull` 页面和单次 `upload` 批次最多包含 200 条记录。
- 同一账号的状态、版本和 Outbox 始终位于同一个数据库集群并在一个本地事务中提交。

## 2. 总体架构

下图同时表达 v7 的生产边界与仓库已实现的服务边界。认证网关属于外部基础设施，仓库从已经解析出的用户、设备请求头开始处理；其余核心同步链路均有对应实现。

```mermaid
flowchart LR
    subgraph clients ["客户端"]
        deviceA["设备 A\n本地书架 + pending"]
        deviceB["设备 B\n本地书架 + pending"]
    end

    gateway["认证网关\n生产外部依赖"]

    subgraph service ["CloudBook 服务"]
        api["Bookshelf API\npull / upload / demo"]
        router["用户路由\n256 个虚拟槽位"]
        relay["Outbox Relay"]
    end

    subgraph storage ["数据层"]
        redis[("Redis\n固定版本分页会话")]
        cluster0[("PolarDB Cluster 00\n状态 + 版本 + Outbox")]
        cluster1[("PolarDB Cluster 01\n状态 + 版本 + Outbox")]
        kafka[("Kafka\n状态变更与审计 Topic")]
    end

    deviceA --> gateway
    deviceB --> gateway
    gateway --> api
    api --> router
    router --> cluster0
    router --> cluster1
    api <--> redis
    cluster0 --> relay
    cluster1 --> relay
    relay --> kafka
```

### 2.1 组件职责

| 组件 | 当前代码落点 | 职责与一致性边界 |
|---|---|---|
| Bookshelf API | [`cmd/bookshelf-api`](../cmd/bookshelf-api)、[`internal/transport/httpapi`](../internal/transport/httpapi) | 解析身份、限制请求边界、暴露 `pull`、`upload`、健康检查和可选验证台 |
| 同步编排 | [`internal/sync`](../internal/sync) | 路由请求、选择单页或 Redis 分页、在入库前完成操作标准化 |
| 用户路由 | [`internal/routing`](../internal/routing) | 用固定 xxHash64 合约将 `user_id` 映射到槽位、集群、状态表和 Outbox 表 |
| PolarDB/MySQL | [`internal/storage/mysql`](../internal/storage/mysql) | 保存当前书架、墓碑、账号版本和 Outbox；是唯一事实源 |
| Redis | [`internal/session/redis`](../internal/session/redis) | 仅保存超过单页上限的不可变 `pull` 投影，按 `sync_id` 隔离 |
| Outbox Relay | [`cmd/outbox-relay`](../cmd/outbox-relay)、[`internal/relay`](../internal/relay) | 短事务领取已提交事件，事务外投递 Kafka，失败退避重试 |
| Kafka | [`internal/messaging/kafka`](../internal/messaging/kafka) | 按 `user_id` 作为消息键广播状态和审计事件，消费者按 `event_id` 幂等 |

### 2.2 分片与容量基线

初始部署为 2 个数据库集群、256 个虚拟槽位。每个用户只属于一个槽位和一个集群，避免跨集群事务。

```text
h = Hash64(user_id)
slot_id = h & 255
cluster_id = slot_route[slot_id]
state_table_id = (h >> 8) & 127
outbox_table_id = (h >> 15) & 3
```

初始状态下偶数槽位进入 `cluster-00`，奇数槽位进入 `cluster-01`。扩容通过迁移槽位并修改 `slot_route` 完成，不修改哈希算法。v7 容量模型以 1000 万 DAU、约 6733 峰值 API QPS 为基线，每个集群要求在目标 P99 下稳定承载至少 35000 SQL QPS。

当前 [`routing.Router`](../internal/routing/router.go) 已实现 256 槽位、128 张状态表和 4 张 Outbox 表的固定映射，并在启动时校验所有槽位均指向已配置的集群。容量数字属于 v7 的生产规划目标，本地 Compose 不用于证明该吞吐能力。

Kafka 容量也需要区分设计目标和当前默认值：v7 建议状态 Topic 初始使用 96 分区并保留 7 天；当前 [`config.loadRelay`](../internal/config/config.go) 和 [`.env.example`](../.env.example) 默认使用 8 分区、保留 7 天，本地副本因子为 1，`production` 环境的默认副本因子为 3。正式部署应通过 `KAFKA_TOPIC_PARTITIONS=96` 等环境配置按容量评估覆盖默认值，并在已有 Topic 场景下由平台侧核验实际分区、副本和保留策略，不能把本地默认值视为 v7 的生产规格。

### 2.3 当前运行拓扑

[`deploy/compose.yaml`](../deploy/compose.yaml) 提供可重复的本地集成环境：两个 MySQL 8.4 实例模拟两个 PolarDB 集群，Redis 7 保存分页会话，单节点 Kafka KRaft 验证异步事件链路，独立 `migrate`、`api` 和 `relay` 进程对应生产职责拆分。

```mermaid
flowchart LR
    browser["浏览器 A / B\n独立 localStorage"] --> api["bookshelf-api"]
    api --> router["routing.Router"]
    router --> mysql0[("MySQL 00")]
    router --> mysql1[("MySQL 01")]
    api <--> redis[("Redis 7")]
    mysql0 --> relay["outbox-relay"]
    mysql1 --> relay
    relay --> kafka[("Kafka KRaft")]
```

## 3. 客户端云同步流程

### 3.1 v7 生产客户端流程

```mermaid
flowchart TD
    start(["触发同步"])
    pull["携带 local_cache_ver 发起 pull"]
    stage["分页写入 staging 暂存区"]
    pullDone{"全部分页成功?"}
    commitPull["原子应用分页并保存版本 T"]
    pending{"存在 pending?"}
    batch["取最多 200 条 pending"]
    upload["携带当前版本发起 upload"]
    uploadOK{"收到成功响应?"}
    apply["应用逐项结果并保存新版本"]
    more{"还有 pending?"}
    preserve["保留本批及后续 pending"]
    finish(["本轮结束"])

    start --> pull --> stage --> pullDone
    pullDone -->|"否，按 next_page 继续"| pull
    pullDone -->|"是"| commitPull --> pending
    pending -->|"否"| finish
    pending -->|"是"| batch --> upload --> uploadOK
    uploadOK -->|"失败或结果未知"| preserve --> finish
    uploadOK -->|"成功"| apply --> more
    more -->|"是"| batch
    more -->|"否"| finish
```

生产客户端应同时维护云端影子和本地 pending。展示时 pending 覆盖云端影子；`pull` 不得删除未确认操作。同一本书连续产生的阅读进度在本地合并为一条最新 `UPDATE_PROGRESS`。只有完整接收并应用 `pull` 的最后一页后，才能更新正式书架和 `local_cache_ver`。

### 3.2 当前 Web 验证台流程

[`demo/sync.mjs`](../internal/transport/httpapi/demo/sync.mjs) 用每个设备独立的 `localStorage` 模拟本地书架、`cacheVersion` 和 pending，已实现：多页拉取聚合、pending 覆盖展示、同书进度 pending 合并、按最新操作时间排序，以及 `CACHE_VER_STALE` 后拉取并重试上传。

```mermaid
flowchart TD
    start(["点击同步或下拉同步"]) --> first{"首次同步?"}
    first -->|"是"| full["拉取完整云端投影"]
    first -->|"否"| pending{"存在 pending?"}
    full --> pending
    pending -->|"否"| delta["按本地版本拉取 DELTA"]
    pending -->|"是"| upload["按当前版本乐观 upload"]
    upload --> stale{"CACHE_VER_STALE?"}
    stale -->|"是"| repull["拉取变化并重试 upload"]
    stale -->|"否"| refresh["上传成功后重新 FULL pull"]
    repull --> refresh
    delta --> done(["保存本地状态"])
    refresh --> done
```

Web 验证台的目标是直观验证多设备服务端行为，不是生产客户端 SDK。它在已有版本且存在 pending 时先尝试 `upload`，只在版本过期时先 `pull`，与 v7 要求的“每轮固定 `pull -> 原子应用 -> upload`”仍有差异；正式客户端实现必须以 3.1 为准，并使用 staging 保证多页结果原子应用。

## 4. 服务端 Pull 流程

```mermaid
flowchart TD
    request(["收到 pull 请求"]) --> kind{"第一页或后续页?"}

    kind -->|"第一页"| route["按 user_id 路由集群与状态表"]
    route --> snapshot["读写节点开启一致性快照"]
    snapshot --> clock[("读取 current_cache_ver = T")]
    clock --> mode{"客户端版本状态"}
    mode -->|"等于 T"| empty["生成空 DELTA"]
    mode -->|"缺失、非法或过期"| full["查询 FULL 状态"]
    mode -->|"有效旧版本"| delta["查询 DELTA 与墓碑"]
    empty --> count{"结果超过 200 条?"}
    full --> count
    delta --> count
    count -->|"否"| one(["返回末页与 cache_ver = T"])
    count -->|"是"| materialize["物化完整投影并结束数据库事务"]
    materialize --> session[("原子写入 Redis 分页会话")]
    session --> first(["返回第一页、sync_id、next_page"])

    kind -->|"后续页"| redis[("读取 Redis 会话")]
    redis --> valid{"归属、TTL、页序有效?"}
    valid -->|"否"| invalid(["返回稳定会话错误"])
    valid -->|"是"| page["Lua 原子读取并推进页序"]
    page --> last{"末页?"}
    last -->|"否"| middle(["返回 next_page"])
    last -->|"是"| one
```

当前 [`mysql.Repository.LoadPull`](../internal/storage/mysql/pull.go) 使用只读 `REPEATABLE READ` 一致性快照，使账号版本和书架状态来自同一读取视图。FULL 和 DELTA 均按 `last_changed_at_ms DESC, book_id ASC` 返回。投影在事务内完整物化，事务提交后由 [`sync.Service.Pull`](../internal/sync/service.go) 决定直接返回或调用 Redis 创建 5 分钟固定 TTL 会话；客户端翻页期间不持续持有数据库快照。

## 5. 服务端 Upload 与 Outbox 流程

```mermaid
flowchart TD
    send(["发送最多 200 条 upload"])
    validate["鉴权、参数校验、客户端时间校正"]
    route["路由到账号所属 PolarDB 集群"]
    begin["开启本地事务"]
    lock["FOR UPDATE NOWAIT 锁账号版本行"]
    acquired{"获取成功?"}
    version{"请求版本等于当前版本?"}
    read["批量读取涉及的书籍状态"]
    merge["按有效操作时间在内存合并"]
    changed{"存在实际变化?"}
    write["批量写状态、版本 S+1、Outbox"]
    commit["提交事务"]
    response(["返回逐项结果和新版本"])
    busy(["SYNC_BUSY，整批不写"])
    stale(["CACHE_VER_STALE，整批不写"])
    relay["Relay 领取已提交 Outbox"]
    publish["投递 Kafka"]
    retry{"投递成功?"}
    sent["标记 SENT"]
    backoff["退避重试或标记 DEAD"]

    send --> validate --> route --> begin --> lock --> acquired
    acquired -->|"否"| busy
    acquired -->|"是"| version
    version -->|"否"| stale
    version -->|"是"| read --> merge --> changed
    changed -->|"否"| commit
    changed -->|"是"| write --> commit
    commit --> response
    commit -.-> relay --> publish --> retry
    retry -->|"是"| sent
    retry -->|"否"| backoff --> relay
```

当前 [`mysql.Repository.Upload`](../internal/storage/mysql/upload.go) 使用账号版本行作为唯一并发锁，并在 `READ COMMITTED` 事务中执行 `FOR UPDATE NOWAIT`。至少一项产生实际变化时，账号版本每批只增加 1，并将状态、版本和一条 Outbox 在同一事务中提交；状态写入按 50 条分块，HTTP 层和领域层共同限制整批最多 200 条。API 不直接写 Kafka，数据库提交成功即可响应客户端。

当前 [`mysql.Repository.Claim`](../internal/storage/mysql/outbox.go) 使用 `FOR UPDATE SKIP LOCKED` 短事务领取任务；[`relay.Relay`](../internal/relay/relay.go) 在领取事务提交后才投递两个 Topic，因此 Kafka 网络等待期间不持数据库锁。失败事件按指数退避重试，达到上限后进入 `DEAD`。

## 6. 一致性与失败处理

| 场景 | 机制 | 客户端或服务端行为 |
|---|---|---|
| 两台设备并发上传同一版本 | 账号版本行 `NOWAIT` 锁 | 一台提交新版本；另一台收到 `SYNC_BUSY` 或 `CACHE_VER_STALE` |
| Pull 多页中断 | Redis 固定分页会话 | 丢弃 staging，从原本地版本重新拉取 |
| Upload 结果未知 | pending 不清理 | 下次从 `pull` 开始，由状态合并吸收可能已提交的操作 |
| Kafka 不可用 | Transactional Outbox | API 状态提交不回滚，Relay 延迟重试并监控积压 |
| Kafka 重复投递 | `event_id` | 下游消费者持久化幂等 |

核心稳定错误码包括 `CACHE_VER_STALE`、`SYNC_BUSY`、`SYNC_SESSION_EXPIRED`、`SYNC_SESSION_FORBIDDEN`、`SYNC_SESSION_CORRUPTED`、`PAGE_OUT_OF_ORDER` 和 `BATCH_LIMIT_EXCEEDED`。

## 7. 代码落点与实现状态

| 设计能力 | 当前状态 | 主要验证位置 |
|---|---|---|
| FULL/DELTA Pull 与版本快照 | 已实现 | [`internal/storage/mysql/pull_test.go`](../internal/storage/mysql/pull_test.go) |
| Redis 固定版本多页会话 | 已实现 | [`internal/session/redis/store_test.go`](../internal/session/redis/store_test.go) |
| Upload 合并、版本锁与原子 Outbox | 已实现 | [`internal/storage/mysql/upload_test.go`](../internal/storage/mysql/upload_test.go) |
| Outbox 至少一次投递与失败退避 | 已实现 | [`internal/relay/relay_test.go`](../internal/relay/relay_test.go) |
| 256 槽位和物理表路由 | 已实现 | [`internal/routing/router_test.go`](../internal/routing/router_test.go) |
| 双设备可视化验证 | 已实现，开发环境专用 | [`internal/transport/httpapi/demo`](../internal/transport/httpapi/demo) |
| 生产认证网关 | 仓库外部依赖 | HTTP 层仅消费认证后的身份信息 |
| 生产级 PolarDB、Redis、Kafka 高可用拓扑 | 未在本地模拟 | 本地 Compose 仅做功能和故障验证 |
| 严格 v7 生产客户端同步状态机 | 服务端协议已支持，仓库未提供正式客户端 SDK | Web 验证台为轻量实现，差异见 3.2 |

## 8. 方案边界

- 本仓库负责云书架 API、同步领域逻辑、持久化、分页会话、Outbox Relay、可观测性和本地验证环境。
- PolarDB 是 v7 的生产选型；本地 MySQL 8.4 用于验证 SQL、事务隔离和分片行为，不等同于生产容量认证。
- Redis 不是书架缓存，删除 Redis 只会使进行中的多页会话失效，不会丢失书架事实数据。
- Kafka 是异步下游通道，不位于用户请求的提交路径；数据库提交成功后，即使 Kafka 暂时不可用，书架同步仍然成功。
- Web 验证台只应在 `DEMO_UI_ENABLED=true` 且受控的开发环境启用；生产必须关闭验证台和 `DEV_TRUSTED_HEADERS`。
