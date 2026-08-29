# CloudBook 业务架构与源码学习指南

本文完全基于当前仓库代码，帮助开发者从“程序如何启动”逐步理解“请求如何进入业务、状态如何合并、数据如何落库、事件如何异步发布”。生产目标和容量规划仍以 [`architecture.md`](architecture.md) 为准；本文聚焦当前实现的程序结构与运行关系。

## 1. 先建立整体认识

当前仓库不是多个业务域微服务的集合，而是一个云书架业务域、三个可独立运行的 Go 程序：

| 程序 | 启动入口 | 运行方式 | 核心职责 |
|---|---|---|---|
| Bookshelf API | [`cmd/bookshelf-api/main.go`](../cmd/bookshelf-api/main.go) | 常驻 HTTP 服务 | 接收 Pull/Upload、编排同步、暴露健康检查、指标和可选验证台 |
| Outbox Relay | [`cmd/outbox-relay/main.go`](../cmd/outbox-relay/main.go) | 常驻后台服务 + HTTP 探针 | 从 MySQL 领取已提交的 Outbox，发布到 Kafka |
| Bookshelf Migrate | [`cmd/bookshelf-migrate/main.go`](../cmd/bookshelf-migrate/main.go) | 一次性任务 | 在两个 MySQL 集群安装并校验 v7 Schema，成功后退出 |

代码采用接近端口与适配器的分层方式：`domain` 保存无基础设施依赖的业务规则，`sync` 编排用例并声明端口接口，HTTP、MySQL、Redis、Kafka 是外部适配器，`cmd` 负责创建具体对象并完成依赖注入。

```mermaid
flowchart LR
    client["客户端 / Web 验证台"]

    subgraph processes ["可部署程序"]
        api["bookshelf-api\n常驻"]
        migrate["bookshelf-migrate\n一次性"]
        relay["outbox-relay\n常驻"]
    end

    subgraph infrastructure ["基础设施"]
        mysql0[("MySQL Cluster 0")]
        mysql1[("MySQL Cluster 1")]
        redis[("Redis\nPull 分页会话")]
        kafka[("Kafka\n状态 / 审计 Topic")]
    end

    client -->|"Pull / Upload"| api
    api --> mysql0
    api --> mysql1
    api <--> redis
    migrate -->|"创建和校验 Schema"| mysql0
    migrate -->|"创建和校验 Schema"| mysql1
    mysql0 -->|"Outbox"| relay
    mysql1 -->|"Outbox"| relay
    relay --> kafka
```

## 2. Docker Compose 启动关系

[`deploy/compose.yaml`](../deploy/compose.yaml) 用健康条件和任务完成条件表达启动依赖。`migrate` 是一次性任务，成功状态应为 `Exited (0)`；API 和 Relay 只有在迁移成功后才会启动。

```mermaid
flowchart TD
    compose["docker compose up"]
    mysql0["mysql-00 启动"]
    mysql1["mysql-01 启动"]
    redis["redis 启动"]
    kafka["kafka 启动"]
    mysqlHealthy{"mysql-00 AND mysql-01<br/>均 healthy?"}
    migrate["migrate 执行两个集群迁移"]
    migrateOK{"migrate Exited (0)?"}
    redisHealthy{"Redis healthy?"}
    kafkaHealthy{"Kafka healthy?"}
    api["api 启动并监听 :8080"]
    relay["relay 启动并监听 :8081"]

    compose --> mysql0 --> mysqlHealthy
    compose --> mysql1 --> mysqlHealthy
    compose --> redis --> redisHealthy
    compose --> kafka --> kafkaHealthy
    mysqlHealthy -->|"是"| migrate --> migrateOK
    migrateOK -->|"是"| api
    redisHealthy -->|"是"| api
    migrateOK -->|"是"| relay
    kafkaHealthy -->|"是"| relay
```

需要区分 Compose 依赖与运行时依赖：API 运行时依赖 MySQL 和 Redis，不依赖 Kafka；Relay 运行时依赖 MySQL 和 Kafka，不依赖 Redis。这一隔离体现在 [`config.LoadAPI`](../internal/config/config.go) 和 [`config.LoadRelay`](../internal/config/config.go) 使用不同配置加载路径。

## 3. 三个程序的启动入口

### 3.1 Bookshelf API 启动与装配

`main` 只负责日志、信号和退出码；`execute` 读取配置；`run` 是实际的组合根，负责创建所有运行时依赖。

```mermaid
flowchart TD
    main["main()"] --> logger["创建 JSON Logger"]
    logger --> signal["监听 SIGINT / SIGTERM"]
    signal --> execute["execute(ctx)"]
    execute --> config["config.LoadAPI()"]
    config --> clusters["mysql.OpenClusters()\n连接两个 Writer"]
    clusters --> redis["openRedis()\nClient + SessionStore"]
    redis --> router["routing.New()\n校验 256 槽位"]
    router --> metrics["observability.NewMetrics()"]
    metrics --> repository["mysql.NewRepository(metrics)"]
    repository --> service["sync.NewService\nRouter + Repository + SessionStore"]
    service --> identity["httpapi.NewIdentityProvider()"]
    identity --> handler["httpapi.NewHandler()"]
    handler --> server["http.Server"]
    server --> serve["ListenAndServe()"]
    serve --> shutdown{"收到信号?"}
    shutdown -->|"是"| graceful["限时 Shutdown\n关闭 Redis / MySQL"]
```

主要装配对象关系：

```text
httpapi.Handler
  -> sync.Service
       -> routing.Router
       -> mysql.Repository
       -> redis.Store
  -> IdentityProvider
  -> Metrics
```

API 路由定义在 [`internal/transport/httpapi/handler.go`](../internal/transport/httpapi/handler.go)：

| 方法与路径 | 入口方法 | 用途 |
|---|---|---|
| `GET /api/v1/shelf/list` | `handler.pull` | FULL/DELTA Pull 与后续分页 |
| `POST /api/v1/shelf/update` | `handler.upload` | 上传 ADD、REMOVE、UPDATE_PROGRESS |
| `GET /health/live` | `handler.live` | 进程存活探针 |
| `GET /health/ready` | `handler.ready` | MySQL、Redis 就绪探针 |
| `GET /metrics` | Prometheus Handler | API 与存储指标 |
| `GET /demo` | `handler.serveDemo` | 开发环境双设备验证台 |

### 3.2 Outbox Relay 启动与装配

Relay 同时运行后台 Worker 和探针 HTTP Server。任一进程意外结束都会取消共享 Context，随后等待另一进程限时退出。

```mermaid
flowchart TD
    main["main()"] --> config["config.LoadRelay()"]
    config --> clusters["连接两个 MySQL Writer"]
    clusters --> kafka["创建 Kafka Client"]
    kafka --> topics["EnsureTopics()"]
    topics --> ready["Kafka Ping"]
    ready --> targets["生成 2 集群 x 4 Outbox 表\n共 8 个 Relay Target"]
    targets --> metrics["NewRelayMetrics()"]
    metrics --> store["mysql.Repository\n实现 OutboxStore"]
    store --> worker["relay.New()"]
    worker --> processes["serveRelayProcesses()"]
    processes --> workerRun["goroutine: Relay.Run()"]
    processes --> httpRun["goroutine: HTTP 探针 / 指标"]
    workerRun --> stop{"Worker、HTTP 或信号结束"}
    httpRun --> stop
    stop --> shutdown["取消 Context\n关闭 HTTP、Kafka、MySQL"]
```

`relayTargets` 固定生成 8 个目标，每个目标对应一个集群中的一张 Outbox 表。`Relay.Run` 再为每个目标启动独立 Worker，因此一个目标退避不会阻断其他目标。

### 3.3 Bookshelf Migrate 启动与退出

```mermaid
flowchart TD
    main["main()"] --> config["config.LoadMigration()"]
    config --> clusters["连接两个 MySQL Writer"]
    clusters --> c0["MigrateCluster(cluster 0)"]
    c0 --> v0["读取 cluster 0 SchemaVersion"]
    v0 --> c1["MigrateCluster(cluster 1)"]
    c1 --> v1["读取 cluster 1 SchemaVersion"]
    v1 --> same{"两个版本相同且等于 7?"}
    same -->|"是"| success["正常退出：code 0"]
    same -->|"否"| failure["记录稳定错误分类\n退出：code 1"]
```

每个集群的迁移会创建或校验 128 张状态表、1 张账号版本表、4 张 Outbox 表以及 `schema_version` 元数据表。DDL 使用 `CREATE TABLE IF NOT EXISTS`，迁移可重复执行，但写入版本前仍会通过 [`ValidateSchema`](../internal/storage/mysql/schema_validation.go) 校验实际结构。

## 4. Go 模块关系与依赖方向

```mermaid
flowchart TB
    subgraph entry ["组合根 / 程序入口"]
        apiMain["cmd/bookshelf-api"]
        relayMain["cmd/outbox-relay"]
        migrateMain["cmd/bookshelf-migrate"]
    end

    subgraph adapters ["入口与基础设施适配器"]
        httpapi["transport/httpapi"]
        mysql["storage/mysql"]
        redis["session/redis"]
        kafka["messaging/kafka"]
        observability["observability"]
        config["config"]
    end

    subgraph application ["应用层"]
        sync["sync.Service\nPull / Upload 用例"]
        relay["relay.Relay\nOutbox 用例"]
        routing["routing.Router"]
    end

    domain["domain\n模型 + 纯业务规则"]

    apiMain --> config
    apiMain --> httpapi
    apiMain --> sync
    apiMain --> routing
    apiMain --> mysql
    apiMain --> redis
    apiMain --> observability

    relayMain --> config
    relayMain --> relay
    relayMain --> mysql
    relayMain --> kafka
    relayMain --> observability

    migrateMain --> config
    migrateMain --> mysql
    migrateMain --> observability

    httpapi --> sync
    httpapi --> domain
    sync --> domain
    sync --> routing
    relay --> domain
    relay --> routing
    mysql --> domain
    mysql --> routing
    redis --> domain
    kafka --> domain
```

学习这个依赖图时应注意：

- `domain` 不导入 HTTP、SQL、Redis 或 Kafka 客户端，是业务规则的最内层。
- `sync` 通过 `Repository`、`Router`、`SessionStore` 接口依赖能力，而不依赖具体实现。
- `relay` 通过 `OutboxStore`、`Publisher` 接口隔离 MySQL 与 Kafka。
- `cmd` 是唯一知道“接口由哪个具体结构体实现”的组合根。
- `observability` 通过 Observer 接口注入存储和 Relay，不反向控制业务流程。

## 5. 业务领域类图

Go 没有传统面向对象实体层，下面的“类图”表示领域结构体、枚举和纯函数之间的数据关系，而不是继承体系。

```mermaid
classDiagram
    direction LR

    class Identity {
        +uint64 UserID
        +string DeviceID
    }

    class UploadRequest {
        +uint64 CacheVersion
        +string DeviceID
        +int64 ClientNowMS
        +UploadItem[] Items
    }

    class UploadItem {
        +string OpID
        +uint64 BookID
        +OperationType Type
        +int64 ChangedAtMS
        +metadata
        +readingPosition
    }

    class NormalizedUpload {
        +uint64 CacheVersion
        +string DeviceID
        +int64 ReceivedAtMS
        +NormalizedItem[] Items
        +ItemResult[] Results
    }

    class NormalizedItem {
        +int OriginalIndex
        +string OpID
        +uint64 BookID
        +OperationType Type
        +int64 EffectiveChangedAtMS
    }

    class BookState {
        +uint64 BookID
        +string BookName
        +string Author
        +bool OnShelf
        +bool HasProgress
        +uint16 PercentBP
        +OperationType LastOpType
        +int64 LastChangedAtMS
        +uint64 LastChangeVersion
    }

    class ItemResult {
        +string OpID
        +ItemStatus Status
    }

    class MergeOutcome {
        +ItemResult[] Results
        +BookState[] Changed
    }

    class UploadOutcome {
        +uint64 CacheVersion
        +int ChangedStates
        +ItemResult[] Results
    }

    class PullProjection {
        +SyncMode Mode
        +uint64 TargetVersion
        +BookState[] States
    }

    class PullPage {
        +string SyncID
        +int Page
        +SyncMode Mode
        +BookState[] Items
        +int NextPage
        +uint64 CacheVersion
    }

    class OutboxEvent {
        +UUID EventID
        +uint16 SlotID
        +uint64 UserID
        +uint64 CacheVersion
        +byte[] Payload
        +uint16 RetryCount
        +UUID ClaimToken
    }

    class OperationType {
        <<enumeration>>
        ADD
        REMOVE
        UPDATE_PROGRESS
    }

    class ItemStatus {
        <<enumeration>>
        APPLIED_CLIENT_WINS
        MERGED_SERVER_WINS
        NO_CHANGE
        INVALID_TIMESTAMP
        INVALID_POSITION
    }

    class SyncMode {
        <<enumeration>>
        FULL
        DELTA
    }

    UploadRequest "1" *-- "1..200" UploadItem
    UploadItem --> OperationType
    UploadRequest ..> NormalizedUpload : NormalizeUpload
    NormalizedUpload "1" *-- "0..200" NormalizedItem
    NormalizedUpload "1" *-- "0..200" ItemResult
    NormalizedItem --> OperationType
    NormalizedUpload ..> MergeOutcome : MergeBatch(current)
    MergeOutcome "1" *-- "0..*" BookState : changed
    MergeOutcome "1" *-- "1..200" ItemResult
    ItemResult --> ItemStatus
    MergeOutcome ..> UploadOutcome : transaction commit
    PullProjection "1" *-- "0..*" BookState
    PullProjection ..> PullPage : paginate
    PullPage "1" *-- "0..200" BookState
    PullProjection --> SyncMode
    PullPage --> SyncMode
    BookState --> OperationType
    BookState ..> OutboxEvent : changed summary
    Identity ..> PullPage : owns sync session
    Identity ..> UploadRequest : submits
```

核心理解：`BookState` 是一书一行的当前聚合状态；`UploadItem` 是操作事实；`NormalizedItem` 是经过服务端时间修正、可以参与合并的操作；`ItemResult` 表示每个操作的裁决；`OutboxEvent` 只保存脱敏变更摘要，不保存书名、作者和阅读位置。

## 6. 应用端口与具体实现

```mermaid
classDiagram
    direction TB

    class SyncService {
        +Pull(ctx, Identity, PullRequest) PullPage
        +Upload(ctx, Identity, UploadRequest) UploadOutcome
    }
    class RouterPort {
        <<interface>>
        +Route(userID) Route
    }
    class RepositoryPort {
        <<interface>>
        +EnsureAccount(...)
        +LoadPull(...) PullProjection
        +Upload(...) UploadOutcome
    }
    class SessionStorePort {
        <<interface>>
        +Create(...) PullPage
        +Next(...) PullPage
    }
    class OutboxStorePort {
        <<interface>>
        +Claim(...)
        +MarkSent(...)
        +MarkFailed(...)
    }
    class PublisherPort {
        <<interface>>
        +Publish(topic, key, event)
    }
    class RoutingRouter {
        +Route(userID) Route
    }
    class MySQLRepository
    class RedisStore
    class Relay
    class KafkaPublisher
    class HTTPHandler

    HTTPHandler --> SyncService
    SyncService --> RouterPort
    SyncService --> RepositoryPort
    SyncService --> SessionStorePort
    RoutingRouter ..|> RouterPort
    MySQLRepository ..|> RepositoryPort
    RedisStore ..|> SessionStorePort
    Relay --> OutboxStorePort
    Relay --> PublisherPort
    MySQLRepository ..|> OutboxStorePort
    KafkaPublisher ..|> PublisherPort
```

这些接口分别定义在 [`internal/sync/contracts.go`](../internal/sync/contracts.go) 和 [`internal/relay/relay.go`](../internal/relay/relay.go)。测试可以用 Fake 实现替换端口，这也是 `cmd/*/main.go` 中 `dependencies` 结构能够进行启动测试的原因。

## 7. Pull 业务调用流程

```mermaid
sequenceDiagram
    autonumber
    actor Client as 客户端
    participant HTTP as httpapi.Handler
    participant Identity as IdentityProvider
    participant Service as sync.Service
    participant Router as routing.Router
    participant Repo as mysql.Repository
    participant MySQL
    participant Session as redis.Store
    participant Redis

    Client->>HTTP: GET /api/v1/shelf/list
    HTTP->>Identity: Identity(request)
    Identity-->>HTTP: userID + deviceID
    HTTP->>Service: Pull(identity, request)

    alt 后续页：请求带 sync_id
        Service->>Session: Next(identity, syncID, page)
        Session->>Redis: Lua 校验归属、页序并读取页
        Redis-->>Session: 固定版本页面
        Session-->>Service: PullPage
    else 第一页
        Service->>Router: Route(userID)
        Router-->>Service: cluster + slot + state table
        Service->>Repo: EnsureAccount(route, userID)
        Repo->>MySQL: INSERT IGNORE user_sync_clock
        Service->>Repo: LoadPull(route, userID, cacheVersion)
        Repo->>MySQL: REPEATABLE READ 只读快照
        MySQL-->>Repo: 版本 T + FULL/DELTA 状态
        Repo-->>Service: PullProjection

        alt 结果不超过 limit
            Service-->>HTTP: 最后一页 + cache_ver T
        else 结果超过 limit
            Service->>Session: Create(identity, projection, limit)
            Session->>Redis: 原子写入所有不可变页面，TTL 5 分钟
            Redis-->>Session: OK
            Session-->>Service: 第一页 + sync_id + next_page
        end
    end

    Service-->>HTTP: PullPage
    HTTP-->>Client: JSON 响应
```

Pull 的关键一致性规则：

- 第一页在 MySQL `REPEATABLE READ` 只读事务中同时读取账号版本和状态。
- FULL 查询只返回仍在书架的状态；DELTA 查询也返回墓碑，客户端据此删除本地书籍。
- 多页结果在 MySQL 事务内完整物化，事务结束后才写 Redis，不在翻页期间持有数据库快照。
- 只有末页携带 `cache_ver`，客户端收到末页后才能提交整个 staging 结果。

## 8. Upload 业务调用流程

```mermaid
sequenceDiagram
    autonumber
    actor Client as 客户端
    participant HTTP as httpapi.Handler
    participant Service as sync.Service
    participant Domain as domain
    participant Router as routing.Router
    participant Repo as mysql.Repository
    participant MySQL

    Client->>HTTP: POST /api/v1/shelf/update?cache_ver=S
    HTTP->>HTTP: 校验身份、Body、设备一致性、最多 200 条
    HTTP->>Service: Upload(identity, UploadRequest)
    Service->>Domain: NormalizeUpload(request, serverNow)
    Domain->>Domain: 校验字段并修正客户端时间
    Domain-->>Service: NormalizedUpload + 项级无效结果
    Service->>Router: Route(userID)
    Router-->>Service: cluster + slot + state/outbox table
    Service->>Repo: EnsureAccount()
    Service->>Repo: Upload(route, userID, normalized)
    Repo->>MySQL: BEGIN READ COMMITTED
    Repo->>MySQL: SELECT clock FOR UPDATE NOWAIT

    alt 未取得账号锁
        MySQL-->>Repo: lock conflict
        Repo-->>Service: ErrSyncBusy
        Service-->>HTTP: SYNC_BUSY
        HTTP-->>Client: SYNC_BUSY，整批不写
    else 请求版本 S != 当前版本
        Repo-->>Service: ErrCacheVersionStale
        Service-->>HTTP: CACHE_VER_STALE
        HTTP-->>Client: CACHE_VER_STALE，整批不写
    else 版本一致
        Repo->>MySQL: 读取本批涉及的 BookState
        Repo->>Domain: MergeBatch(current, normalized)
        Domain-->>Repo: ItemResult + Changed BookState

        alt 没有实际变化
            Repo->>MySQL: COMMIT，不增加版本、不写 Outbox
        else 存在实际变化
            Repo->>MySQL: 批量 UPSERT BookState
            Repo->>MySQL: clock S -> S+1
            Repo->>MySQL: INSERT 一条 OutboxEvent
            Repo->>MySQL: COMMIT 状态 + 版本 + Outbox
        end
        Repo-->>Service: UploadOutcome
        Service-->>HTTP: UploadOutcome
        HTTP-->>Client: cache_ver + item_results
    end
```

事务边界在 [`internal/storage/mysql/upload.go`](../internal/storage/mysql/upload.go)。业务合并在 [`internal/domain/merge.go`](../internal/domain/merge.go) 中以内存纯函数执行，存储层只负责读取当前状态、调用领域规则并原子持久化结果。

## 9. 书籍业务状态与合并规则

```mermaid
stateDiagram-v2
    [*] --> 不存在
    不存在 --> 在架_无进度: ADD
    不存在 --> 不存在: REMOVE / NO_CHANGE
    不存在 --> 不存在: UPDATE_PROGRESS / INVALID_POSITION

    在架_无进度 --> 在架_无进度: ADD
    在架_无进度 --> 在架_有进度: UPDATE_PROGRESS
    在架_无进度 --> 已移除_无进度: REMOVE

    在架_有进度 --> 在架_有进度: ADD / UPDATE_PROGRESS
    在架_有进度 --> 已移除_有进度: REMOVE

    已移除_无进度 --> 在架_无进度: ADD
    已移除_无进度 --> 已移除_无进度: REMOVE
    已移除_无进度 --> 已移除_有进度: UPDATE_PROGRESS

    已移除_有进度 --> 在架_有进度: ADD
    已移除_有进度 --> 已移除_有进度: REMOVE / UPDATE_PROGRESS
```

这里的“有进度/无进度”由 `HasProgress` 表示，“在架/已移除”由 `OnShelf` 表示，两者相互独立。ADD 负责更新元数据并重新上架，但不会清空已有进度；UPDATE_PROGRESS 只更新阅读位置，不改变上下架状态。

状态迁移还受有效操作时间控制：

| 条件 | 结果 |
|---|---|
| 操作时间晚于当前状态 | `APPLIED_CLIENT_WINS`，应用客户端操作 |
| 操作时间早于当前状态 | `MERGED_SERVER_WINS`，保留服务端状态 |
| 时间相同、目标内容相同 | `NO_CHANGE` |
| 时间相同、目标内容不同 | `INVALID_TIMESTAMP` |
| 同一本书同一有效时间出现冲突操作 | 该时间组全部 `INVALID_TIMESTAMP` |
| UPDATE_PROGRESS 找不到书籍元数据 | `INVALID_POSITION` |

同一个 Upload 内的操作先按 `book_id` 分组，再按 `EffectiveChangedAtMS` 排序，所以请求数组顺序不决定最终状态；响应通过 `OriginalIndex` 恢复成原请求顺序。

## 10. Outbox 异步发布流程

```mermaid
sequenceDiagram
    autonumber
    participant Worker as Relay Target Worker
    participant Store as mysql.Repository
    participant MySQL
    participant Publisher as kafka.Publisher
    participant Kafka
    participant Metrics

    loop 每个 Target 独立轮询
        Worker->>Store: Claim(route, now, leaseUntil, 1)
        Store->>MySQL: BEGIN READ COMMITTED
        Store->>MySQL: SELECT ... FOR UPDATE SKIP LOCKED
        Store->>MySQL: PENDING -> PROCESSING + claim_token + lease
        Store->>MySQL: COMMIT
        Store-->>Worker: 至多 1 个 OutboxEvent

        alt 没有可领取事件
            Worker->>Worker: 等待 PollInterval
        else 领取成功
            Worker->>Publisher: Publish(state.changed, userID, event)
            Publisher->>Kafka: ProduceSync，等待 ISR 确认
            Kafka-->>Publisher: ACK / Error

            alt 状态 Topic 成功
                Worker->>Publisher: Publish(audit, userID, event)
                Publisher->>Kafka: ProduceSync
            end

            alt 两个 Topic 都成功
                Worker->>Store: MarkSent(event, claim_token)
                Store->>MySQL: PROCESSING -> SENT
                Worker->>Metrics: ObserveOutboxPublished
            else 任一 Topic 失败
                Worker->>Store: MarkFailed(retryCount, availableAt)
                Store->>MySQL: PROCESSING -> PENDING 或 DEAD
                Worker->>Metrics: ObserveOutboxRetry
            end
        end
    end
```

这里有三个重要边界：

1. Claim 事务提交后才调用 Kafka，发布期间不持 MySQL 行锁。
2. `claim_token` 是租约所有权凭证，旧 Worker 不能完成已被重新领取的事件。
3. Kafka 采用至少一次投递；如果 Kafka 已接收但 `MarkSent` 失败，事件会再次发布，消费者必须按 `event_id` 幂等。

## 11. 业务数据与物理表关系

```mermaid
erDiagram
    USER_SYNC_CLOCK ||--o{ USER_BOOK_STATE : "同账号版本约束"
    USER_SYNC_CLOCK ||--o{ OUTBOX_EVENT : "同账号变更版本"

    USER_SYNC_CLOCK {
        uint16 slot_id PK
        uint64 user_id PK
        uint64 current_cache_ver
        uint64 min_retained_cache_ver
        datetime updated_at
    }

    USER_BOOK_STATE {
        uint16 slot_id PK
        uint64 user_id PK
        uint64 book_id PK
        string book_name
        string author
        bool shelf_status
        uint16 percent_bp
        string last_op_type
        uint64 last_changed_at_ms
        uint64 last_change_ver
    }

    OUTBOX_EVENT {
        uuid event_id PK
        uint16 slot_id
        uint64 user_id
        uint64 cache_ver
        json payload
        uint8 status
        uuid claim_token
        uint16 retry_count
        datetime available_at
    }
```

这三个关系是逻辑关系，DDL 没有声明外键。每个用户通过同一个哈希结果被路由到一个集群，并落到 1 张 `user_book_state_NNN` 和 1 张 `outbox_event_NN`；`user_sync_clock` 在集群内不分表，是账号级版本和并发锁的中心。

```text
h = xxHash64(big-endian user_id)
slot_id = h & 255
state_table = user_book_state_[(h >> 8) & 127]
outbox_table = outbox_event_[(h >> 15) & 3]
cluster = slot_map[slot_id]
```

## 12. 错误如何跨层传播

```mermaid
flowchart LR
    mysql["MySQL / Redis 原始错误"] --> category["sync.storageFailure\n记录来源和可重试性"]
    domain["领域稳定错误"] --> classify["httpapi.classifyError"]
    category --> classify
    classify --> http["HTTP 状态 + 稳定错误码"]
    http --> client["客户端按错误码决定\n保留 pending / 重拉 / 稍后重试"]
```

| 稳定错误 | 产生层 | 客户端含义 |
|---|---|---|
| `CACHE_VER_STALE` | MySQL Upload 版本检查 | 本批未写，保留 pending，先 Pull 新版本 |
| `SYNC_BUSY` | MySQL `NOWAIT` 锁冲突 | 本批未写，保留 pending，稍后重新发起同步 |
| `PAGE_OUT_OF_ORDER` | Redis Lua 页序检查 | 当前分页请求不符合顺序 |
| `SYNC_SESSION_EXPIRED` | Redis 会话不存在 | 丢弃 staging，从原本地版本重启 Pull |
| `COMMIT_UNKNOWN` | MySQL Commit 返回不确定 | 不可假设失败，保留 pending 并从 Pull 恢复 |
| `TEMPORARY_UNAVAILABLE` | 可重试基础设施错误 | 服务暂不可用，不清理未确认操作 |

## 13. 推荐源码阅读顺序

建议按一条真实请求逐层向下阅读，而不是按目录字母顺序阅读：

1. 从 [`cmd/bookshelf-api/main.go`](../cmd/bookshelf-api/main.go) 的 `run` 看清对象如何装配。
2. 阅读 [`internal/transport/httpapi/handler.go`](../internal/transport/httpapi/handler.go) 的路由、身份和 DTO 边界。
3. 阅读 [`internal/sync/contracts.go`](../internal/sync/contracts.go) 和 [`service.go`](../internal/sync/service.go)，理解应用层只依赖接口。
4. 阅读 [`internal/domain/model.go`](../internal/domain/model.go)、[`normalize.go`](../internal/domain/normalize.go) 和 [`merge.go`](../internal/domain/merge.go)，理解核心业务规则。
5. 顺着 Pull 阅读 [`internal/storage/mysql/pull.go`](../internal/storage/mysql/pull.go) 和 [`internal/session/redis/store.go`](../internal/session/redis/store.go)。
6. 顺着 Upload 阅读 [`internal/storage/mysql/upload.go`](../internal/storage/mysql/upload.go)，重点关注事务、账号锁和 Outbox 同事务写入。
7. 从 [`cmd/outbox-relay/main.go`](../cmd/outbox-relay/main.go) 进入 [`internal/relay/relay.go`](../internal/relay/relay.go)，再读 [`outbox.go`](../internal/storage/mysql/outbox.go) 和 [`publisher.go`](../internal/messaging/kafka/publisher.go)。
8. 最后阅读 [`internal/routing/router.go`](../internal/routing/router.go)、Schema 和可观测性，补全分片及运行保障知识。

每读完一层，优先阅读相邻的 `_test.go`。这个项目的接口边界、事务语义、异常恢复和启动关闭行为都有针对性测试，测试往往比实现更直接地表达“不允许改变的契约”。
