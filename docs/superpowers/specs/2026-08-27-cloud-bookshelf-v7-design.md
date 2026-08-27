# 云书架 v7 项目开发规格

日期：2026-08-27  
状态：已确认，待实施  
依据：`cloud-bookshelf-core-technical-design-v7.md`

## 1. 目标与范围

从零建设可本地运行、可测试、可演进到生产环境的云书架服务端。实现必须以 v7 为协议和一致性语义的唯一依据：PolarDB MySQL 是用户书架事实源，Redis 仅保存多页 `pull` 的不可变分页会话，Kafka 由 Transactional Outbox 异步投递。

本次交付包括：

- Go API 服务，提供 `pull`、`upload`、健康检查和指标接口。
- Go Outbox Relay，负责领取、发布、重试、租约恢复和 DEAD 处理。
- 双 MySQL 实例的本地分片拓扑，模拟两个 PolarDB MySQL 集群。
- Redis 分页会话及原子 Lua 翻页。
- Kafka KRaft 本地环境、状态与审计 Topic。
- 266 张核心业务表的自动化迁移：每个 MySQL 实例包含 128 张状态表、1 张账号版本表和 4 张 Outbox 表。
- 单元、集成、端到端、故障和基准测试，以及 k6 压测入口。
- Docker Compose、Makefile、配置样例和运行文档。

客户端代码、自定义分组、拖动排序、书签批注、实时推送、管理后台、跨地域灾备和历史接口兼容不在本次范围。90 秒手动刷新频控属于客户端策略，服务端不使用 Redis 保存频控状态。

## 2. 交付形态

项目使用一个 Go module 和两个可独立部署的命令：

```text
cmd/bookshelf-api       HTTP API 进程
cmd/outbox-relay        Outbox Relay 进程
internal/config         配置加载与校验
internal/domain         领域模型、归并规则、错误码
internal/routing        用户哈希、槽位和物理表路由
internal/sync           pull/upload 用例编排
internal/storage/mysql  MySQL 仓储与事务实现
internal/session/redis  Redis 分页会话
internal/messaging      Kafka 发布与 Relay 状态机
internal/transport/http HTTP DTO、中间件和错误映射
migrations              MySQL Schema 生成与迁移
deploy                  Docker Compose 和运行配置
scripts                 smoke、Topic 初始化和压测脚本
```

API 与 Relay 共用领域、路由、配置和基础设施包，但没有进程内共享状态。Relay 可以在后续独立扩缩容，无需修改 API 或数据库协议。

## 3. 架构边界

### 3.1 领域层

领域层定义书架状态、操作、阅读位置、逐项结果和稳定错误，不导入 SQL、Redis、Kafka 或 HTTP 包。合并函数接收当前状态和归一化操作，返回逐项结果与实际变化集合。只有实际变化集合非空时才能推进账号版本。

### 3.2 路由层

使用固定 Hash64 实现以下映射：

```text
h = Hash64(user_id)
slot_id = h & 255
cluster_id = slot_route[slot_id]
state_table_id = (h >> 8) & 127
outbox_table_id = (h >> 15) & 3
```

默认 `cluster_id = slot_id & 1`。路由器只从预生成的 `user_book_state_000..127` 和 `outbox_event_00..03` 白名单返回表名。客户端输入不得进入 SQL 标识符。

Hash64 固定为 xxHash64：将无符号 `user_id` 编码成 8 字节大端序后，以 seed 0 计算哈希。算法、字节序和固定测试向量必须写入测试，避免不同版本改变用户路由。槽位映射通过配置加载并要求完整覆盖 0 到 255；启动时拒绝重复、缺失或未知集群。

### 3.3 身份边界

生产环境假定网关已经认证用户和设备。服务使用可替换的身份提取接口；本地模式从 `X-User-ID` 和 `X-Device-ID` 读取可信身份。设备 ID 必须是规范 UUID，进入数据库前转换为 16 字节。请求体不能设置 `user_id`，`upload` 请求体中的 `device_id` 必须与身份上下文一致。

账号版本行按 v7 应在启用云书架时预创建。由于本项目不包含账号服务，自包含实现会在第一次认证请求前通过幂等插入初始化 `current_cache_ver=0` 和 `min_retained_cache_ver=0`。生产接入账号启用事件后可关闭懒初始化。

## 4. 数据模型与迁移

迁移完整覆盖 v7 2.3 至 2.5 节字段及索引。所有时间使用 UTC；业务行为时间使用毫秒整数，数据库提交时间使用 `DATETIME(3)`。

状态表主键是 `(slot_id, user_id, book_id)`，并包含列表索引和增量索引。移出书架只写墓碑，不清除书籍元数据或阅读进度。

账号版本表主键是 `(slot_id, user_id)`。任何状态写入都必须先锁定该行，并在同一事务更新状态、账号版本和 Outbox。

Outbox 表使用 16 字节 UUIDv7 主键，包含租约、重试、错误和发布时间字段。Schema 版本在两个实例上必须一致；迁移命令对两个实例逐一执行，任一失败则退出非零状态。

## 5. `pull` 数据流

### 5.1 第一页

1. HTTP 层认证身份，校验 `page=1`、`limit=1..200` 和可选 `cache_ver`。
2. 路由器选择唯一 MySQL 集群和状态表。
3. 仓储在写节点开启 `REPEATABLE READ` 只读一致性快照。
4. 在同一读取视图中读取 `current_cache_ver=T`、`min_retained_cache_ver` 和书架状态。
5. 按以下规则选择同步模式：
   - 客户端版本等于 T：空 `DELTA`。
   - 客户端版本缺失、为 0、超过 T 或早于最小保留版本：`FULL`。
   - 其他有效旧版本：`DELTA`。
6. `FULL` 只查询在架项；`DELTA` 查询 `client_ver < last_change_ver <= T` 的最终状态和墓碑。
7. 结果按 `last_changed_at_ms DESC, book_id ASC` 排序，并在快照事务内全部物化。

单页结果直接提交事务并返回 `next_page=null` 和 `cache_ver=T`。多页结果先提交数据库事务，再编码、压缩并创建 Redis 会话；Redis 成功后才能返回第一页。

### 5.2 多页会话

会话 Key 为 `bs:sync-session:{uid_hash}:{sync_id}`，`sync_id` 至少使用 128 位安全随机值。会话是一个固定五分钟、访问不续期的 Redis HASH，保存归属、版本、模式、页数、页序和压缩页面。

创建通过 `MULTI/EXEC` 原子写入 HASH 和 TTL。全部压缩页面合计不得超过 4 MiB，超过则返回 `SYNC_RESULT_TOO_LARGE`，且不向客户端返回第一页。

后续页只接受 `sync_id + page`。Lua 脚本在单 Key 内完成：

- 用户和设备归属校验。
- 当前期待页推进。
- 上一已返回页幂等重放。
- 跳页拒绝并返回期待页。
- 末页返回唯一可提交的 `cache_ver`。

Redis 故障不改变 MySQL 事实。单页同步可继续成功；多页会话创建或读取失败时客户端必须使用原版本重启。

## 6. `upload` 数据流

### 6.1 请求归一化

请求包含查询参数 `cache_ver`，以及 `device_id`、`client_now_ms` 和 1 至 200 条操作。每条操作包含 `op_id`、`book_id`、`type`、`changed_at_ms` 及类型对应载荷。

服务在事务外记录 `server_received_at_ms`，计算：

```text
effective_changed_at_ms = changed_at_ms + (server_received_at_ms - client_now_ms)
```

`client_now_ms` 和 `changed_at_ms` 必须为正数，操作时间不得晚于客户端当前时间五分钟以上。离线旧操作不因年龄直接失效，由服务器当前状态的时间戳决定胜负。

`ADD` 必须包含非空书名和作者；`UPDATE_PROGRESS` 必须包含合法章节、内容版本、锚点偏移和 `percent_bp=0..10000`；`REMOVE` 不要求载荷。同一请求内 `op_id` 必须为规范 UUID 且不得重复，重复时整个请求按顶层参数错误拒绝。其他非法条目返回 `INVALID_TIMESTAMP` 或 `INVALID_POSITION`，不阻止同批其他合法条目。

同一本书的合法操作按校正时间升序归并。相同时间且目标内容冲突的操作均返回 `INVALID_TIMESTAMP`，不通过请求顺序或设备 ID 随机覆盖；相同时间且目标内容相同可以归并为一次候选变化。

### 6.2 数据库事务

1. 路由到用户唯一集群、状态表和 Outbox 表。
2. 开启 `READ COMMITTED` 事务。
3. 使用 `SELECT ... FOR UPDATE NOWAIT` 锁账号版本行。
4. 锁失败返回 `SYNC_BUSY`；请求版本不等于当前版本返回 `CACHE_VER_STALE`。两者都整批不写。
5. 使用一次 `IN` 查询读取最多 200 本书的当前状态，不追加状态行显式读锁。
6. 在内存逐项合并：时间较旧返回 `MERGED_SERVER_WINS`；状态相同返回 `NO_CHANGE`；时间较新且状态变化返回 `APPLIED_CLIENT_WINS`。
7. 若无实际变化，提交只读事务并返回原版本。
8. 若有变化，将状态按 `book_id` 排序，每 50 条执行一次批量 Upsert；所有分段共用一个事务和 `next_ver=current_ver+1`。
9. 更新账号版本并写入一条 `PENDING` Outbox。
10. 提交成功后返回 `next_ver` 和逐项结果。

`ADD` 更新成员状态、加入时间及书籍快照；不存在状态行时由 `ADD` 创建，并将未提供的进度字段初始化为空。`REMOVE` 更新成员状态和移出时间但保留阅读历史，不存在状态行时返回 `NO_CHANGE`。`UPDATE_PROGRESS` 只更新阅读位置和最近阅读时间，不存在状态行时返回 `INVALID_POSITION`，因为 v7 的非空书籍元数据无法由进度载荷构造。

数据库提交错误一律视为结果未知。服务不返回虚假成功；客户端保留 pending，下一轮先 `pull`，再由已提交状态的相同内容吸收重复操作。

## 7. Outbox Relay

Relay 为两个集群的四张 Outbox 表分别运行有界轮询任务。每轮使用 `FOR UPDATE SKIP LOCKED` 领取 `PENDING` 或租约已到期的 `PROCESSING` 事件，在短事务内写入 `PROCESSING`、租约截止时间和领取信息，然后立即提交。

Kafka 调用期间不持有数据库锁。事件以 `user_id` 为分区 Key，以 `event_id` 为幂等 Key，依次发布到：

- `bookshelf.state.changed.v1`
- `bookshelf.audit.v1`

两个 Topic 都确认后才把事件标记为 `SENT`。任一失败则增加 `retry_count`，按带抖动的指数退避设置 `available_at`。部分发布成功后重试可能产生重复消息，这是设计允许的至少一次语义；消费者必须持久化 `event_id` 去重。

超过配置的最大重试次数后标记 `DEAD` 并记录稳定错误码。Kafka 故障只造成 Outbox 积压，不回滚已提交的用户状态，也不改变 API 已返回结果。

## 8. HTTP 契约

### 8.1 接口

| 接口 | 用途 |
|---|---|
| `GET /api/v1/shelf/list` | 第一页或 Redis 后续页 |
| `POST /api/v1/shelf/update?cache_ver=N` | 上传最多 200 条操作 |
| `GET /health/live` | 进程存活检查 |
| `GET /health/ready` | 当前进程所需依赖的就绪检查 |
| `GET /metrics` | Prometheus 指标 |

所有 64 位 ID 在 JSON 中使用十进制字符串。所有成功和错误响应包含 `request_id` 与 `server_time_ms`。JSON 使用严格解析，拒绝未知字段和超限请求体。

### 8.2 错误状态

| HTTP 状态 | 稳定错误 |
|---:|---|
| 400 | 顶层参数、JSON 或身份字段格式错误 |
| 401 | 缺少或无效身份 |
| 403 | `SYNC_SESSION_FORBIDDEN` |
| 409 | `CACHE_VER_STALE`、`SYNC_BUSY`、`PAGE_OUT_OF_ORDER` |
| 410 | `SYNC_SESSION_EXPIRED` |
| 413 | `BATCH_LIMIT_EXCEEDED`、`SYNC_RESULT_TOO_LARGE` |
| 500 | 未分类内部错误 |
| 503 | MySQL/Redis 暂时不可用、提交结果未知 |

`INVALID_TIMESTAMP` 和 `INVALID_POSITION` 是成功 `upload` 响应中的逐项结果，不把同批其他合法条目变成 HTTP 失败。响应和日志不得暴露 SQL、Redis Key、Kafka 地址、堆栈或业务载荷。

## 9. 配置、可观测性与安全

配置来自环境变量，启动时完整校验。敏感值不提供生产默认值，也不写入仓库。API 和 Relay 都配置数据库连接池、依赖超时、HTTP 超时、轮询批量、租约、重试和优雅关闭窗口。API 就绪检查要求两个 MySQL 写连接和 Redis 可用；Relay 就绪检查要求两个 MySQL 写连接和 Kafka 可用。Kafka 不是 API 的同步依赖。

日志为结构化 JSON，允许记录 `request_id`、`trace_id`、集群、槽位、表号和稳定错误码；禁止记录书名、作者、阅读位置、完整请求体或 Kafka 载荷。

Prometheus 指标至少覆盖：

- HTTP 请求量、延迟、状态和稳定错误码。
- `pull` 模式、页数、会话大小和 Redis 异常。
- `upload` 批量、实际变化数、版本冲突和锁冲突。
- MySQL 连接池、事务时长和提交未知。
- Outbox 最老年龄、各状态数量、发布延迟、重试和 DEAD。

本地可信头仅在显式开发模式启用。服务限制请求体大小、字段长度和批量数量；分页会话绑定用户及设备；安全随机值使用 `crypto/rand`。

## 10. 测试设计

### 10.1 单元测试

- Hash64 固定向量、256 槽位和 128/4 表路由。
- 表名白名单与非法配置拒绝。
- 时间校正、类型字段校验、相同时间冲突和同书批内归并。
- `ADD`、`REMOVE`、`UPDATE_PROGRESS` 状态变换。
- `APPLIED_CLIENT_WINS`、`MERGED_SERVER_WINS`、`NO_CHANGE` 和逐项错误。
- 只有实际变化才推进版本并生成 Outbox。
- HTTP 错误映射、Relay 租约和退避计算。

### 10.2 集成测试

使用真实 MySQL 8 和 Redis 验证：

- Schema 数量、字段、索引和双实例一致性。
- 一致性快照中的版本和状态投影。
- FULL、空 DELTA、增量和墓碑。
- `NOWAIT` 锁冲突、版本 CAS 和无变化事务。
- 分段 Upsert、账号版本、状态和 Outbox 原子提交及回滚。
- Redis 会话原子创建、期待页、上一页重放、跳页、越权、损坏和过期。

### 10.3 端到端与故障测试

Docker Compose 环境覆盖首次账号、单页、多页、超过 200 条上传、连续批次、并发设备、旧版本和 Kafka Relay。故障场景覆盖 Redis 中断、Kafka 中断、服务重启后的租约恢复，以及注入式 MySQL 提交结果未知。

验收命令：

```bash
go test ./...
go test -race ./...
go test -tags=integration ./...
docker compose config
make smoke
```

项目同时提供 Go benchmark 和 k6 压测脚本，报告 API 延迟、SQL 放大、锁冲突和 Outbox 积压。v7 的每集群 35000 SQL QPS 是目标 PolarDB 环境验收门槛；本地 Docker 只验证压测流程与功能正确性，不声明达到生产容量。

## 11. 完成标准

只有满足以下条件才视为本项目开发完成：

- 两个命令可以构建并在 Docker Compose 中启动。
- v7 的 `pull` 第一页、`pull` 后续页和 `upload` 三种核心接口形态及全部核心错误码有自动化覆盖。
- 双集群路由、266 张表、事务原子性、不可变分页和至少一次 Outbox 语义得到集成测试证明。
- Kafka 故障不影响已提交 API 结果，Redis 故障不改变 MySQL 事实。
- 单元测试、竞态测试、集成测试、Compose 配置和 smoke 测试通过。
- README 能使新开发者从空环境完成启动、迁移、调用和验证。
- 未使用 Redis 保存账号版本、用户锁、上传幂等或刷新频控状态。
