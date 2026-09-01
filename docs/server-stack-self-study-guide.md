# CloudBook 服务端技术栈自学指南

本文以图片中的服务端技术栈知识树为大纲，围绕 Golang、Redis、MySQL、Kafka、接口设计与安全五个主题展开。目标不是罗列术语，而是回答三个问题：它解决什么问题、怎样正确使用、在 CloudBook 中落在哪里。

本文使用以下标记：

- **项目现状**：当前 CloudBook 已经实现，可以直接顺着源码学习。
- **扩展知识**：服务端开发常见能力，但当前项目未必使用，不能当作 CloudBook 现状。
- **简短示例**：只展示关键用法，省略与主题无关的初始化和错误包装。

建议先阅读 [`business-architecture-guide.md`](business-architecture-guide.md)，了解三个程序入口和 Pull、Upload、Outbox 主流程，再按本文补齐各项技术。

## 1. 技术栈全景

一次完整云同步链路会穿过以下边界：

```mermaid
flowchart LR
    client["客户端"] --> http["HTTP 接口\n鉴权与参数校验"]
    http --> service["Go 应用层\n用例编排"]
    service --> mysql["MySQL\n状态、版本、Outbox"]
    service --> redis["Redis\nPull 分页会话"]
    mysql --> relay["Go Relay\n租约与重试"]
    relay --> kafka["Kafka\n状态与审计事件"]
```

各组件的责任应保持清晰：

| 技术 | 主要责任 | 不应承担的责任 |
|---|---|---|
| Golang | 编排用例、执行领域规则、管理并发和生命周期 | 用进程内内存代替持久化和跨实例协调 |
| Redis | 低延迟临时状态、原子脚本、带 TTL 的会话 | 保存唯一且不可重建的业务事实 |
| MySQL | 持久状态、事务、一致性约束和查询 | 在长事务中调用 Kafka 等外部服务 |
| Kafka | 异步事件传递、解耦生产者与消费者 | 直接替代业务数据库事务 |
| HTTP API | 稳定协议、鉴权、校验、错误语义 | 向客户端暴露内部错误和表结构 |

## 2. Golang 与服务端基础

### 2.1 项目分层

分层的目的不是增加目录，而是控制依赖方向。CloudBook 的核心关系是：

```text
cmd 组合根
  -> transport/httpapi 入口适配器
  -> sync / relay 应用层
  -> domain 领域规则
  -> storage/mysql、session/redis、messaging/kafka 基础设施适配器
```

**项目现状**：

- [`internal/domain`](../internal/domain) 不依赖数据库、Redis、Kafka 或 HTTP。
- [`internal/sync/contracts.go`](../internal/sync/contracts.go) 声明应用层所需接口。
- [`cmd/bookshelf-api/main.go`](../cmd/bookshelf-api/main.go) 创建具体实现并完成依赖注入。

一个小接口可以隔离基础设施：

```go
type SessionStore interface {
    Create(context.Context, domain.Identity, domain.PullProjection, int) (domain.PullPage, error)
    Next(context.Context, domain.Identity, string, int) (domain.PullPage, error)
}
```

业务服务只依赖 `SessionStore`，生产环境注入 Redis，单元测试注入 Fake。这样测试不需要启动真实 Redis。

### 2.2 配置与日志

配置通常来自环境变量或配置中心，应在进程启动时集中加载并校验，避免业务执行到一半才发现缺少配置。

**项目现状**：[`internal/config/config.go`](../internal/config/config.go) 分别提供 `LoadAPI`、`LoadRelay` 和 `LoadMigration`。各程序只加载自己需要的配置，因此 API 不需要 Kafka 配置，Relay 不需要 Redis 配置。

简短配置示例：

```go
func loadPort() (string, error) {
    port := os.Getenv("HTTP_PORT")
    if port == "" {
        return "", errors.New("HTTP_PORT is required")
    }
    return port, nil
}
```

日志应结构化并携带可检索字段，不要把所有信息拼成一句字符串：

```go
logger.Info("bookshelf request complete",
    "request_id", requestID,
    "route", "upload",
    "status", 200,
    "code", "OK",
)
```

建议记录稳定标识、耗时和结果分类；不要记录密码、完整令牌、书籍隐私字段或原始基础设施错误。

### 2.3 统一错误处理

Go 使用显式 `error`。合理做法是保留错误因果链，在边界处统一映射，而不是每一层自行生成 HTTP 响应。

```go
if err := repository.Save(ctx, state); err != nil {
    return fmt.Errorf("save book state: %w", err)
}
```

调用方可以用 `errors.Is` 判断稳定错误：

```go
if errors.Is(err, domain.ErrCacheVersionStale) {
    // 映射为 HTTP 409 + CACHE_VER_STALE
}
```

**项目现状**：

- [`internal/sync/service.go`](../internal/sync/service.go) 标记 MySQL/Redis 来源和可重试性。
- [`internal/transport/httpapi/errors.go`](../internal/transport/httpapi/errors.go) 将领域错误统一映射为 HTTP 状态码和稳定错误码。
- 客户端只能依赖 `CACHE_VER_STALE` 等稳定代码，不能依赖内部错误文本。

### 2.4 HTTP 接口开发

一个 HTTP Handler 通常只做四件事：读取身份、解析并校验输入、调用应用服务、序列化输出。领域合并和 SQL 不应写在 Handler 中。

```go
func (h *handler) getBook(w http.ResponseWriter, r *http.Request) {
    id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
    if err != nil || id == 0 {
        http.Error(w, "invalid id", http.StatusBadRequest)
        return
    }
    book, err := h.service.Get(r.Context(), id)
    if err != nil {
        h.writeError(w, r, err)
        return
    }
    h.writeJSON(w, r, http.StatusOK, book)
}
```

**项目现状**：[`internal/transport/httpapi/handler.go`](../internal/transport/httpapi/handler.go) 使用 Go 1.23 标准库 `http.ServeMux` 注册方法和路径：

```go
mux.HandleFunc("GET /api/v1/shelf/list", handler.pull)
mux.HandleFunc("POST /api/v1/shelf/update", handler.upload)
```

输入校验至少包括：必填字段、数值范围、字符串长度、枚举值、请求体大小、未知字段、批量上限和身份一致性。CloudBook 将请求体限制为 1 MiB，上传批次限制为 200 项。

### 2.5 单元测试

单元测试验证一个边界的行为，不依赖真实外部服务。应用层通过小接口注入 Fake，存储层可以用 SQL Mock 验证事务顺序。

```go
type fakeRepository struct {
    outcome domain.UploadOutcome
    err     error
}

func (f fakeRepository) Upload(
    context.Context, routing.Route, uint64, domain.NormalizedUpload,
) (domain.UploadOutcome, error) {
    return f.outcome, f.err
}
```

常见测试层次：

| 层次 | 验证内容 | CloudBook 示例 |
|---|---|---|
| 纯函数单测 | 时间修正、合并规则 | [`internal/domain/merge_test.go`](../internal/domain/merge_test.go) |
| Handler 单测 | 参数、状态码、JSON | [`internal/transport/httpapi/handler_test.go`](../internal/transport/httpapi/handler_test.go) |
| 存储单测 | SQL、事务、锁和提交 | [`internal/storage/mysql/upload_test.go`](../internal/storage/mysql/upload_test.go) |
| 组件测试 | Redis Lua 与会话状态 | [`internal/session/redis/store_test.go`](../internal/session/redis/store_test.go) |
| 集成测试 | 真实依赖与完整链路 | [`tests/integration`](../tests/integration) |

### 2.6 Goroutine 与 Channel

Goroutine 适合运行可独立等待的并发任务，Channel 适合传递结果或完成信号。启动 Goroutine 时必须回答：谁取消它、谁等待它、它如何报告错误。

```go
done := make(chan error, 1)
go func() { done <- server.ListenAndServe() }()

select {
case err := <-done:
    return err
case <-ctx.Done():
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    return server.Shutdown(shutdownCtx)
}
```

**项目现状**：

- API 将 HTTP Server 放入 Goroutine，主流程等待退出信号。
- Relay 同时启动 Worker 和探针 HTTP Server，任一进程异常退出都会取消共享 Context。
- [`internal/relay/relay.go`](../internal/relay/relay.go) 为 8 个 Outbox Target 各启动一个 Worker，并通过 `sync.WaitGroup` 等待全部退出。

不要为每条消息无限创建 Goroutine。并发数量应受 Worker 数、队列容量或信号量控制，否则下游变慢时会耗尽内存和连接池。

### 2.7 Context

`context.Context` 传递取消信号、截止时间和请求范围元数据。它应作为函数第一个参数向下传递，不能存入长期存在的结构体。

```go
publishCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
defer cancel()

if err := publisher.Publish(publishCtx, event); err != nil {
    return err
}
```

数据库、Redis、Kafka 和 HTTP 调用都应使用同一请求 Context 或它的子 Context。超时后，下游调用才能尽快释放资源。

### 2.8 锁与并发安全

Go 的并发安全先考虑“避免共享”，再考虑 Channel，最后才是 `sync.Mutex`。锁保护的是进程内内存，不能协调多个服务实例。

```go
type Counter struct {
    mu sync.Mutex
    n  int
}

func (c *Counter) Add() {
    c.mu.Lock()
    defer c.mu.Unlock()
    c.n++
}
```

跨实例并发应由数据库锁、Redis 原子操作、消息分区或业务版本号处理。验证 Go 代码是否存在数据竞争可运行：

```bash
go test -race ./...
```

## 3. Redis

### 3.1 常用数据结构

Redis 的数据结构选择应由访问模式决定，而不是把所有值都序列化成一段 JSON。

#### String

适合缓存对象、计数器、开关和短期令牌。

```redis
SET book:42 '{"name":"Cloud Native Go"}' EX 300
GET book:42
INCR metrics:book:views:42
```

#### Hash

适合一个对象包含多个可单独读写的字段。

```redis
HSET user:1001 name "Alice" level "3"
HGET user:1001 name
HGETALL user:1001
```

**项目现状**：Pull 分页会话使用一个 Hash 保存身份、版本、页数、最后已服务页和压缩页面：

```text
bs:sync-session:<user-hash>:<sync-id>
  user_id
  device_id
  target_version
  page_count
  last_served_page
  page:1 ... page:N
```

实现位于 [`internal/session/redis/store.go`](../internal/session/redis/store.go)。

#### Set

适合无序去重集合和集合运算。

```redis
SADD user:1001:tags sci-fi favorite
SISMEMBER user:1001:tags favorite
SINTER user:1001:tags user:1002:tags
```

#### Sorted Set

适合排行榜、按时间排序和延迟任务索引。成员唯一，`score` 决定顺序。

```redis
ZADD reading:recent 1725000000000 book:42
ZREVRANGE reading:recent 0 9 WITHSCORES
```

**扩展知识**：CloudBook 当前分页会话只使用 Hash，没有使用 Set 或 Sorted Set。

### 3.2 Key 与 Value 设计

Key 应具备命名空间、业务主体和唯一标识：

```text
<service>:<purpose>:<owner>:<id>
bookshelf:book:1001:42
```

好的 Key 设计需要考虑：

- 能否定位归属，避免不同业务冲突。
- 是否包含敏感明文；必要时使用不可逆哈希。
- 是否可能形成单个超大 Value。
- Redis Cluster 下需要一起操作的 Key 是否使用相同 Hash Tag。

CloudBook 会话 Key 使用用户哈希而不是直接暴露用户 ID，并把一次会话的所有字段放进同一个 Hash，从而让 Lua 只访问一个 Key。

### 3.3 TTL 与淘汰策略

缓存和临时会话必须设置 TTL，避免数据无限增长：

```go
err := client.Set(ctx, "book:42", payload, 5*time.Minute).Err()
```

TTL 与淘汰不是同一件事：

- TTL 决定 Key 何时逻辑过期。
- `maxmemory-policy` 决定内存不足时 Redis 淘汰哪些 Key。
- 没有 TTL 的 Key 在 `volatile-*` 策略下不会被淘汰。

**项目现状**：Pull 会话 TTL 固定为 5 分钟。读取后故意不续期，防止客户端不断翻页让会话永久存活。创建会话时通过事务 Pipeline 同时执行 `HSET` 和 `PEXPIRE`。

### 3.4 缓存更新策略

常见模式是 Cache Aside：

```text
读：先读缓存 -> 未命中则读数据库 -> 回填缓存
写：先提交数据库 -> 删除缓存
```

删除通常比直接更新缓存稳妥，因为缓存对象可能由多张表组合而成。伪代码：

```go
if err := repository.Update(ctx, book); err != nil {
    return err
}
_ = cache.Del(ctx, cacheKey(book.ID)).Err()
```

这仍存在数据库已成功、缓存删除失败的短暂不一致。可根据业务要求增加重试消息、短 TTL、版本号或订阅数据库变更。

**项目现状**：CloudBook Redis 保存的是不可变 Pull 快照，不是 MySQL 书架状态缓存，因此 Upload 后不需要删除 Redis 页面。旧会话继续返回它创建时的固定版本，这是协议的一部分。

### 3.5 缓存穿透、击穿和雪崩

| 问题 | 表现 | 常见措施 |
|---|---|---|
| 穿透 | 大量查询不存在的 Key，持续访问数据库 | 参数校验、空值短缓存、布隆过滤器 |
| 击穿 | 单个热点 Key 过期，大量请求同时回源 | Singleflight、互斥重建、逻辑过期 |
| 雪崩 | 大批 Key 同时过期或 Redis 故障 | TTL 抖动、限流、降级、多副本 |
| 热 Key | 单个 Key/分片承受绝大多数流量 | 本地缓存、复制读取、拆分 Key、限流 |
| 大 Key | 单次读写和删除阻塞 Redis | 拆分 Value、渐进删除、监控大小 |

TTL 抖动示例：

```go
ttl := 5*time.Minute + time.Duration(rand.IntN(60))*time.Second
client.Set(ctx, key, value, ttl)
```

不要在安全令牌、固定协议会话等必须精确过期的场景随意加入抖动。

### 3.6 原子操作与 Lua

单条 Redis 命令是原子的，但“读取 -> 判断 -> 写入”的多步逻辑不是。Lua 可以把多步逻辑放在 Redis 内一次执行：

```lua
local current = redis.call('GET', KEYS[1])
if current ~= ARGV[1] then
  return 0
end
redis.call('SET', KEYS[1], ARGV[2])
return 1
```

Go 调用：

```go
script := redis.NewScript(luaSource)
result, err := script.Run(ctx, client, []string{key}, oldValue, newValue).Int()
```

**项目现状**：[`internal/session/redis/pull_next_page.lua`](../internal/session/redis/pull_next_page.lua) 在一次原子执行中完成：

1. 判断会话是否存在。
2. 验证用户和设备归属。
3. 验证页码、版本和元数据格式。
4. 只允许请求上一页重放或严格的下一页。
5. 返回页面并按条件推进 `last_served_page`。

### 3.7 分布式锁

**扩展知识**：CloudBook 当前没有使用 Redis 分布式锁；账号级上传并发由 MySQL `FOR UPDATE NOWAIT` 处理。

最小 Redis 锁需要随机所有权令牌：

```redis
SET lock:book:42 <random-token> NX PX 10000
```

释放时必须用 Lua 先比对令牌再删除，不能直接 `DEL`：

```lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
```

锁有过期、续租、网络分区和暂停时间等边界。涉及资金或强一致写入时，应优先使用数据库约束、版本号或专门的一致性协调方案。

### 3.8 Redis 异常降级与一致性

降级行为必须由数据性质决定：

- 可重建缓存不可用：可直接查数据库，但需要限流保护。
- 登录会话不可用：通常拒绝请求，不能绕过鉴权。
- 分页快照不可用：应让客户端重新开始 Pull，不能拼接不同版本页面。

**项目现状**：Redis 只参与多页 Pull。单页 Pull 不访问 Redis；多页会话过期返回 `SYNC_SESSION_EXPIRED`，客户端丢弃 staging 并从原版本重新 Pull。

## 4. MySQL

### 4.1 数据建模

表设计从业务不变量开始，再决定字段和索引。需要明确：实体唯一性、状态是否可删除、历史如何追踪、时间和数值的精度。

简短建表示例：

```sql
CREATE TABLE user_book_state (
  user_id BIGINT UNSIGNED NOT NULL,
  book_id BIGINT UNSIGNED NOT NULL,
  shelf_status TINYINT UNSIGNED NOT NULL,
  last_change_ver BIGINT UNSIGNED NOT NULL,
  updated_at DATETIME(3) NOT NULL,
  PRIMARY KEY (user_id, book_id),
  KEY idx_user_delta (user_id, last_change_ver)
) ENGINE=InnoDB;
```

字段选择要点：

- ID 和版本使用整数，不使用浮点数。
- 金额使用定点数或最小货币单位整数。
- `DATETIME(3)` 保存业务时间时需约定 UTC。
- 有限状态可以用数值编码，但代码必须集中定义映射。
- JSON 适合不参与核心查询的扩展负载，不应替代稳定关系模型。

**项目现状**：[`internal/storage/mysql/schema.go`](../internal/storage/mysql/schema.go) 是 v7 DDL 的代码事实来源。`user_book_state_NNN` 保存每本书的当前聚合状态，`user_sync_clock` 保存账号版本，`outbox_event_NN` 保存待发布事件。

### 4.2 主键、唯一约束与数据完整性

主键标识一行，唯一约束表达业务上“不允许重复”。校验不能只写在 Go 中，因为多个实例可能并发写入。

```sql
CREATE TABLE request_dedup (
  user_id BIGINT UNSIGNED NOT NULL,
  request_id BINARY(16) NOT NULL,
  response_json JSON NOT NULL,
  PRIMARY KEY (user_id, request_id)
);
```

外键能维护引用完整性，但高吞吐分片系统常因为跨库、迁移和写入成本不使用物理外键。此时必须通过相同路由、事务和离线校验维护逻辑关系。

**项目现状**：三类业务表没有声明外键，但同一用户由统一路由落入同一 MySQL 集群；账号版本、状态和 Outbox 在同一事务中更新。

### 4.3 联合索引与最左匹配

联合索引 `(a, b, c)` 通常能支持从左开始的条件：`a`、`a+b`、`a+b+c`。跳过 `a` 只查询 `b`，一般无法有效利用该索引前缀。

```sql
KEY idx_user_list (slot_id, user_id, shelf_status, last_changed_at_ms DESC)
```

适合查询：

```sql
SELECT * FROM user_book_state_042
WHERE slot_id = 17 AND user_id = 1001 AND shelf_status = 1
ORDER BY last_changed_at_ms DESC
LIMIT 200;
```

索引列顺序通常考虑等值过滤、范围过滤、排序和选择性。索引不是越多越好：每个索引都会增加写放大、存储和锁成本。

### 4.4 EXPLAIN

`EXPLAIN` 用来查看优化器选择的访问路径：

```sql
EXPLAIN SELECT book_id, last_change_ver
FROM user_book_state_042
WHERE slot_id = 17 AND user_id = 1001
  AND last_change_ver > 8 AND last_change_ver <= 10
ORDER BY last_changed_at_ms DESC, book_id ASC;
```

重点观察：

- `key`：实际使用的索引。
- `rows`：预计扫描行数。
- `type`：访问类型，避免无意的大表全扫描。
- `Extra`：是否出现 `Using filesort`、`Using temporary`。

不要只追求某个字段“看起来好看”。应结合真实数据分布、执行耗时、扫描行数和业务吞吐判断。

### 4.5 慢查询与分页优化

`LIMIT offset, size` 的 offset 越大，数据库需要跳过的行越多。大列表优先使用游标分页：

```sql
SELECT book_id, last_changed_at_ms
FROM user_book_state
WHERE user_id = ?
  AND (last_changed_at_ms, book_id) < (?, ?)
ORDER BY last_changed_at_ms DESC, book_id DESC
LIMIT 200;
```

排查慢查询时按顺序确认：SQL 是否正确、索引是否匹配、扫描行数是否异常、是否发生锁等待、连接池是否耗尽、返回数据是否过大。

**项目现状**：CloudBook 不是使用 offset 翻 MySQL 页，而是在一个 `REPEATABLE READ` 快照内完整物化结果，超出 200 条后把不可变页面写入 Redis。这样后续翻页不会跨越不同数据库版本。

### 4.6 事务与隔离级别

事务保证一组数据库操作作为整体提交或回滚。事务代码必须保证所有路径都能回滚：

```go
tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
if err != nil { return err }
defer tx.Rollback()

if _, err := tx.ExecContext(ctx, updateSQL, args...); err != nil {
    return err
}
return tx.Commit()
```

常见隔离级别：

| 隔离级别 | 特点 | 适合场景 |
|---|---|---|
| READ COMMITTED | 每条语句读取已提交数据，锁范围相对可控 | 受显式行锁保护的写事务 |
| REPEATABLE READ | 同一事务内保持一致快照 | 需要版本与列表一致的读取 |
| SERIALIZABLE | 并发最受限，冲突成本高 | 极少数必须串行的场景 |

**项目现状**：

- Pull 使用只读 `REPEATABLE READ`，同一快照读取账号版本和书架状态。
- Upload 使用 `READ COMMITTED`，并显式锁定账号版本行。
- Outbox Claim 使用 `READ COMMITTED` 和 `SKIP LOCKED`，减少 Worker 互相等待。

### 4.7 行锁、乐观锁与悲观锁

悲观锁先锁定再更新：

```sql
SELECT current_cache_ver
FROM user_sync_clock
WHERE slot_id = ? AND user_id = ?
FOR UPDATE NOWAIT;
```

`NOWAIT` 在锁已被占用时立即失败，适合让上层返回“稍后重试”，避免请求长期挂起。

乐观锁通过版本条件检测并发修改：

```sql
UPDATE user_sync_clock
SET current_cache_ver = current_cache_ver + 1
WHERE user_id = ? AND current_cache_ver = ?;
```

必须检查 `RowsAffected()`。结果为 0 表示版本已变化，不能假装更新成功。

**项目现状**：Upload 同时使用账号行悲观锁和 `cache_ver` 版本检查。锁冲突返回 `SYNC_BUSY`，版本过期返回 `CACHE_VER_STALE`。

### 4.8 死锁与事务边界

死锁无法仅靠“写了锁”避免，常见措施包括：

- 多行更新保持固定排序。
- 事务尽量短，不在事务内做网络调用。
- 合理建立索引，避免锁住大量无关行。
- 捕获死锁错误，只对确认可重试且幂等的事务重试。

CloudBook 在 Upload 前按 `book_id` 排序变更，并在同一事务内只执行 MySQL 操作。Kafka 发布发生在事务提交之后的 Relay 中。

### 4.9 读写分离

**扩展知识**：当前 CloudBook 每个集群只配置 Writer，没有实际读库路由。

读写分离的核心风险是复制延迟。刚写完立刻从从库读取，可能看不到新数据。常见策略：

- 写后一定时间内读主库。
- 携带版本水位，等待从库追上。
- 对强一致读取固定走主库。
- 允许弱一致的列表和统计走从库。

不能仅把 `SELECT` 自动发往从库；一致性要求必须由业务定义。

### 4.10 分库分表

分片先定义稳定路由，再定义扩容迁移。CloudBook 使用用户 ID 的 xxHash64：

```text
h = xxHash64(big-endian user_id)
slot_id = h & 255
state_table = user_book_state_[(h >> 8) & 127]
outbox_table = outbox_event_[(h >> 15) & 3]
cluster = slot_map[slot_id]
```

**项目现状**：[`internal/routing/router.go`](../internal/routing/router.go) 在启动时校验全部 256 个槽位，运行时返回集群 Writer、状态表和 Outbox 表。动态表名只来自固定白名单，不接受请求参数，避免 SQL 标识符注入。

分片后的代价包括跨分片查询、全局唯一 ID、扩容迁移、热点用户和运维复杂度。因此单库能满足容量时不要过早分片。

### 4.11 图书与借阅场景的通用建模

图片提到“图书与借阅表结构、借阅归还事务、防止库存超扣”。这是扩展场景，不是当前云书架同步模型。

防止库存超扣的关键是把条件放进同一条原子更新：

```sql
UPDATE book_inventory
SET available = available - 1
WHERE book_id = ? AND available > 0;
```

只有 `RowsAffected() == 1` 才能创建借阅记录，并且两步必须在同一事务中完成。先查询库存再无条件更新会产生并发超扣。

## 5. Kafka

### 5.1 Topic、Partition 与 Broker

- Topic 是一类消息的逻辑名称。
- Partition 是 Topic 内有序、可追加的日志分片，也是并行消费的基本单位。
- Broker 是保存 Partition 并提供读写服务的 Kafka 节点。
- Offset 是消息在 Partition 中的位置。

同一 Partition 内有顺序，不同 Partition 之间没有全局顺序。增加 Partition 能提升并行度，但会改变 Key 到 Partition 的映射，必须评估顺序语义。

**项目现状**：

- `bookshelf.state.changed.v1`：状态变化通知。
- `bookshelf.audit.v1`：审计事件。
- [`internal/messaging/kafka/publisher.go`](../internal/messaging/kafka/publisher.go) 在 Relay 启动时幂等创建 Topic。

### 5.2 Producer

Producer 决定 Topic、Key、Value 和可靠性参数：

```go
record := &kgo.Record{
    Topic: "bookshelf.state.changed.v1",
    Key:   []byte(strconv.FormatUint(userID, 10)),
    Value: payload,
}
err := client.ProduceSync(ctx, record).FirstErr()
```

消息 Key 不只是查询字段，它通常决定 Partition。CloudBook 以 `user_id` 为 Key，使同一用户的事件进入同一 Partition，从而保留账号内顺序。

**项目现状**：Producer 使用 `acks=all` 并设置交付超时；消息 Header 携带二进制 `event_id`，Payload 只包含脱敏的版本和变更摘要。

### 5.3 Consumer 与 Consumer Group

**扩展知识**：当前仓库只实现 Producer/Relay，没有业务 Consumer。

Consumer Group 内，一个 Partition 同时只分配给一个 Consumer 实例。若 Topic 有 8 个 Partition，而组内有 12 个实例，至少 4 个实例不会获得 Partition。

简短消费循环：

```go
for {
    fetches := client.PollRecords(ctx, 100)
    if err := fetches.Err(); err != nil {
        return err
    }
    fetches.EachRecord(func(record *kgo.Record) {
        handle(record)
    })
}
```

生产代码还需要明确 Offset 提交策略。若先提交 Offset 再处理，故障会丢消息；若处理成功后提交，故障可能重复处理。因此消费者必须按至少一次投递设计幂等。

### 5.4 消息体与分区键设计

消息应该包含消费者完成工作所需的稳定字段，同时避免泄露无关数据：

```json
{
  "cache_version": "9",
  "changes": [
    {"book_id": "42", "type": "UPDATE_PROGRESS"}
  ]
}
```

设计检查项：

- Topic 名包含业务语义和协议版本。
- Key 对齐需要有序处理的业务对象。
- Payload 字段使用稳定名称和类型。
- 大整数跨 JavaScript 边界时使用十进制字符串。
- 事件携带 `event_id`、发生时间和 Schema 版本。
- 不发送消费者不需要的个人数据。

### 5.5 业务对象有序

要保证同一业务对象有序，需要同时满足：

1. 同一对象始终使用相同 Key。
2. Producer 不在失败时把消息改发到其他 Topic/Key。
3. Consumer 不把同一 Key 的消息无序并发处理。
4. 失败重试不会让后续版本越过前一版本。

**项目现状**：Outbox Claim 查询会阻止同一用户的较新版本越过仍为 PENDING/PROCESSING 的旧版本。Relay 每次对单个 Target 领取至多一条事件，再按固定顺序发布状态 Topic 和审计 Topic。

### 5.6 可靠性与消息积压

可靠性涉及 Producer 确认、Broker 副本、Consumer Offset 和业务处理四个层面。只设置 `acks=all` 不能自动得到端到端“恰好一次”。

积压的常见信号：

- Consumer Lag 持续增长。
- 最旧待处理消息年龄上升。
- 消费失败率或处理耗时上升。
- Outbox PENDING/PROCESSING 数量增长。

处理积压时先判断瓶颈在生产、Broker 还是消费端。盲目增加 Consumer 数量不会超过 Partition 数带来的并行上限，也可能压垮数据库。

### 5.7 失败补偿、重试与死信

重试需要指数退避、上限和随机抖动：

```text
1s -> 2s -> 4s -> 8s -> ... -> max_backoff
```

永久错误不应无限重试。达到上限后可进入 DEAD 状态或死信 Topic，由告警和人工/自动修复处理。

**项目现状**：Relay 发布失败后把 Outbox 从 PROCESSING 改回 PENDING，并计算下次 `available_at`；超过最大次数改为 DEAD。数据库只保存稳定错误分类 `KAFKA_PUBLISH_FAILED`，不保存可能包含敏感信息的原始 Broker 错误。

### 5.8 幂等消费与重复消息

Kafka 和 Outbox 常采用至少一次投递。即使 Kafka 已成功接收，Relay 在写回 `SENT` 前崩溃，租约过期后仍会再次发布同一事件。

消费者可以用唯一约束去重：

```sql
INSERT INTO consumed_event (consumer_name, event_id, consumed_at)
VALUES (?, ?, UTC_TIMESTAMP(3));
```

`PRIMARY KEY (consumer_name, event_id)` 冲突时表示该消费者已处理。去重记录和业务写入必须处于同一数据库事务，否则仍可能出现一边成功、一边失败。

所谓业务幂等，是重复执行后状态不变，例如按版本更新：

```sql
UPDATE projection
SET cache_ver = ?, payload = ?
WHERE user_id = ? AND cache_ver < ?;
```

### 5.9 Transactional Outbox

Outbox 解决“数据库提交成功，但 Kafka 发布失败”产生的双写不一致：

```mermaid
sequenceDiagram
    participant API
    participant MySQL
    participant Relay
    participant Kafka

    API->>MySQL: 同一事务写业务状态 + Outbox
    MySQL-->>API: Commit
    Relay->>MySQL: 领取已提交 Outbox
    Relay->>Kafka: 发布事件
    Kafka-->>Relay: ACK
    Relay->>MySQL: 标记 SENT
```

**项目现状**：[`internal/storage/mysql/upload.go`](../internal/storage/mysql/upload.go) 原子写入书架状态、账号版本和一条 Outbox；[`internal/storage/mysql/outbox.go`](../internal/storage/mysql/outbox.go) 使用租约和 `claim_token` 领取；Relay 在 MySQL 事务外发布 Kafka。

Outbox 把事件变成可恢复、可重试的持久数据，避免短暂故障直接丢失事件；达到重试上限的 DEAD 事件仍需要告警和补偿。该方案通常是至少一次投递，因此不能省略消费者幂等。

## 6. 接口设计与安全

### 6.1 HTTP 接口规范

接口规范要稳定表达资源、动作、状态和错误。CloudBook 当前接口：

| 方法 | 路径 | 含义 |
|---|---|---|
| GET | `/api/v1/shelf/list` | FULL/DELTA Pull 和后续分页 |
| POST | `/api/v1/shelf/update` | 上传 ADD、REMOVE、UPDATE_PROGRESS |
| GET | `/health/live` | 进程存活 |
| GET | `/health/ready` | 依赖就绪 |
| GET | `/metrics` | Prometheus 指标 |

一次 Pull 示例：

```bash
curl --get 'http://127.0.0.1:8080/api/v1/shelf/list' \
  -H 'X-User-ID: 1001' \
  -H 'X-Device-ID: 00000000-0000-4000-8000-000000000001' \
  --data-urlencode 'page=1' \
  --data-urlencode 'limit=200'
```

版本号、用户 ID、书籍 ID 等 `uint64` 在 JSON 中使用十进制字符串，避免 JavaScript 数字精度丢失。

### 6.2 状态码与统一响应

HTTP 状态表达通用语义，稳定错误码表达业务语义：

```json
{
  "request_id": "0199...",
  "server_time_ms": 1788100000000,
  "code": "CACHE_VER_STALE"
}
```

CloudBook 的典型映射：

| HTTP | 错误码 | 含义 |
|---|---|---|
| 400 | `INVALID_REQUEST` | 参数或请求体错误 |
| 401 | `UNAUTHORIZED` | 缺少或非法身份 |
| 403 | `SYNC_SESSION_FORBIDDEN` | 会话不属于当前设备 |
| 409 | `CACHE_VER_STALE` | 客户端版本落后 |
| 409 | `SYNC_BUSY` | 同账号写锁冲突 |
| 410 | `SYNC_SESSION_EXPIRED` | Redis 分页会话已过期 |
| 503 | `COMMIT_UNKNOWN` | 提交结果不确定，不能直接重放 |
| 503 | `TEMPORARY_UNAVAILABLE` | 可重试的基础设施故障 |

不要向客户端返回 SQL、Redis、Kafka 地址、堆栈或原始错误文本。

### 6.3 接口文档

接口文档至少应说明：

- 方法、路径、认证方式和 Content-Type。
- Query、Header、Body 字段及范围。
- 成功响应和所有稳定错误码。
- 分页、版本、重试和幂等语义。
- 时间单位、时区和大整数编码。
- 兼容性与废弃策略。

**项目现状**：README 提供可执行 Curl，v7 协议和落地边界记录在 [`architecture.md`](architecture.md)。当前仓库没有 OpenAPI 文件；若外部调用方增多，建议补充机器可校验的 OpenAPI，并用测试防止文档漂移。

### 6.4 登录鉴权

认证回答“你是谁”，授权回答“你能做什么”。生产接口通常由网关验证 Session、JWT 或签名，再把可信身份传给内部服务。

**项目现状**：本地验证台可启用 `DEV_TRUSTED_HEADERS=true`，直接信任 `X-User-ID` 和 `X-Device-ID`。这是开发能力，不是生产鉴权方案。关闭该配置后，当前 `IdentityProvider` 会 fail-closed 并返回未认证；生产部署还需要接入读取可信认证上下文的 `IdentityProvider`，不能仅让网关继续写入这两个开发 Header。

服务端不能信任 Body 中的用户 ID。资源查询必须使用认证身份限定所有权：

```sql
SELECT * FROM user_book_state
WHERE user_id = ? AND book_id = ?;
```

### 6.5 用户端与管理端权限

前后台接口应使用不同的认证受众、路由和权限模型。管理端“能看到更多字段”并不意味着可以复用用户端 Header 加一个 `is_admin=true`。

扩展设计示例：

```text
/api/v1/shelf/...        用户端，只访问自己的书架
/admin/v1/users/...      管理端，需要独立角色和审计
```

高风险管理操作需要最小权限、二次确认、操作审计和必要的审批。前端隐藏按钮不等于服务端授权。

### 6.6 参数校验

参数校验应尽早失败，并在不同层承担不同职责：

| 层 | 校验内容 |
|---|---|
| HTTP | 类型、格式、大小、必填、未知字段 |
| 应用层 | 用例组合是否合法、身份与资源是否匹配 |
| 领域层 | 操作时间、状态迁移和业务不变量 |
| 数据库 | 主键、唯一性、非空、版本条件 |

CloudBook 使用 `http.MaxBytesReader` 限制请求体，JSON Decoder 禁止未知字段，并校验 UUID、小数整数字符串和批量上限。

### 6.7 超时与重试

每个外部调用都应有超时，重试必须同时满足：错误可重试、操作幂等、次数有上限、使用退避。

```go
ctx, cancel := context.WithTimeout(parent, 2*time.Second)
defer cancel()
err := client.Call(ctx, request)
```

不要对所有 5xx 自动重试。例如 `COMMIT_UNKNOWN` 表示数据库可能已经提交，直接重放可能重复写入。CloudBook 客户端应保留 pending，并通过 Pull 恢复真实版本后再决定下一步。

### 6.8 重复请求与接口幂等

HTTP 幂等表示相同请求重复执行不会产生额外副作用。GET 天然应保持只读；POST 是否幂等取决于业务协议。

常见方案是客户端生成 `request_id`，服务端以唯一约束保存结果：

```sql
INSERT INTO idempotency_record(user_id, request_id, response_json)
VALUES (?, ?, ?);
```

重复键时返回第一次结果，而不是再次执行扣款或创建订单。

**项目现状**：Upload 每个操作携带 `op_id` 并返回逐项结果，领域规则对相同目标状态可返回 `NO_CHANGE`。但当前 MySQL 没有持久化全局 `op_id` 去重表，因此不能把它泛化成所有 POST 的通用幂等键。

### 6.9 写操作身份校验

写操作必须同时验证：认证用户、设备身份、资源归属、版本和操作权限。CloudBook Upload 会确认 Header 设备 ID 与 Body 的 `device_id` 一致，并且数据库路由只使用认证得到的 `user_id`。

```text
可信身份 user_id
  -> 计算固定路由
  -> 锁定该账号版本
  -> 合并属于该账号的书籍状态
```

这能防止客户端通过修改 Body 把数据写入其他账号。

## 7. 五项技术如何共同完成一次同步

以下流程把前面的知识串起来：

```mermaid
sequenceDiagram
    actor Client as 客户端
    participant HTTP as HTTP Handler
    participant Go as sync.Service
    participant MySQL
    participant Redis
    participant Relay
    participant Kafka

    Client->>HTTP: POST Upload + cache_ver
    HTTP->>HTTP: 鉴权、大小和字段校验
    HTTP->>Go: Upload(identity, request)
    Go->>Go: 时间修正与领域合并准备
    Go->>MySQL: READ COMMITTED + FOR UPDATE NOWAIT
    MySQL->>MySQL: 状态、版本、Outbox 原子提交
    MySQL-->>Go: UploadOutcome
    Go-->>HTTP: 稳定结果
    HTTP-->>Client: cache_ver + item_results

    Relay->>MySQL: SKIP LOCKED 领取 Outbox
    Relay->>Kafka: 以 user_id 为 Key 发布
    Kafka-->>Relay: ACK
    Relay->>MySQL: claim_token 校验后标记 SENT

    Client->>HTTP: GET Pull
    HTTP->>Go: Pull(identity, cache_ver)
    Go->>MySQL: REPEATABLE READ 快照
    MySQL-->>Go: 固定版本投影
    alt 单页
        Go-->>HTTP: PullPage + cache_ver
        HTTP-->>Client: 固定版本单页
    else 多页
        Go->>Redis: Hash + TTL 保存不可变页面
        Redis-->>Go: 第一页或 Lua 原子推进的后续页
        Go-->>HTTP: PullPage
        HTTP-->>Client: 当前固定版本页面
    end
```

其中每项技术都只处理自己擅长的问题：

1. HTTP 固定协议和安全边界。
2. Go 编排流程并执行领域规则。
3. MySQL 保证持久状态、版本和 Outbox 的事务一致性。
4. Redis 保存短期不可变分页会话，并用 Lua 保证页序原子性。
5. Kafka 异步传播已提交事件，消费者按 `event_id` 幂等。

## 8. 推荐阅读顺序

如果目标是理解当前项目，按一条调用链阅读比按技术目录随机阅读更有效：

1. [`cmd/bookshelf-api/main.go`](../cmd/bookshelf-api/main.go)：进程启动、配置、依赖注入和优雅关闭。
2. [`internal/transport/httpapi/handler.go`](../internal/transport/httpapi/handler.go)：HTTP 协议、校验和响应。
3. [`internal/sync/service.go`](../internal/sync/service.go)：应用用例和端口调用。
4. [`internal/domain/normalize.go`](../internal/domain/normalize.go) 与 [`merge.go`](../internal/domain/merge.go)：纯业务规则。
5. [`internal/storage/mysql/pull.go`](../internal/storage/mysql/pull.go) 与 [`upload.go`](../internal/storage/mysql/upload.go)：快照和写事务。
6. [`internal/session/redis/store.go`](../internal/session/redis/store.go) 与 [`pull_next_page.lua`](../internal/session/redis/pull_next_page.lua)：Redis 会话和原子翻页。
7. [`internal/storage/mysql/outbox.go`](../internal/storage/mysql/outbox.go)、[`internal/relay/relay.go`](../internal/relay/relay.go) 和 [`internal/messaging/kafka/publisher.go`](../internal/messaging/kafka/publisher.go)：Outbox 到 Kafka。
8. 相邻 `_test.go`：从测试反向理解每层不允许破坏的契约。

学习时始终区分“技术可以怎么做”和“当前项目实际怎么做”。前者帮助拓展方案空间，后者才是修改 CloudBook 代码时必须遵守的现有契约。
