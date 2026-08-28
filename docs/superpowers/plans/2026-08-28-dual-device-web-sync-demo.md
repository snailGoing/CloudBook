# 双设备 Web 云同步验证台实施计划

> **执行要求：** 必须使用 `superpowers:executing-plans` 按任务逐项执行。每个
> 行为先写测试并确认失败，再写最小实现使其通过；步骤使用复选框跟踪。

**目标：** 在 `bookshelf-api` 内嵌一个连接真实同步接口的双设备 Web 验证台，
可用两个独立标签页验证同账号书架的新增、进度更新和删除同步。

**架构：** Go HTTP 层通过配置开关提供 `/demo` 静态资源；纯 JavaScript
同步模块负责协议和设备状态，DOM 模块只负责交互与渲染。页面与 API 同源，
不增加前端构建工具或 CORS 配置。

**技术栈：** Go 1.23、`net/http`、`embed`、原生 HTML/CSS/JavaScript
模块、`node:test`、Docker Compose、真实浏览器验证。

**设计规范：**
`docs/superpowers/specs/2026-08-28-dual-device-web-sync-demo-design.md`

## 全局约束

- 开发严格遵循红灯、绿灯、重构循环。
- 直接启动 API 时 `DEMO_UI_ENABLED` 默认 `false`；本地 Compose 默认
  `true`。
- 页面只能调用现有 `/api/v1/shelf/list`、`/api/v1/shelf/update` 和
  `/health/ready`，不得新增同步语义。
- 设备 A/B 使用不同规范 UUID，同一 `user_id`；本地状态按设备隔离。
- 禁用验证台时返回稳定 JSON `NOT_FOUND`，不得影响现有 API 路由。
- 不引入 npm 依赖、前端框架、Service Worker 或认证绕过。
- 所有主目录既有未跟踪文件必须保留。
- 最终必须验证桌面与移动视口无空白、无重叠，且 A/B 真实同步链路可用。

---

### 任务 1：配置开关与内嵌静态路由

**文件：**

- 修改：`internal/config/config.go`
- 修改：`internal/config/config_test.go`
- 修改：`cmd/bookshelf-api/main.go`
- 修改：`cmd/bookshelf-api/main_test.go`
- 创建：`internal/transport/httpapi/demo.go`
- 修改：`internal/transport/httpapi/handler.go`
- 修改：`internal/transport/httpapi/handler_test.go`
- 创建：`internal/transport/httpapi/demo/index.html`
- 创建：`internal/transport/httpapi/demo/app.css`
- 创建：`internal/transport/httpapi/demo/app.mjs`
- 创建：`internal/transport/httpapi/demo/sync.mjs`
- 创建：`internal/transport/httpapi/demo/default-cover.png`

**接口：**

- `config.Config.DemoUIEnabled bool`
- `httpapi.WithDemoUI(enabled bool) HandlerOption`
- `GET /demo` 与 `GET /demo/<asset>`

- [ ] **步骤 1：为配置和 HTTP 路由写失败测试**

在 `config_test.go` 中为 `DEMO_UI_ENABLED=true` 和默认 `false` 增加断言：

```go
t.Setenv("DEMO_UI_ENABLED", "true")
cfg, err := config.LoadAPI()
if err != nil || !cfg.DemoUIEnabled {
	t.Fatalf("LoadAPI() DemoUIEnabled = %v, error = %v", cfg.DemoUIEnabled, err)
}
```

在 `handler_test.go` 中增加：

```go
func TestDemoUIRequiresEnableOption(t *testing.T) {
	disabled := newTestHandler()
	assertError(t, serve(disabled, httptest.NewRequest(http.MethodGet, "/demo", nil)),
		http.StatusNotFound, "NOT_FOUND")

	enabled := newTestHandler(httpapi.WithDemoUI(true))
	response := serve(enabled, httptest.NewRequest(http.MethodGet, "/demo?device=A&user_id=9000000000001", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "CloudBook") {
		t.Fatalf("GET /demo = %d/%q", response.Code, response.Body.String())
	}
}
```

同时对 `/demo/app.css`、`/demo/app.mjs`、`/demo/sync.mjs` 和
`/demo/default-cover.png` 断言状态码与媒体类型。

- [ ] **步骤 2：运行测试确认 RED**

运行：

```bash
go test ./internal/config ./internal/transport/httpapi ./cmd/bookshelf-api
```

预期：编译失败，提示缺少 `DemoUIEnabled`、`WithDemoUI` 和静态资源。

- [ ] **步骤 3：实现最小配置与路由**

在 `Config` 增加字段，并在 `loadAPI` 中调用：

```go
if cfg.DemoUIEnabled, err = boolValue("DEMO_UI_ENABLED", false); err != nil {
	return Config{}, err
}
```

在 `demo.go` 中嵌入资源并提供受开关控制的处理器：

```go
//go:embed demo/*
var demoAssets embed.FS

func WithDemoUI(enabled bool) HandlerOption {
	return func(handler *handler) { handler.demoUIEnabled = enabled }
}

func (h *handler) serveDemo(response http.ResponseWriter, request *http.Request) {
	if !h.demoUIEnabled {
		h.writeErrorCode(response, request, http.StatusNotFound, "NOT_FOUND")
		return
	}
	// 将空资源名映射到 index.html，仅允许已嵌入的固定资源。
}
```

`NewHandler` 注册 `/demo` 和 `/demo/`；`routeMethod` 与 `routeName`
将该前缀识别为 GET/demo。生产依赖使用
`httpapi.WithDemoUI(cfg.DemoUIEnabled)`。

先放入能通过路由测试的最小 HTML/CSS/模块文件和一张有效 PNG；交互在后续任务
完成。

- [ ] **步骤 4：运行测试确认 GREEN**

运行：

```bash
gofmt -w internal/config cmd/bookshelf-api internal/transport/httpapi
go test ./internal/config ./internal/transport/httpapi ./cmd/bookshelf-api
```

预期：全部通过，且原有未知路由、方法限制和指标测试不回归。

- [ ] **步骤 5：提交任务 1**

```bash
git add internal/config cmd/bookshelf-api internal/transport/httpapi
git commit -m "feat: serve configurable sync demo assets"
```

---

### 任务 2：设备状态与真实同步协议模块

**文件：**

- 修改：`internal/transport/httpapi/demo/sync.mjs`
- 创建：`scripts/demo_sync.test.mjs`
- 修改：`Makefile`

**接口：**

- `DEVICE_IDS`
- `parseIdentity(search: string): DeviceIdentity`
- `storageKey(identity: DeviceIdentity): string`
- `createEmptyState(): DeviceState`
- `applyPull(state: DeviceState, pull: PullResult): DeviceState`
- `queueAdd|queueProgress|queueRemove(state, input, dependencies): DeviceState`
- `createAPI(fetchImpl, baseURL): DemoAPI`
- `synchronize(api: DemoAPI, identity: DeviceIdentity, state: DeviceState): Promise<DeviceState>`

- [ ] **步骤 1：写身份、分页和增量合并失败测试**

`scripts/demo_sync.test.mjs` 直接导入浏览器模块，首先断言：

```js
test('A/B use isolated canonical identities and storage keys', () => {
  const a = parseIdentity('?device=A&user_id=9000000000001');
  const b = parseIdentity('?device=B&user_id=9000000000001');
  assert.notEqual(a.deviceID, b.deviceID);
  assert.notEqual(storageKey(a), storageKey(b));
});

test('delta tombstones remove canonical books only after all pages succeed', async () => {
  const api = sequenceAPI([
    { page: 1, mode: 'DELTA', sync_id: 'session', items: [], next_page: 2 },
    { page: 2, mode: 'DELTA', items: [{ book_id: '7', on_shelf: false }], next_page: null, cache_ver: '3' },
  ]);
  const result = await synchronize(api, identityA, stateWithBook7AtVersion2);
  assert.equal(result.books['7'], undefined);
  assert.equal(result.cacheVersion, '3');
});
```

另写非法 `user_id`、不递增分页、最终页缺少 `cache_ver` 测试。

- [ ] **步骤 2：运行 Node 测试确认 RED**

```bash
node --test scripts/demo_sync.test.mjs
```

预期：失败，提示同步模块未导出所需函数。

- [ ] **步骤 3：实现身份、状态和完整分页**

`parseIdentity` 只接受 `A|B` 和正安全整数账号；`pullAll` 在本地数组中收集
所有分页，验证页码、`sync_id`、`next_page` 和最终版本后一次性返回。完整
拉取替换 canonical books，增量拉取按 `on_shelf` 更新或删除。

- [ ] **步骤 4：写上传与版本过期失败测试**

增加以下行为测试：

```js
test('stale upload pulls once and retries the unchanged pending batch', async () => {
  const api = staleThenSuccessAPI();
  const result = await synchronize(api, identityA, stateWithPendingAdd);
  assert.equal(api.uploadCalls.length, 2);
  assert.deepEqual(api.uploadCalls[0].items, api.uploadCalls[1].items);
  assert.equal(result.pending.length, 0);
});

test('a second stale response stops without dropping pending operations', async () => {
  const api = alwaysStaleAPI();
  await assert.rejects(() => synchronize(api, identityA, stateWithPendingAdd), /CACHE_VER_STALE/);
  assert.equal(stateWithPendingAdd.pending.length, 1);
});
```

- [ ] **步骤 5：运行新增测试确认 RED**

```bash
node --test scripts/demo_sync.test.mjs
```

预期：身份和分页测试通过，上传/重试测试因缺少实现而失败。

- [ ] **步骤 6：实现上传、操作队列和单次重试**

`createAPI` 统一发送身份请求头并将非 2xx JSON 转为带 `code` 的错误。
`synchronize` 严格执行设计规范中的首次完整拉取、待处理上传、一次 stale
拉取重试、上传后完整对账和无待处理时增量拉取。所有函数返回新对象，不直接
修改调用方状态。

- [ ] **步骤 7：运行全部 Node 测试确认 GREEN**

```bash
node --test scripts/demo_sync.test.mjs scripts/load_helpers.test.mjs
node --check internal/transport/httpapi/demo/sync.mjs
```

将 `Makefile` 的 `test` 增加两个 Node 测试文件，确保后续默认门禁覆盖同步
模块。

- [ ] **步骤 8：提交任务 2**

```bash
git add Makefile scripts/demo_sync.test.mjs internal/transport/httpapi/demo/sync.mjs
git commit -m "feat: implement browser sync protocol"
```

---

### 任务 3：双设备交互页面

**文件：**

- 修改：`internal/transport/httpapi/demo/index.html`
- 修改：`internal/transport/httpapi/demo/app.mjs`
- 修改：`internal/transport/httpapi/demo/app.css`
- 修改：`internal/transport/httpapi/demo/default-cover.png`
- 修改：`internal/transport/httpapi/handler_test.go`

**接口：**

- URL：`/demo?device=A|B&user_id=<positive-safe-integer>`
- DOM 标识：`device-name`、`account-id`、`sync-button`、
  `peer-button`、`book-list`、`add-button`、`book-dialog`、
  `activity-status`
- `sessionStorage` 使用任务 2 的 `storageKey`

- [ ] **步骤 1：写页面结构失败测试**

在 Go 路由测试中读取 `/demo` HTML，断言上述 DOM 标识、viewport、模块入口
和对话框均存在；读取样式表并断言移动端媒体查询和
`prefers-reduced-motion`。

- [ ] **步骤 2：运行测试确认 RED**

```bash
go test ./internal/transport/httpapi -run Demo -count=1
```

预期：因最小占位页面缺少完整结构而失败。

- [ ] **步骤 3：实现语义化页面与交互**

`app.mjs` 完成：

- 从 URL 解析设备和账号，加载该设备 `sessionStorage`；
- 渲染服务端状态叠加待处理操作后的列表；
- 新增对话框生成 ADD 操作；
- 进度滑块生成 `UPDATE_PROGRESS`，删除命令生成 `REMOVE`；
- 同步按钮与触摸下拉调用同一 `runSync()`；
- peer 命令使用同账号打开另一设备 URL；
- 同步中禁用冲突控件，错误时保留 pending 并显示稳定错误码；
- 真实 `cover_uri` 加载失败时切换本地位图占位资源。

页面使用中文界面文本、稳定控件尺寸和原生 `dialog`。图标按钮使用清晰的
熟悉符号并提供 `aria-label`、`title`，不增加第三方图标依赖。

- [ ] **步骤 4：完成响应式视觉样式和位图资源**

使用图像生成工具创建一张清晰、可检查的本地默认书封位图，不使用 SVG。
CSS 使用中性白/炭灰界面，绿色表示成功、琥珀色表示待上传、红色表示错误；
桌面最大内容宽度约 760px，移动端使用全宽列表。卡片圆角不超过 8px，不嵌套
卡片，固定新增按钮为列表底部预留空间。

- [ ] **步骤 5：运行静态与单元检查确认 GREEN**

```bash
go test ./internal/transport/httpapi ./cmd/bookshelf-api
node --test scripts/demo_sync.test.mjs scripts/load_helpers.test.mjs
node --check internal/transport/httpapi/demo/app.mjs
node --check internal/transport/httpapi/demo/sync.mjs
git diff --check
```

- [ ] **步骤 6：提交任务 3**

```bash
git add internal/transport/httpapi/demo internal/transport/httpapi/handler_test.go
git commit -m "feat: add dual-device sync demo UI"
```

---

### 任务 4：Compose、文档与真实浏览器验收

**文件：**

- 修改：`.env.example`
- 修改：`deploy/compose.yaml`
- 修改：`README.md`
- 修改：`scripts/smoke.sh`
- 测试：现有 Go、Node、Compose、集成和 smoke 测试

**接口：**

- `DEMO_UI_ENABLED=true|false`
- 本地入口：
  `http://127.0.0.1:<API_PORT>/demo?device=A&user_id=<id>`

- [ ] **步骤 1：写 Compose 和 smoke 失败断言**

`scripts/smoke.sh` 在现有 API smoke 前增加：

```bash
demo_status=$(curl -sS -o "$work_dir/demo.html" -w '%{http_code}' \
  "$base_url/demo?device=A&user_id=$user_id")
test "$demo_status" = 200
grep -q 'CloudBook' "$work_dir/demo.html"
```

同时在 Compose 配置验证中断言 API 容器得到
`DEMO_UI_ENABLED: "true"`。

- [ ] **步骤 2：运行 smoke 与 Compose 检查确认 RED**

```bash
docker compose -f deploy/compose.yaml config
BOOKSHELF_BASE_URL=http://127.0.0.1:18080 scripts/smoke.sh
```

预期：旧容器尚未启用验证台，`/demo` 断言失败。

- [ ] **步骤 3：接入 Compose 与 README**

`.env.example` 增加 `DEMO_UI_ENABLED=true`；Compose API 服务显式设置
`DEMO_UI_ENABLED: ${DEMO_UI_ENABLED:-true}`。README 增加双标签页验证步骤、
账号参数规则、同步顺序以及生产环境禁用说明。

- [ ] **步骤 4：执行全量自动验证**

```bash
make test
make test-race
go vet ./...
node --check internal/transport/httpapi/demo/app.mjs
node --check internal/transport/httpapi/demo/sync.mjs
bash -n scripts/check-repository-identity.sh scripts/smoke.sh
docker compose -f deploy/compose.yaml config --quiet
go test -tags=integration -count=1 ./tests/integration/...
scripts/smoke.sh
git diff --check
```

预期：所有命令退出码为 0。

- [ ] **步骤 5：重建并启动本地服务**

```bash
GOPROXY=https://goproxy.cn,direct \
API_PORT=18080 RELAY_PORT=18081 \
docker compose -f deploy/compose.yaml up -d --build --wait
```

不得执行 `down -v`，不得删除 named volumes。

- [ ] **步骤 6：真实浏览器验证 A/B 链路**

使用一个全新安全整数账号打开：

```text
http://127.0.0.1:18080/demo?device=A&user_id=9000000001001
http://127.0.0.1:18080/demo?device=B&user_id=9000000001001
```

逐项验证：A 新增并同步，B 同步后出现；B 更新进度并同步，A 同步后变化；A
删除并同步，B 同步后消失。保存桌面 1440x900 与移动端 390x844 截图，检查
页面非空、文本与控件不重叠、下拉提示和固定新增按钮不遮挡内容。

- [ ] **步骤 7：提交任务 4**

```bash
git add .env.example deploy/compose.yaml README.md scripts/smoke.sh
git commit -m "docs: document dual-device sync verification"
```

- [ ] **步骤 8：最终分支检查**

```bash
make test-identity
git status --short
git log --oneline master..HEAD
```

预期：身份门禁 PASS，功能 worktree 无未提交 tracked 修改。
