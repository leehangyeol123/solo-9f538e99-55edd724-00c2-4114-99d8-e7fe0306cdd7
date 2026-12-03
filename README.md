# 服务关停演练平台（Shutdown Drill）

检修前关停一组服务、并保证调用方把最后一笔数据写出去的本地演练平台。
控制面用 **FastAPI**，配置（调用关系、各进程宽限期、并行关停上限、下游拒收/慢响应）
全部在 **`/docs` Swagger UI** 中填写；每个样例服务都是控制面拉起的**真实子进程**
（独立 Python 进程 + 自己的 FastAPI/uvicorn），可配置收尾延时、忽略 SIGTERM、
拒收最后一笔写入或对写入慢响应。

## 0. 本次修复的收尾写入问题（TL;DR）

旧实现的收尾写入有两个会丢数据的缺陷，本次已修复：

1. **一个依赖耗尽重试后，后面的健康依赖收不到最后一笔数据。**
   旧 `finalize()` 串行 `for dep in DEPS` 且失败即 `break`，排在失败依赖之后的
   依赖永远不会被写入。现在各依赖作为**独立任务并发**写入，单依赖拒收/超时
   只产生它自己的失败结论，**绝不短路其他依赖**。
2. **调用方被强停时，先拿到的回执会从结果里消失。**
   旧实现只在整个收尾结束后一次性回传报告；进程在收尾中途被 SIGKILL 时，
   已经拿到的回执随进程一起丢失。现在**每完成一个依赖的写入就增量回传
   控制面并原子刷新落盘快照**，随后被 SIGKILL，已得回执仍可查；
   仍在 `pending/in_flight` 的依赖在回收时被显式标为
   `interrupted_by_force_stop`。

修复后的写入语义（与需求逐条对应）：

| 需求 | 实现 |
| --- | --- |
| 同一调用方最多两笔写请求同时在途 | `finalize()` 用 `asyncio.Semaphore(2)` 包住整个 HTTP 请求（含连接），严格限制同一调用方在途请求数 ≤ 2；退避 sleep 在信号量外，不占名额 |
| 单个依赖拒收或超时，其他依赖仍能用空闲名额写入 | 每依赖一个独立 `write_to_dependency` 任务并发执行；失败只标记该依赖，兄弟任务继续用剩余名额；`asyncio.gather` 不短路 |
| 请求超时、重试上限、进程宽限期沿用原配置 | `write_timeout_seconds`、`write_attempts`、`grace_seconds` 字段与默认值均未改；新增字段均有不改变旧行为的默认值 |
| 按依赖查写入结果，其他请求还在等待时即可看到已收到的回执 | 样例每出一个依赖结论即 `POST .../write-result` 增量上报；随时可 `GET .../services/{name}/write-results` 按依赖查询，状态含 `pending/in_flight/acknowledged/...` |
| 强停后这些回执仍可查，未完成的依赖要标出来 | 增量回调 + 每依赖原子落盘快照双通道；回收时把 `pending/in_flight` 依赖标 `interrupted_by_force_stop`，`drill.json` 同步保留 |
| 全部成功回执到齐才算正常收尾 | 所有依赖均 `acknowledged` 才置 `should_exit` 以码 0 退出（`clean_exit_after_final_writes`）；有失败码 2、被强停码 -9，均不算正常收尾 |

## 1. 语义约定（重要）

调用关系边的方向统一为：

```
Edge(caller=A, callee=B)  ==  A 调用 B（A 是调用方，B 是被依赖方）
```

由此得到关停规则，与题目逐条对应：

| 规则 | 实现 |
| --- | --- |
| 调用方正常收尾时向各依赖发 HTTP 写入，收到成功回执才退出 | 样例进程收到 SIGTERM 后执行 `finalize()`：各依赖**并发**写入 `POST /internal/last-write`（在途上限 2），每个依赖独立重试到收到 `200 + {"ok": true}` 或耗尽次数；全部成功才置 `server.should_exit` 以码 0 退出；有依赖最终失败以码 2 退出 |
| 一个依赖失败不影响其他依赖 | 每个依赖一个独立写入任务，失败只标记自己（`failed_attempts_exhausted`），不再 `break`，其余依赖继续用空闲在途名额完成写入 |
| 强停后已得回执不丢、未完成依赖显式标出 | 每个依赖一结束即增量 `POST .../write-result` 并原子刷新 `reports/<service>.json`；回收时仍 `pending/in_flight` 的依赖标 `interrupted_by_force_stop` |
| 一个服务要等所有调用它的进程**实际退出**后才能停 | 调度器维护 `exited` 集合；服务 X 只有在其全部 `callers[X]` 都进入 `exited`（`proc.wait()` 回收之后）才会被下发 SIGTERM |
| 依赖成环拒绝整轮 | 创建演练时做 DFS 三色环检测（含自环），环存在则 `POST /api/drills` 直接返回 `400` 与环路径，不创建任何进程 |
| 宽限从发出 SIGTERM 起算，到期仍运行发 SIGKILL | 记录 `sigterm_at` 与 `grace_deadline_at`；用 `asyncio.wait_for(proc.wait(), timeout=grace)`，超时即 `send_signal(SIGKILL)` 并记录 `sigkill_at`，再回收 |
| 确认进程退出才腾出关停名额 | `asyncio.Semaphore(parallel_limit)` 在 `_shutdown_one` 中持有整个「SIGTERM → 宽限等待 → SIGKILL → wait 回收 → 状态落盘」区间，`async with` 退出（释放名额）发生在回收之后 |
| 结果按服务列出发信号时刻、按依赖的写入结果、退出原因 | `GET /api/drills/{id}` 每个 service 含 `sigterm_at / sigkill_at / exit_at / exit_code / exit_reason / write_results / write_receipts / received_writes / events`；另有专用按依赖查询接口 |

退出原因枚举：

- `clean_exit_after_final_writes` — 宽限期内干净退出（无依赖的服务无回执也算正常；有依赖则必须**全部** `acknowledged`）；
- `clean_exit_but_receipts_incomplete` — 码 0 但回执不全（异常情况）；
- `finalize_failed_write_not_acknowledged` — 至少一个依赖写入重试耗尽，样例以码 2 退出（其他依赖仍已写入）；
- `finalize_interrupted_by_force_stop` — 收尾进行中被 SIGKILL，且存在未完成（`interrupted_by_force_stop`）的依赖（码 -9）；
- `sigkill_after_grace__sigterm_ignored` — 配置忽略 SIGTERM，宽限到期被强杀（码 -9）；
- `sigkill_after_grace__finalize_incomplete` — 收尾延时过长、宽限到期时仍在收尾但无在途写入依赖被强杀（码 -9）；
- `sigkill_after_grace__still_running` — 宽限到期进程仍在运行被强杀；
- `cancelled_by_user_sigkill` — 用户调用 cancel，控制面直接 SIGKILL。

单个依赖的写入状态（`write_results[].state`）：

- `pending` — 尚未开始（其他依赖在途时即可查到该占位）；
- `in_flight` — 已有请求在途；
- `acknowledged` — 已收到 `200 + ok` 成功回执；
- `failed_attempts_exhausted` — 达到 `write_attempts` 仍未成功（拒收/超时）；
- `interrupted_by_force_stop` — 进程被强停/回收时该依赖仍未完成。

## 2. 架构与目录

```
.
├── app/
│   ├── main.py              # FastAPI 控制面：路由、/docs、静态仪表盘、生命周期清理
│   ├── schemas.py           # Pydantic 配置模型（带中文 description，直接体现在 /docs）
│   ├── graph.py             # 调用图校验与环检测（成环抛 GraphValidationError）
│   ├── orchestrator.py      # DrillManager：分配端口、拉子进程、健康检查、调度、宽限/SIGKILL、回执采集、落盘
│   └── sample_service.py    # 样例服务（真实子进程入口；FastAPI + 独立线程跑 uvicorn + 主线程管 SIGTERM）
├── web/index.html           # 单文件仪表盘（配置编辑、轮询结果、时间线、日志），挂在 GET /
├── scripts/
│   ├── e2e_check.py         # 端到端实测脚本（5 场景 77 项硬断言）
│   └── run_local.sh         # 本地启动控制面的便捷脚本
├── tests/
│   ├── test_platform.py     # 图校验 + API（TestClient），10 个用例
│   └── test_real_drill.py   # 直接驱动编排器的真实双子进程链路测试（1 个用例）
├── Dockerfile               # python:3.11-slim，装 requirements，非 root 运行，带 healthcheck
├── docker-compose.yml       # 一键启动控制面（样例在同一容器内由控制面拉成子进程）
├── requirements.txt         # 锁定版本
└── runs/                    # 运行产物（gitignore）：<drill_id>/drill.json、logs/*.log、reports/*.json
```

为什么样例服务要把 uvicorn 放到独立线程：Python 信号处理器只能在主线程注册/执行，
而 uvicorn 的 `capture_signals()` 仅在主线程安装自己的 SIGTERM 处理器
（非主线程直接 `yield`）。因此样例在主线程安装自定义 SIGTERM 处理器，
uvicorn 跑在专用线程的独立事件循环里；收到信号后用
`asyncio.run_coroutine_threadsafe(finalize(server), loop)` 把收尾协程投递进服务循环。
配置 `IGNORE_SIGTERM=1` 时处理器为空操作，进程只能被 SIGKILL。

## 3. 启动方式

### 方式 A：Docker Compose（题目要求的交付方式）

```bash
docker compose up --build
# 控制面：http://localhost:8000
# Swagger：http://localhost:8000/docs
# 仪表盘：http://localhost:8000/
```

容器内只有一个 `orchestrator` 服务；它会为配置中的每个服务在**同一容器内**
拉起一个真实 Python 子进程并分配 127.0.0.1 随机端口，样例之间、样例到控制面的
回调都走 loopback。每轮演练的 `drill.json`、子进程日志和回执报告通过命名卷
`drill-runs` 持久化到 `/app/runs/<drill_id>/`，容器重建后仍可核对。

> 本开发环境沙箱内没有任何容器运行时（无 docker/podman/containerd 与 docker.sock，
> 且非 root 无法安装），因此 Compose 未能在本机实际 `up`；已做的替代验证见第 6 节
> （YAML 解析通过、按 `requirements.txt` 在干净 virtualenv 中安装并运行同一套代码、
> 全部场景以真实子进程实测通过）。在有 Docker 的机器上按上面命令即可复现。

### 方式 B：本地直接运行（已在本环境实测）

```bash
python3 -m pip install -r requirements.txt
./scripts/run_local.sh            # 默认 127.0.0.1:8000，可用 HOST/PORT/DRILL_RUNS_DIR 覆盖
# 或：python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## 4. 在 /docs 里完成一次演练

1. 打开 `http://localhost:8000/docs`，找到 **POST /api/drills**，点 “Try it out”；
2. 填入配置（也可以先 `GET /api/examples` 复制现成 JSON，或直接用首页仪表盘的按钮）；
3. Execute 创建演练：
   - 配置/图非法（含成环）→ `400`，响应 `detail.message` 说明原因、`detail.cycle` 给出环路径；
   - 成功 → `201`，返回 `id`，状态 `created`；
4. 调用 **POST /api/drills/{drill_id}/start**：控制面拉起全部子进程、等 `/health`，然后开始调度；
5. 轮询 **GET /api/drills/{drill_id}**（首页仪表盘每秒自动刷新）查看结果；
6. 可用 **GET /api/drills/{id}/services/{name}/logs?tail=300** 看子进程原始日志，
   或 **POST /api/drills/{id}/cancel** 立即 SIGKILL 全部残留进程。

### 示例一：并行正常收尾（parallel_limit=2，5 个服务）

```json
{
  "name": "parallel-clean-drill",
  "parallel_limit": 2,
  "startup_timeout_seconds": 20,
  "services": [
    {"name": "web",    "grace_seconds": 15, "finalize_delay_seconds": 1.2},
    {"name": "worker", "grace_seconds": 15, "finalize_delay_seconds": 0.8},
    {"name": "ingest", "grace_seconds": 15, "finalize_delay_seconds": 0.4},
    {"name": "api",    "grace_seconds": 15, "finalize_delay_seconds": 0.6},
    {"name": "db",     "grace_seconds": 15, "finalize_delay_seconds": 0.0}
  ],
  "edges": [
    {"caller": "web", "callee": "api"},
    {"caller": "worker", "callee": "api"},
    {"caller": "ingest", "callee": "api"},
    {"caller": "api", "callee": "db"}
  ]
}
```

### 示例二：超时强停 + 忽略 SIGTERM

```json
{
  "name": "grace-timeout-kill-drill",
  "parallel_limit": 3,
  "services": [
    {"name": "slow",      "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
    {"name": "stubborn",  "grace_seconds": 1.0, "ignore_sigterm": true},
    {"name": "down",      "grace_seconds": 10, "finalize_delay_seconds": 0.3},
    {"name": "store",     "grace_seconds": 10, "finalize_delay_seconds": 0.0}
  ],
  "edges": [
    {"caller": "slow", "callee": "down"},
    {"caller": "down", "callee": "store"}
  ]
}
```

`slow` 收尾延时 6s > 宽限 1.2s，会在收尾 sleep 中被 SIGKILL；`stubborn` 直接忽略
SIGTERM，1.0s 后被 SIGKILL；二者被回收后，下游 `down → store` 仍按顺序正常收尾，
证明“被强停的进程也算实际退出，照样解锁下游”。

### 示例三：下游拒收（失败不短路，其他依赖照写）

也可直接 `GET /api/examples` 取 `downstream_reject`。`caller` 同时依赖三个服务：

```json
{
  "name": "downstream-reject-drill",
  "parallel_limit": 2,
  "startup_timeout_seconds": 20,
  "services": [
    {"name": "caller",   "grace_seconds": 30, "write_attempts": 3, "write_timeout_seconds": 2.0},
    {"name": "flaky",     "grace_seconds": 10, "reject_writes": true},
    {"name": "sluggish",  "grace_seconds": 10, "last_write_delay_seconds": 1.2},
    {"name": "healthy",   "grace_seconds": 10}
  ],
  "edges": [
    {"caller": "caller", "callee": "flaky"},
    {"caller": "caller", "callee": "sluggish"},
    {"caller": "caller", "callee": "healthy"}
  ]
}
```

- `flaky` 对每笔 `/internal/last-write` 一律返回 **503 拒收**，`caller` 按
  `write_attempts=3` 重试到耗尽，该依赖结论为 `failed_attempts_exhausted`；
- 拒收**不会**短路：`sluggish`（慢响应 1.2s）与 `healthy` 仍用空闲的在途名额
  （上限 2）完成写入并拿到 `acknowledged`；
- 因存在未获回执的依赖，`caller` 最终以**码 2** 退出
  （`finalize_failed_write_not_acknowledged`），不算正常收尾。

### 示例四：慢响应 + 强停（已得回执保留，未完成依赖标出）

也可 `GET /api/examples` 取 `slow_downstream_force_stop`：

```json
{
  "name": "slow-downstream-force-stop-drill",
  "parallel_limit": 2,
  "startup_timeout_seconds": 20,
  "services": [
    {"name": "caller",   "grace_seconds": 2.0, "write_attempts": 2, "write_timeout_seconds": 3.0},
    {"name": "sluggish", "grace_seconds": 10, "last_write_delay_seconds": 5.0},
    {"name": "healthy",  "grace_seconds": 10}
  ],
  "edges": [
    {"caller": "caller", "callee": "sluggish"},
    {"caller": "caller", "callee": "healthy"}
  ]
}
```

- `sluggish` 每笔写入延迟 5s，超过 `caller` 的 2s 宽限；宽限到期时
  `healthy` 的回执早已**增量上报并落盘**，`sluggish` 仍在途；
- `caller` 被 SIGKILL 后：`healthy` 回执仍可查（`acknowledged`），
  `sluggish` 被显式标为 `interrupted_by_force_stop`，退出原因
  `finalize_interrupted_by_force_stop`；
- 在强停发生前轮询 `GET .../services/caller/write-results`，就能看到
  “`healthy` 已 `acknowledged`、`sluggish` 仍 `in_flight/pending`” 的实时画面。

### 示例五：成环（应被 400 拒绝整轮）

```json
{
  "name": "cycle",
  "parallel_limit": 2,
  "services": [{"name": "a", "grace_seconds": 5}, {"name": "b", "grace_seconds": 5}],
  "edges": [{"caller": "a", "callee": "b"}, {"caller": "b", "callee": "a"}]
}
```

## 5. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 单文件仪表盘（按依赖渲染写入状态，含强停标记） |
| GET | `/docs`、`/openapi.json` | Swagger 文档与 OpenAPI 描述 |
| GET | `/api/health` | 控制面健康检查（Compose healthcheck 用） |
| GET | `/api/examples` | 五份可粘贴示例（并行/强停/拒收/慢响应强停/环） |
| POST | `/api/drills` | 创建并校验演练（成环/非法 → 400） |
| GET | `/api/drills` | 演练摘要列表 |
| GET | `/api/drills/{id}` | 完整状态与结果（每服务信号时刻/**按依赖 write_results**/退出原因/事件） |
| POST | `/api/drills/{id}/start` | 拉起子进程并开始编排（仅 `created` 可启动，否则 409） |
| POST | `/api/drills/{id}/cancel` | 取消：对存活子进程发 SIGKILL |
| GET | `/api/drills/{id}/services/{name}/logs?tail=` | 子进程日志末尾 |
| GET | `/api/drills/{id}/services/{name}/write-results` | **按依赖查询写入结果（运行中/强停后均可查，未完成显式标出）** |
| POST | `/api/drills/{id}/services/{name}/write-result` | **样例增量回传单依赖写入结论（每完成一个依赖即调用，自动）** |
| POST | `/api/drills/{id}/services/{name}/report` | 样例回传完整收尾报告（自动，文件兜底） |
| POST | `/api/drills/{id}/services/{name}/progress` | 样例进度回调（如收尾开始，自动） |

服务配置（`ServiceSpec`）在原有字段外新增两个被依赖方行为开关，默认值均不改变旧行为：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `reject_writes` | `false` | `true` 时该服务对 `/internal/last-write` 一律 503 拒收（演练下游拒收） |
| `last_write_delay_seconds` | `0.0` | 处理每笔写入前的人为延时（秒），演练下游慢响应 |

回执数据有**三通道**，保证强停也不丢已得回执：

1. 样例**每完成一个依赖的写入**就增量 `POST .../write-result`（主通道，实时可查）；
2. 同一时刻原子刷新 `runs/<id>/reports/<service>.json` 快照（tmp+replace）；
3. 编排器在进程回收时读文件兜底，并把仍 `pending/in_flight` 的依赖标为
   `interrupted_by_force_stop`，最终状态写 `runs/<id>/drill.json`。

## 6. 实测记录（本环境真实执行）

环境：Linux 7.0 / Python 3.11.2 / FastAPI 0.165.0 / uvicorn 0.55.0 / httpx 0.29.0，
控制面以 `python3 -m uvicorn app.main:app --port 8000` 真实运行，样例为真实子进程。

### 6.1 自动化测试

- `python3 -m pytest tests/ -q` → **18 passed**：
  - 图环检测/方向映射、API 400/201/404/409、文档可达、真实 `alpha→beta` 链路（原 11 项，全保留通过）；
  - 新增 `tests/test_finalize_writes.py` 7 项：拒收不短路真实子进程链路、慢响应强停回执保留
    +未完成标记、正常收尾需全部回执、增量回执终态优先、未完成标记只动 pending/in_flight、
    新旧报告格式兼容、无回调时按调用图预置预期目标。
- `python3 scripts/e2e_check.py http://127.0.0.1:8000` → **77 通过 / 0 失败**，5 个场景：
  - 环/自环/悬空边 400（5 项）；
  - 并行正常收尾：干净退出、回执与收信交叉一致、顺序约束、并行峰值=2 不超限（39 项）；
  - 宽限强停 + 忽略 SIGTERM：宽限误差、码 -9、未完成依赖标 interrupted、下游解锁（16 项）；
  - **下游拒收（新）**：503 重试耗尽不短路、健康/慢依赖仍写入、码 2、实测 2 笔在途、
    按依赖查询接口（12 项）；
  - **慢响应强停（新）**：运行中即可查到在途时的已得回执、强停后回执保留、
    未完成依赖标 interrupted、drill.json 落盘证据（7 项）；无残留进程。
- 另有手工补充验证（`/tmp/extra_checks.py`，未入库）：请求**超时**（ReadTimeout）
  按 `write_attempts` 重试耗尽 → 码 2；用户 `/cancel` 强停 → 状态 `cancelled`、
  码 -9、已得回执保留且慢依赖标 interrupted。

### 6.2 并行收尾实测时间线（limit=2）

原并行场景行为保持不变：5 个服务全部 `clean_exit_after_final_writes`、码 0、无 SIGKILL；
`web/worker` 同时收到 SIGTERM（相差 1ms），`ingest` 在名额释放后才发信号；
用 `[SIGTERM, exit]` 区间重建并发峰值 = 2，全程不超过 `parallel_limit=2`；
`api` 收到 web/worker/ingest 三笔写入，与回执交叉吻合。

### 6.3 下游拒收实测（drill `9e576ba08d34`，caller 宽限 30s，在途上限 2）

| 依赖 | 状态 | 尝试 | HTTP | 单次耗时 | 结论时刻（相对 SIGTERM） |
| --- | --- | --- | --- | --- | --- |
| flaky（503 拒收） | failed_attempts_exhausted | 3 | 503 | 62.65ms | +1732ms |
| sluggish（慢 1.2s） | acknowledged | 1 | 200 | 1230.07ms | +1309ms |
| healthy | acknowledged | 1 | 200 | 33.63ms | **+136ms** |

- 三个依赖的写入任务并发启动（请求时刻相差 <50ms）；`flaky` 三次 503 退避重试期间，
  `healthy` 与 `sluggish` 用空闲名额完成了写入 —— **拒收没有短路任何健康依赖**；
- `healthy` 在 +136ms 即拿到回执，远早于 `sluggish` 的 +1309ms，证明同一调用方
  实际存在 **2 个并行在途名额**（若上限为 1，healthy 必须等 sluggish 的 1.2s 结束）；
- 因 flaky 始终无成功回执，caller 以**码 2 / `finalize_failed_write_not_acknowledged`**
  退出；flaky 接收侧无任何写入记录，healthy/sluggish 各收到 caller 一笔，交叉一致。

### 6.4 慢响应强停实测（drill `8ca6fd63958c`，caller grace=2.0s）

| 依赖 | 强停时刻状态 | 尝试 | HTTP | 说明 |
| --- | --- | --- | --- | --- |
| healthy | acknowledged（保留） | 1 | 200 | SIGTERM 后 +132ms 即回执，并已增量上报+落盘 |
| sluggish（慢 5s） | interrupted_by_force_stop | 0 | — | 请求在途时 caller 于 +2.001s 被 SIGKILL |

- SIGTERM→SIGKILL 实测 **2.001s**（= 宽限 2.0s），caller 码 -9、原因
  **`finalize_interrupted_by_force_stop`**；
- 强停**之前**轮询 `GET .../services/caller/write-results` 已观测到
  `healthy=acknowledged` 而 `sluggish=pending/in_flight`（其他请求还在等待即可查）；
- 强停之后该接口与 `drill.json` 中 healthy 回执仍在，sluggish 被显式标
  `interrupted_by_force_stop` —— 已得回执不丢、未完成依赖可区分。

### 6.5 Docker 路径的已做验证与未做项

- `docker-compose.yml` 通过 YAML 解析（含 service/build/ports/volumes/env 校验），
  Dockerfile 的全部 `COPY` 源（requirements.txt、app、web、scripts）与关键文件均存在；
- 全部 Python 代码 `python -m py_compile` 通过；
- 按 `requirements.txt` 在干净虚拟环境全新安装锁定依赖（FastAPI 0.165.0 /
  uvicorn 0.55.0 / httpx 0.29.0 / pydantic 2.14.4）；
- **按容器内 WORKDIR=/app 的精简布局（仅镜像会 COPY 的内容 + 可写 runs/）
  实际启动 uvicorn 并跑通一轮拒收演练**：completed、码 2、
  `{flaky: failed_attempts_exhausted, ok: acknowledged}`，runs 产物结构与卷挂载预期一致；
- **未做**：本沙箱无 docker/podman/containerd 运行时、无 docker.sock 且非 root，
  无法实际 `docker compose up --build`。镜像内启动命令、Python 版本与依赖与本地实测一致，
  在有 Docker 的环境执行 `docker compose up --build` 后，可用
  `python3 scripts/e2e_check.py http://localhost:8000`（或容器内
  `docker compose exec orchestrator python scripts/e2e_check.py http://127.0.0.1:8000`）复验。

## 7. 复现实验命令

```bash
# 终端 1：启动控制面（本地；Docker 用 docker compose up --build）
./scripts/run_local.sh

# 终端 2：自动化测试（18 项）
python3 -m pytest tests/ -q

# 终端 3：端到端 5 场景（77 项断言）
python3 scripts/e2e_check.py http://127.0.0.1:8000

# 或用 /docs / 浏览器仪表盘手工操作（含“下游拒收”“慢响应+强停”一键载入）：
#   http://127.0.0.1:8000/docs
#   http://127.0.0.1:8000/
```

## 8. 做成了什么 / 待补

**本次修复做成**

- 修掉“一个依赖耗尽重试后 `break`，后面健康依赖收不到最后一笔”的缺陷：
  各依赖独立任务并发写入，单依赖拒收/超时只标记自己，其他依赖继续用空闲名额；
- 修掉“强停时先拿到的回执随进程丢失”的缺陷：单依赖结论增量回调 + 原子落盘快照，
  强停后回执仍可查；回收时把未完成依赖显式标 `interrupted_by_force_stop`；
- 同一调用方在途写请求严格 ≤ 2（`Semaphore(2)` 包住整个 HTTP 请求，退避不占名额），
  实测 healthy 与慢依赖并行在途；
- 超时/重试上限/宽限期全部沿用原配置字段与默认值，新增字段默认不改变旧行为；
- 新增按依赖查询 API（运行中/强停后均可查）、拒收（503）与慢响应两个被依赖方开关、
  两个 /docs 一键示例、仪表盘按依赖状态渲染（含强停标记）；
- 全部成功回执到齐才算正常收尾（码 0）；失败码 2、强停码 -9 均明确分类，不算正常收尾。

**原有能力保留**

- FastAPI 控制面 + 中文 OpenAPI + 单文件实时仪表盘；
- 严格方向化关停顺序（caller 全部实际退出才停 callee）、DAG 环检测整轮 400；
- 每服务独立宽限计时、到期 SIGKILL、信号时刻/退出码/退出原因全采集；
- 并行名额信号量“回收后释放”、接收侧写入留痕、每轮产物落盘 `runs/<id>/`；
- Dockerfile（非 root、healthcheck、层缓存）与 docker-compose.yml（卷持久化）。

**验证结果**

- 18 项 pytest + 77 项 e2e 断言全部通过；另手工验证请求超时重试耗尽与用户 cancel 强停；
- 容器布局本地仿真启动并跑通拒收演练；无 sample_service.py 残留进程。

**待补 / 已知边界**

- 本环境无容器运行时，Docker Compose 完成静态校验、依赖干净安装与容器布局仿真，
  **未实际 `compose up`**；需在有 Docker 的机器上跑一次并回贴结果；
- 状态目前保存在控制面进程内存 + 落盘 JSON，控制面重启后不恢复可操作状态（文件仍在）；
- 暂未提供 SSE/WebSocket 推送（仪表盘靠 1s 轮询）、鉴权、多用户/多轮并发隔离配额；
- 样例写入目标固定为同机 loopback；若要演练跨主机/跨容器网络，需要把端口与网络拓扑
  改成真实服务发现，并把编排器进程管理从本地 Popen 扩展为容器/远程进程适配器；
- “写入最终失败 → 码 2”路径已由场景 4（持续 503 拒收）与超时补充实验真实覆盖；
  尚未构造“部分请求成功后连接被重置”等更细分的网络故障注入；
- 未做 CI 配置（可加 GitHub Actions 跑 pytest + e2e + `docker compose config`/build）。
