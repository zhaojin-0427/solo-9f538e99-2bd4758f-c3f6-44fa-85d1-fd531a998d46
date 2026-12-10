# 热段目录切流系统（Hot-segment Directory Cutover）

备份端按 **卷号 / 请求号 / 正整数字节数 / 摘要** 向热段目录 API 写段：占用该卷未封存配额、
获得**全局严格递增段号**，经独立消息队列交**封存端**落盘；封存后标 `sealed` 并退额，
封存前可按段号撤单退额。系统支撑**新旧两套离线独立数据库 + 两套独立消息队列容器**，
目录服务**单进程 PID 在带载 old→new、new→old 切换中保持不变**，并完整覆盖题目规定的
「暂扣旧队列一笔任务 → 切新侧 → 撤该段 + 新段占满配额 → 放行旧队列 → 排空对账」剧本。

> 最近一次**全量时序**验收（`QUICK=0`，与 Compose 内相同的场景编排，运行号
> `local-20261210-043656-109267`）结果：
> **PASS 121/121 项检查**。合规突发请求最大时延 **70.6 ms（切新侧）/ 64.0 ms（切回旧侧）**，
> 远低于 300 ms 上限；压测端 7444 个请求、1316 次同参重试段号全部一致、0 不匹配
> （p99=93 ms）；排空对账后两库各 **4624 条段记录、4 个卷**完全一致，序列高水位均为 4624，
> 合并冲突 0。
> 详见 [`results/VERIFICATION-latest.md`](results/VERIFICATION-latest.md) 与
> [`results/scenario-report-latest.json`](results/scenario-report-latest.json)
> （原始日志与运行时快照见 `results/runs/local-20261210-043656-109267/`）。

本项目**零第三方运行时依赖**（仅 Python 3.11 标准库 + SQLite），因此同一份代码既在
Docker Compose 容器中运行，也在无 Docker 的本机以多进程方式被完整验证。

---

## 1. 需求对照

| 题目要求 | 实现位置 / 验证 |
|---|---|
| 目录 API：卷号、请求号、正整数字节、摘要写段；占未封存配额；全局严格递增段号 | `hotseg/api_server.py`、`hotseg/service.py`、`hotseg/db.py`（`meta.segment_seq` 原子递增） |
| 经消息队列交独立封存端落盘，封存后标已封存并退额 | `hotseg/mq_broker.py`（持久化队列容器）+ `hotseg/sealer.py`（每侧独立封存端，4 worker） |
| 封存前按段号撤单退额；重复撤单幂等 | `Store.cancel_segment` 条件状态迁移；`POST /v1/segments/<no>/cancel` |
| 非法参数 / 未知卷 → 422；未知段 → 404 | `hotseg/validate.py` + `service` 错误映射；场景第 11–25 项检查 |
| 同请求号同参回原结果；异参 / 撤已封存段 / 超额 → 409 | `request_log.params_hash`；条件配额 UPDATE；`segment_already_sealed` |
| 超额不占额、不入队；重复撤单幂等 | 配额守卫与段插入在同一 `BEGIN IMMEDIATE` 事务，失败整体回滚（段号也回滚）；场景用队列 inspect 按请求号断言无消息 |
| 新旧两套离线独立数据库 + 两套独立 MQ 容器 | `docker-compose.yml`：`old-db`/`new-db` 独立命名卷（SQLite 文件），`mq-old`/`mq-new` 独立容器 + `hotseg-net-old`/`hotseg-net-new` 双网络 |
| 带载切至新侧、切回旧侧；切换/切回 PID 不变；合规请求 300 ms 内成功 | 单 API 进程内 `active` 路由指针 + 写屏障；`/admin/switch`；场景在持续压测下两次切换并各发 32 并发 SLA 突发 |
| 追平期同步约 2 秒，新库停收流量 | `/admin/sync` 多趟幂等复制（默认 2 s 预算）；切换前新侧不承载客户端流量 |
| 暂扣旧队列一笔任务；撤该段 + 新段占满配额；放行旧队列 | 队列定向 hold 规则（按 `request_id`）+ 原子 delivery pause 闸门；场景剧本 phase 3–4 |
| 已撤段不复活、不重退额；未撤旧段正常封存退额 | 跨侧 cancel fence + 封存端 `seal_segment` 条件 UPDATE（`cancelled_skip` 不退额）；场景断言 victim 结果、keep-batch 12 段全部 sealed |
| 排空后两库各卷未封存字节及全部段记录一致 | `/admin/reconcile` 单调状态合并 + 计数器重算；`/admin/consistency` 差异比对；最终 4624=4624、4 卷计数逐字段相等 |
| 并发压测端 | `hotseg/loadgen.py`（写/重试/撤/查混合、状态文件、JSON 报告、p50/p95/p99/max） |
| Docker Compose 一键启动 | `scripts/run_compose.sh`（build → up → 场景 → 归档日志 → down -v） |
| 自测脚本支持指定输出目录、默认 mktemp 私有目录、用完清理 | `scripts/run_local.sh [OUTPUT_DIR]`，默认 `mktemp -d /tmp/solo-check.XXXXXXXX`；成功清理、失败保留并归档证据 |

---

## 2. 架构与拓扑

```
                         ┌──────────────────────────────────────────────┐
                         │  Directory API  (单进程, PID 全程不变)        │
   备份端/压测端  ──HTTP─▶│  hotseg.api_server  :8080 (宿主映射 18080)   │
                         │  active = old|new  (路由指针 + write_lock)    │
                         │  同时持有 old/new 两个 Store 与两个 MQ 客户端  │
                         └───┬───────────────┬───────────────┬──────────┘
              客户端流量路由  │               │ 复制/对账/fence │ 管理代理
            (写/重试/撤/查)   ▼               ▼                ▼
        ┌───────────────────────┐   ┌───────────────────────┐
        │ OLD 侧（初始 active）  │   │ NEW 侧（切换后 active） │
        │  old.db (SQLite 卷)   │   │  new.db (SQLite 卷)    │
        │  mq-old 容器 :9100    │◀─▶│  mq-new 容器 :9100     │
        │  queue.wal.jsonl 持久 │   │  queue.wal.jsonl 持久   │
        │  sealer-old (4 worker)│   │  sealer-new (4 worker) │
        │  admin :19111         │   │  admin :19112          │
        └───────────────────────┘   └───────────────────────┘
                 ▲ 两套网络彼此隔离：net-old / net-new；API 双网挂载
                 └ 场景/压测容器可经 API 访问两侧 admin 代理
```

- **数据库**：每侧一个独立 SQLite 数据库文件（WAL 模式），Compose 中分别放在
  `old-db`、`new-db` 两个命名卷，由 API 与该侧封存端共享（多连接 + `busy_timeout`）。
  两库之间没有任何共享存储或复制通道，复制完全由目录服务的同步/对账引擎通过显式
  upsert 完成——符合「两套离线独立数据库」。
- **消息队列**：自研的轻量持久化队列 broker（`hotseg/mq_broker.py`，长度前缀 JSON
  帧 + 4 字节长度头），支持 FIFO ready、in-flight、ack/nack、**WAL 重放**、
  定向消息 hold、队列级 delivery pause、inspect/stats。old/new 各跑一个独立容器，
  独立数据目录与网络，互不连通。选择自研 broker 是为了让题目要求的
  「暂扣一笔 / 放行」成为队列级、可断言、确定性的操作，并且本沙箱无 Docker 时
  能用**完全相同的代码**以进程方式完成端到端验证。
- **封存端**：每侧一个独立进程/容器，多 worker 并发消费本侧队列；封存即对
  `segments` 做 `unsealed→sealed` 条件迁移并在同一事务内扣减配额。
- **压测端 / 场景**：`loadgen` 是可独立运行的并发压测 CLI；`scenario` 是题目剧本的
  编排与裁判，只依赖 API 的 HTTP/JSON 接口（所有队列/封存端控制都经 API admin 代理），
  因此同一份 `scenario` 既可打本机原生栈，也可在 Compose 的 `scenario` 容器内打
  `http://api:8080`。

---

## 3. 关键正确性协议

直接换库换队列会发生两类事故：**段号碰撞**（两侧各自 `MAX+1`）与**在途段漏退/重退**
（旧队列消息在切换后才被旧封存端处理，而撤单已在新侧退额）。本系统用以下机制消除：

### 3.1 全局严格递增段号

- 段号由各库 `meta.segment_seq` 在写事务内 `UPDATE ... SET value=value+1 RETURNING value`
  原子分配；配额不足/参数冲突时整个事务回滚，**段号不会出现空洞占用**（回滚即不递增）。
- 切换前的追平复制每趟都把目标侧序列地板推进到
  `max(源 seq, 源 MAX(segment_no))`；切换屏障在 `write_lock` 内做最后一趟复制并再次
  推进目标序列，然后才翻转 `active`。切换后新侧分配的段号严格大于旧侧高水位，
  旧/新号段永不重叠。切回 old 时对称处理（此时 old 的序列地板被推进到 new 的高水位）。
- 最终对账把两侧 `segment_seq` 都置为全局 `max(seq, MAX(segment_no))`。

### 3.2 配额占用 / 退还的 exactly-once

所有配额变动都是**条件 UPDATE + 状态机**，且与段状态迁移同事务：

```sql
-- 写段：配额守卫与插入同一事务；超额 rowcount=0 → ROLLBACK（不占额、不分配号、不入队）
UPDATE volumes SET unsealed_bytes = unsealed_bytes + ?
WHERE volume_id=? AND unsealed_bytes + ? <= quota_bytes;

-- 封存退额：只有 unsealed→sealed 成功才扣减
UPDATE segments SET status='sealed' ... WHERE segment_no=? AND status='unsealed';
-- rowcount=1 后才 UPDATE volumes SET unsealed_bytes = unsealed_bytes - ? ...

-- 撤单退额：只有 unsealed→cancelled 成功才扣减；重复撤单读到 cancelled 直接幂等返回
```

因此消息重复投递、撤单与封存竞争、跨侧 fence 与旧封存端竞争，都不会重复退额；
计数器还可由 `SUM(unsealed bytes)` 随时重建校验（`counter_integrity`）。

### 3.3 请求幂等

`request_log(request_id PRIMARY KEY, params_hash, response_json)`：

- 同 `request_id` + 同参数（volume/bytes/digest 的规范化 SHA-256）→ 返回**首次原结果**
  （含同一 `segment_no`），响应头 `X-Idempotent-Replay: 1`，不再占额、不再入队。
- 同 `request_id` + 异参 → `409 request_id_conflict`，事务回滚。
- 同步/对账会把 `request_log` 一并复制到对侧，所以切换后重试旧请求号仍命中原始结果
  （验收中 1316 次重试段号全部一致）。

### 3.4 带载切流与 PID 不变

`POST /admin/switch {"to":"new"}` 的流程：

1. （可选）无锁 `catch_up` 多趟复制，形成约 2 s 追平窗口，期间旧侧持续承载压测；
2. 获取服务级 `write_lock`（所有客户端写事务的路由+提交都在该锁内），做**屏障最后一趟**
   old→new 复制并推进新侧序列地板；
3. 在锁内原子翻转 `active`；HTTP 服务进程、监听套接字、PID 均不重启。

写段的 MQ 发布在事务提交、锁释放之后进行（捕获本次路由的 side）：即使发布时刻跨越
切换点，消息仍进入其事务所属侧的队列，由该侧封存端按状态机处理，后续对账收敛。

### 3.5 暂扣一笔、撤段 fence 与放行

剧本中对受害者段 `H`（专用 `vol-drama`，3 MB）：

1. **先**在 old broker 注册 hold 规则 `match:{request_id:<victim>}`，**再**经 API 在 old 侧
   创建 H；旧封存端下一次拉取时，broker 把恰好匹配的那一条消息移入 `held` 区并持久化，
   其余消息正常投递——`GET /admin/mq/hold` 可断言被扣的正是 H。
2. 用 broker 级 **delivery pause 闸门**冻结 old 队列投递（原子，避免「暂停 worker 时
   已在途的 fetch 仍可能取走新消息」的竞态），随后创建 12 个已知的未撤旧段
   `keep-00..11`（各 250 KB），它们在 old ready 队列中确定性堆积。
3. 2 s 追平 + 切换到 new（PID 不变）；H 已随复制在 new 库中为 `unsealed`。
4. 经 **new 侧 API 撤 H**：new 上 `unsealed→cancelled` 退 3 MB；服务同步向 **old 库**
   传播 cancel fence（同样走条件撤单），old H 立即变 `cancelled` 并退额一次。
5. 暂停 new 队列投递后，用两个新段（4 MB + 6 MB）把 `vol-drama`（配额 10 MB）精确占满；
   再写 1 字节必然 `409 quota_exceeded`，且经 broker inspect 按请求号断言**没有任何消息
   入队**、配额仍为满。
6. 恢复 old 投递并 `release-hold` 放行 H：旧封存端处理 H 时条件封存命中
   `cancelled` → 返回 `cancelled_skip`，**不复活、不封存、不退额**（每段 outcome 持久化，
   可经 `/admin/sealer/outcome` 查验）；12 个 keep 段及合同套件任务全部正常 `sealed` 退额。
7. 切回 old（同样追平+屏障），继续带载 6 s 并发，停压测，排空两条队列，执行双向
   `reconcile` 到不动点，`/admin/consistency` 断言两库卷计数与全部段记录逐字段一致。

### 3.6 双向对账与冲突收敛

`reconcile` 按 `segment_no` 求并集，状态采用单调秩
`unsealed(0) < cancelled(1) < sealed(2)` 合并（封存是不可逆落盘事实；若出现
「旧侧封存 vs 新侧撤销」的跨侧竞争，条件事务保证每侧各退额一次，对账以更推进的状态
收敛，并重算两侧计数器）。卷、请求日志取并集；序列高水位取 max；最后重建
`volumes.unsealed_bytes = SUM(unsealed segments)`。本剧本的关键段（H、keep、fill）
在协议保证下两侧终态完全相同，最终 `merge_conflicts=[]`、`equal=true`。

---

## 4. HTTP API 契约

所有请求/响应均为 JSON。错误体：`{"ok":false,"error":"<code>","message":"..."}`。

### 客户端接口

| 方法 & 路径 | 说明 | 成功 / 错误 |
|---|---|---|
| `POST /v1/segments` | 写段。body：`request_id`(非空≤128)、`volume_id`(正整数或字符串)、`bytes`(正整数，拒绝 bool/0/负数/字符串)、`digest`(非空≤256) | 200 `{segment_no,request_id,volume_id,bytes,digest,status:"unsealed"}`；重放同体 + `X-Idempotent-Replay:1`；参数非法 **422** `invalid_params/invalid_bytes`；未知卷 **422** `unknown_volume`；请求号异参 **409** `request_id_conflict`；超额 **409** `quota_exceeded` |
| `GET /v1/segments/<segment_no>` | 查段（当前 active 侧） | 200 段记录；段号非法 **422**；不存在 **404** `segment_not_found` |
| `POST /v1/segments/<segment_no>/cancel` | 撤未封存段并退额 | 首次 200 `{status:"cancelled",refunded_bytes:<b>,idempotent:false,fence:{...}}`；重复 200 `idempotent:true,refunded_bytes:0`；非法段号 422；未知段 404；已封存 **409** `segment_already_sealed` |
| `GET /v1/volumes/<volume_id>` | 卷配额与未封存字节 | 200 `{volume_id,quota_bytes,unsealed_bytes,available_bytes,side}`；未知卷 **422** |
| `GET /healthz` | 存活/PID | 200 `{ok:true,pid,active_side}` |

### 切流 / 运维接口（场景与脚本使用）

| 方法 & 路径 | 说明 |
|---|---|
| `GET /admin/state` | PID、active 侧、两侧 DB 路径/序列/段数/MQ 可达性、切换次数 |
| `POST /admin/seed` | 向指定侧预置卷与热段（`{side,request_prefix,volumes:[{volume_id,quota_bytes,segments:[{request_id,bytes,digest,enqueue}]}]}`） |
| `POST /admin/sync` | `{direction:"old->new\|new->old\|both", seconds:<追平预算>}` |
| `POST /admin/switch` | `{to:"old\|new", catchup_seconds:0}`：屏障复制 + 翻路由，返回前后序列与 PID |
| `POST /admin/reconcile` | 双向对账到不动点，返回差异/轮次/合并冲突 |
| `GET /admin/consistency` | 只读裁判：两侧卷、全部段、计数完整性与 diff |
| `GET /admin/db/segment?side=&segment_no=`、`GET /admin/db/volume?side=&volume_id=` | 轻量单记录读（轮询用） |
| `GET /admin/mq/stats?side=` | 队列深度/计数/规则/held |
| `POST /admin/mq/hold` `{side,match:{request_id\|segment_no}}`；`GET /admin/mq/hold?side=`；`POST /admin/mq/release-hold`；`POST /admin/mq/pause` `{side,paused}`；`GET /admin/mq/inspect?side=&request_id=` | 队列暂扣/放行/闸门/核查 |
| `POST /admin/sealer/control` `{side,paused}`；`GET /admin/sealer/stats?side=`；`GET /admin/sealer/outcome?side=&segment_no=` | 封存端暂停/统计/单段处置结果 |

示例：

```bash
# 写一段（旧侧初始 active）
curl -s localhost:18080/v1/segments -H 'Content-Type: application/json' -d '{
  "request_id":"req-0001","volume_id":"vol-1","bytes":1048576,
  "digest":"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"}'
# 同请求号同参重试 -> 同一 segment_no
# 撤单
curl -s -X POST localhost:18080/v1/segments/12/cancel
# 切到新侧
curl -s -X POST localhost:18080/admin/switch -H 'Content-Type: application/json' -d '{"to":"new"}'
```

---

## 5. 运行方式

### 5.1 Docker Compose（题目要求的交付形态）

前置：安装 Docker Engine 与 Compose 插件（`docker compose version` 可用）。

```bash
# 一键：构建镜像 -> 启动 mq-old/mq-new/sealer-old/sealer-new/api ->
#       容器内运行完整验收场景 -> 归档 compose 日志到 results/runs/<RUN_ID>/ -> down -v
scripts/run_compose.sh            # 全量时序
scripts/run_compose.sh --quick    # 缩短等待的冒烟
scripts/run_compose.sh --keep     # 保留栈与卷，便于人工排查
```

手动方式：

```bash
docker compose up -d --build
curl -s localhost:18080/healthz
docker compose run --rm scenario                       # 完整剧本（报告写入 ./results）
# 单独跑长稳压测（可选 profile）：
docker compose --profile load up loadgen
docker compose down -v
```

Compose 服务：`mq-old`、`mq-new`（各自 9100 + 持久化卷 + 健康检查）、
`sealer-old`（admin 19111）、`sealer-new`（admin 19112）、`api`（宿主
`18080->8080`，双网络，健康检查），以及 `scenario`（profile `scenario`，一次性）、
`loadgen`（profile `load`）。镜像基于 `python:3.11-slim`，**不 pip 安装任何包**。

### 5.2 本机原生多进程（本工作区实际执行验证的方式）

当前沙箱没有 Docker 守护进程且无 root/用户命名空间，因此交付前用同一套模块以
原生进程把完整拓扑跑通并留存了证据（`results/runs/local-20261210-043656-109267/`
含各组件日志、loadgen 报告与运行时 DB/队列快照）：

```bash
scripts/run_local.sh                 # OUTPUT_DIR 默认 mktemp -d /tmp/solo-check.XXXXXXXX
scripts/run_local.sh /path/to/dir   # 指定输出目录（DB/WAL/日志/PID/状态）
QUICK=1 scripts/run_local.sh        # 缩短时序的冒烟（仍 121 项检查）
KEEP_TMP=1 scripts/run_local.sh      # 成功后也保留临时目录
```

可调环境变量：`API_PORT`(18080)、`MQ_OLD_PORT`(19101)、`MQ_NEW_PORT`(19102)、
`SEALER_OLD_PORT`(19111)、`SEALER_NEW_PORT`(19112)、`SEALER_WORKERS`(4)、`PYTHON`。
脚本退出时按 PID 清理全部子进程，把日志/报告归档到
`results/runs/<RUN_ID>/`；成功删除私有临时目录，失败保留并打印路径。

也可以分别手动启动（`PYTHONPATH=/workspace`）：

```bash
python -m hotseg.mq_broker  --name old --port 19101 --data-dir /tmp/x/mq-old
python -m hotseg.mq_broker  --name new --port 19102 --data-dir /tmp/x/mq-new
python -m hotseg.sealer --side old --db-path /tmp/x/old.db --mq-host 127.0.0.1 --mq-port 19101 --admin-port 19111 --workers 4
python -m hotseg.sealer --side new --db-path /tmp/x/new.db --mq-host 127.0.0.1 --mq-port 19102 --admin-port 19112 --workers 4
HOTSEG_OLD_DB=/tmp/x/old.db HOTSEG_NEW_DB=/tmp/x/new.db \
HOTSEG_OLD_MQ=127.0.0.1:19101 HOTSEG_NEW_MQ=127.0.0.1:19102 \
HOTSEG_SEALER_OLD_URL=http://127.0.0.1:19111 HOTSEG_SEALER_NEW_URL=http://127.0.0.1:19112 \
  python -m hotseg.api_server --port 18080
python -m hotseg.scenario --base-url http://127.0.0.1:18080
```

### 5.3 单独使用压测端

```bash
python -m hotseg.loadgen --base-url http://localhost:18080 \
  --concurrency 16 --duration 300 --volumes vol-1,vol-2 \
  --min-bytes 1000 --max-bytes 200000 \
  --status-file /tmp/load-status.json --report /tmp/load-report.json --run-id demo
# duration=0 表示一直跑到 SIGTERM（场景编排即用此模式并在阶段边界终止它）
```

混合权重：60% 新建 / 18% 同参重试（校验段号一致）/ 15% 撤单（含重复撤）/ 5% 查询；
输出 HTTP 状态计数、动作计数、时延分位、重试不匹配样本。

---

## 6. 验收场景覆盖（`hotseg/scenario.py`，121 项断言）

1. **预检**：healthz/PID、初始 active=old、两侧 MQ 可达。
2. **预置旧库**：`vol-1`（2 GB 配额 + 3 个共 6 MB 且入队的热段，等待封存退额）、
   `vol-2`（1 GB + 2 个共 2.5 MB **不入队**热段，长期占用）、剧本专用
   `vol-drama`（10 MB）、`vol-q`（1 MB）。
3. **契约套件**：8 类非法 body → 422；未知卷写/查 → 422；未知段查/撤 → 404；
   非法段号 → 422；同参重放同号、异参 409 且**不推进段号/不入队**；队列投递闸门下
   确定性验证超额 409、不占额、inspect 无消息、精确填满后 1 字节 409；撤已封存 → 409；
   撤单首次退额、重复幂等零退额；恢复投递后合同任务按状态机收敛。
4. **持续并发压测**：10 worker（可配）混合写/重试/撤/查，贯穿后续所有阶段。
5. **暂扣与切换**：按 victim 请求号预置 hold → 创建 H → 断言旧队列 held 的恰为 H；
   broker pause 后造 12 个 keep 段；2 s old→new 追平；切换并断言 PID 不变、新序列地板
   ≥ 旧高水位；在 new 侧发 32 并发合规突发并断言全部 200 且 max < 300 ms。
6. **撤段 + 占满 + 放行**：H 在 new 可见为 unsealed；撤 H 返回退 3 MB 且 fence 到 old；
   重复撤幂等；两侧 H=cancelled、drama 配额归 0、计数器无不一致；new pause 后
   4+6 MB 新段精确占满、1 字节超额 409 且 inspect 无消息；恢复 old 并 release H；
   断言旧封存端对 H 的结果为 `cancelled_skip`（不复活/不重退）；12 keep 全部 sealed；
   合同任务收敛；恢复 new。
7. **切回与排空**：new→old 追平后切回，PID 仍不变；old 侧再发 32 并发 SLA（<300 ms）
   且段号延续；继续带载 6 s 后停压测；两队列深度归零；reconcile 到 equal；
   断言两库卷计数/全部段记录/计数完整性/段数/序列高水位一致；H 与 fill/keep 终态正确；
   最终 PID == 初始 PID；切换记录恰为 2 次。

报告产物：`results/VERIFICATION-<run-id>.md`（逐项表格 + 关键测量）、
`results/scenario-report-<run-id>.json`（全量机器可读）、
`results/loadgen-report-<run-id>.json`，以及 `results/runs/<run-id>/` 下的
各组件日志与运行时快照。

---

## 7. 配置与代码布局

环境变量（API，均有默认值，Compose 已注入）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `HOTSEG_OLD_DB` / `HOTSEG_NEW_DB` | `/data/old/old.db` / `/data/new/new.db` | 两独立 SQLite 路径 |
| `HOTSEG_OLD_MQ` / `HOTSEG_NEW_MQ` | `mq-old:9100` / `mq-new:9100` | 两侧 broker `host:port` |
| `HOTSEG_SEALER_OLD_URL` / `HOTSEG_SEALER_NEW_URL` | `http://sealer-old:19111/19112` | 封存端 admin 代理地址 |

`hotseg/` 模块：

- `codec.py`：长度前缀 JSON 帧；`util.py`：日志/HTTP 客户端/哈希/原子写。
- `db.py`：`Store`（Schema、条件事务、配额、幂等、封存/撤单状态机、同步用 upsert、
  计数器重建与完整性）。
- `mq_broker.py` / `mq_client.py`：持久队列 broker 与客户端。
- `sealer.py`：独立封存端 + admin HTTP（health/stats/outcome/control）+ worker 池。
- `service.py`：`DirectoryService`（路由、屏障锁、写段/撤单/fence、seed、sync、switch、
  reconcile、MQ/封存端代理）。
- `sync.py`：单向追平（单调状态合并）、双向 reconcile、一致性裁判。
- `api_server.py`：HTTP 路由与状态码映射（listen backlog 256）。
- `validate.py`：422 参数校验；`loadgen.py`：并发压测端；`scenario.py`：验收剧本与报告。
- `scripts/run_local.sh` / `scripts/run_compose.sh`：两种一键复现。

存储/队列均通过薄抽象隔离：若要把 SQLite 换成 PostgreSQL、把自研 broker 换成
RabbitMQ/Redis，只需替换 `db.Store` 的 SQL 方言层与 `mq_client.MQClient` 的传输，
服务协议与切流/对账状态机不变（当前 SQL 仅使用双方言共通的 `INSERT ... ON CONFLICT`、
`RETURNING`、条件 UPDATE 与 `SUM(CASE...)` 风格聚合）。

---

## 8. 验证范围与环境说明

- 本工作区所在沙箱**未安装 Docker/containerd、无 `/var/run/docker.sock`、无 root 与
  user namespace**，因此无法在此实际执行 `docker compose up`；`docker-compose.yml`
  已用 PyYAML 解析校验（7 个服务、2 网络、4 卷，结构正确），`Dockerfile` 仅拷贝
  纯标准库代码并执行 `compileall`。
- 题目要求的全部行为已用**与容器内完全相同的模块**通过 `scripts/run_local.sh`
  以 5 个原生进程（2 broker + 2 sealer + 1 API）+ 压测/场景进程完成全量时序验证，
  最终一次 **121/121 PASS**（证据见 `results/`）。期间发现并修复了三个真实问题：
  切换反向同步的盲目覆盖会把已封存段回退为 unsealed（改为单调状态合并）、
  写锁跨 MQ fsync 拉长 SLA 尾延迟（发布移出屏障临界区）、默认 listen backlog=5
  导致突发连接触发 ~1 s SYN 重传（各服务 backlog 提升到 128/256，SLA max 从
  ~1.1 s 降到 ≤166 ms）。
- 在具备 Docker 的目标环境执行 `scripts/run_compose.sh` 即可复现同一验收。
