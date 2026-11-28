# 数据库检修 CronJob 暂停服务 + 失败 Job 归档清理

数据库检修前，值班员用本服务按**检修单号**暂停同一命名空间下会访问该库的
Kubernetes CronJob；检修完成后凭**原单号**恢复。服务保证：

- 同一任务被多张未结束检修单引用时持续暂停，**最后一张单结束后才恢复**；
- 恢复目标是**第一张单受理前该任务的原始 `spec.suspend`（基线）**；
- 接口**逐项返回**处理结果，并明确列出 `retryable_jobs`（待重试任务）；
- 即使 Kubernetes 已更新暂停状态但响应超时，甚至服务进程重启，
  按原单号重新提交即可从断点续作，引用计数不会重复、基线不会丢失。

清理失败的 Job 前，用**归档清理接口**先留证据再删除：

- 凭**命名空间 + Job 名 + UID** 提交，以 UID 区分同一次运行；
- 首次归档只接受**由 CronJob 控制**且已进入 **Failed 终态**的 Job；
- 报告记录 Job 的失败条件与**直属 Pod** 的容器退出状态，可按 UID 查询；
- **采集不全或报告保存失败时保留 Job**，不发起删除；
- **完整报告落盘之后才发起删除**，即使删除响应未回来，报告也能查到；
- 删除响应超时或服务重启后重提，**沿用已有报告**（不重复采集、不重复删除）；
- 只有**报告已保存且确认原 UID 已消失**才返回清理完成；
  期间出现的**同名新 Job（不同 UID）一律保留**。

## 目录结构

```
app/                  FastAPI 服务
  main.py             HTTP 路由（检修单、CronJob、归档清理、健康检查）
  service.py          工单状态机 + 引用计数 + 崩溃恢复（核心逻辑）
  archive.py          失败 Job 归档清理状态机（报告采集 -> 落盘 -> 删除对账）
  k8s_client.py       Kubernetes batch/v1 CronJob、Job 与 v1 Pod 客户端（错误归一化）
  db.py               SQLite 持久化（WAL；工单 + 归档记录）
  schemas.py          请求/响应模型与状态枚举
fake_k8s/             本地 Kubernetes API 替身（可复现“已生效但超时”）
  app.py              CronJob GET/PATCH、Job GET/DELETE、Pod GET/LIST + 故障注入管理接口
  store.py            内存对象存储、故障规则、审计日志、Job/Pod 规范化
tests/                32 个端到端用例（含真实 HTTP 超时与进程重启模拟）
scripts/
  run_local.sh        不用 Docker 的本地双进程启动
  e2e_check.py        检修暂停三阶段端到端校验脚本（含两次重启）
  e2e_archive_check.py 归档清理三阶段校验（删除超时、重启沿用报告、同名新 Job）
demo.sh               docker compose 一键演示（检修暂停 + 归档清理）
docker-compose.yml    maintenance-api + fake-k8s 两个服务
Dockerfile
```

## 快速开始（docker compose）

```bash
docker compose up --build
# 检修服务:  http://localhost:8000  （Swagger 文档 /docs）
# K8s 替身:  http://localhost:8001
```

替身在启动时播种了三个 CronJob（见 `docker-compose.yml` 的 `FAKE_K8S_SEED`），
以及一个已 Failed 的 Job 及其直属 Pod（`FAKE_K8S_SEED_JOBS` / `FAKE_K8S_SEED_PODS`）：

| 命名空间 | CronJob | 受理前 suspend |
| --- | --- | --- |
| db-maint | backup-job | false（运行） |
| db-maint | cleanup-job | false（运行） |
| db-maint | report-job | **true（本就暂停）** |

| 命名空间 | 失败 Job | UID | 直属 Pod 退出状态 |
| --- | --- | --- | --- |
| db-maint | nightly-backup-29182800 | `failed-run-29182800` | backup: exit 137（OOMKilled） |

另开终端运行完整演示（正常流程 + 超时续作 + 重叠工单 + 基线恢复 + 归档清理）：

```bash
./demo.sh
```

## 接口

### 1. 受理检修单（暂停）

```bash
curl -sS -X POST http://localhost:8000/orders/start \
  -H 'Content-Type: application/json' \
  -d '{
    "order_id": "WO-20261128-01",
    "namespace": "db-maint",
    "cron_jobs": ["backup-job", "cleanup-job"]
  }'
```

响应逐项给出每个任务的 `state`、`retryable`、`message`、当前 `suspend`，
并汇总 `retryable_jobs`。同一单号重复提交即为**续作/重试**（清单不一致会返回 409）。

### 2. 结束检修单（恢复）

```bash
curl -sS -X POST http://localhost:8000/orders/end \
  -H 'Content-Type: application/json' -d '{"order_id": "WO-20261128-01"}'
```

### 3. 查询

- `GET /orders/{order_id}`：工单与逐项状态
- `GET /orders`：全部工单
- `GET /cronjobs`：每个任务的基线、当前暂停态、引用计数

### 4. 归档清理失败的 Job

```bash
curl -sS -X POST http://localhost:8000/archives \
  -H 'Content-Type: application/json' \
  -d '{
    "namespace": "db-maint",
    "job_name": "nightly-backup-29182800",
    "uid": "failed-run-29182800"
  }'
```

字段 `job_name` 也接受别名 `name`。响应给出：

| 字段 | 含义 |
| --- | --- |
| `state` | `REPORT_PENDING` / `REPORT_FAILED` / `REPORT_SAVED` / `DELETE_PENDING` / `COMPLETED` |
| `retryable` | 是否可凭同一 UID 重提续作（`COMPLETED` 时为 false） |
| `report_saved` | 报告是否已完整保存（重提时沿用同一份报告） |
| `deleted` | 是否已确认原 UID 的 Job 从集群消失、清理完成 |
| `report` | 报告本体，未完整采集时为 `null` |

报告内容：`job_conditions`（Job 的 `status.conditions`，含 `Failed` 终态）、
`pods[].containers[]`（直属 Pod 每个容器 `terminated` 的 `exit_code`、`signal`、
`reason`、`message`、起止时间）、`captured_at` 采集时刻。

- `GET /archives/{uid}`：**按 UID** 查询报告与状态（删除响应未回来或服务重启后同样可查）
- `GET /archives`：全部归档记录

首次提交会先校验 Job 是否由 CronJob 控制且已 Failed；不满足返回 409。
Job 不存在返回 404。提交的 UID 与当前同名 Job 不一致也返回 409，并保留该同名 Job
（它属于另一次运行）。同一 UID、不同命名空间/Job 名再次提交同样返回 409。
首次受理时暂时读不到集群（超时/5xx）返回 503，且不创建任何记录，稍后重提即可。

### 归档清理状态机

```
首次: 校验(受 CronJob 控制 & Failed) ─> REPORT_PENDING ─> 采集报告
                            ├─ 采集不全/保存失败 ─> REPORT_FAILED（可重试，Job 保留）
                            └─ 保存成功 ─> REPORT_SAVED
                                          ─> DELETE_PENDING ─> 确认原 UID 消失 ─> COMPLETED
重提: REPORT_FAILED ─> 重新采集；已保存的报告 ─> 一律沿用
     DELETE_PENDING ─> 先对账：原 UID 已消失 ─> COMPLETED
                     原 UID 仍在 ─> 再次 DELETE；响应超时 ─> 保持 DELETE_PENDING（可重试）
                     同名新 Job（不同 UID） ─> 绝不删除，视为原 UID 已清理
```

### 任务项状态机

```
开始: PENDING_START ──> SUSPENDING ──> SUSPENDED（终态）
                         └─ 超时/5xx ─> 保持 SUSPENDING（retryable=true，重试先 GET 对账）
                       GET 404/PATCH 404 ─> NOT_FOUND（不可重试终态）
结束: SUSPENDED ──> RESUMING ──> RELEASED（终态）
                     └─ 超时/5xx ─> 保持 RESUMING（retryable=true）
```

## “已生效但响应超时”是怎么被正确处理的

Kubernetes 的 PATCH 超时存在一种危险情况：**服务端对象已经更新，只是响应没回来**。
本服务的处理原则：

1. **先落盘再调用**：下发 PATCH 前，基线 `baseline_suspend` 和 `SUSPENDING`
   状态已写入 SQLite；PATCH 返回前绝不增加引用计数；
2. 超时后任务保持 `SUSPENDING/RESUMING` 并标记 `retryable=true`，
   不假定成功也不假定失败；
3. 重试（或重启后凭原单号续作）时**先 GET 对账**：发现目标状态已生效则补登记
   引用并结项，不会重复 PATCH、不会重复计数；
4. 结束流程同理，且引用计数与每个任务项的 `ref_counted` 标志都持久化，
   任何时刻崩溃都不会产生悬挂引用。

## Kubernetes API 替身（fake-k8s）

替身实现了：

- `GET/PATCH /apis/batch/v1/namespaces/{ns}/cronjobs/{name}`
- `GET/DELETE /apis/batch/v1/namespaces/{ns}/jobs/{name}`
- `GET /api/v1/namespaces/{ns}/pods`（支持 `labelSelector`）、
  `GET /api/v1/namespaces/{ns}/pods/{name}`

故障注入的关键顺序是**先让变更生效（PATCH 合并 / DELETE 移除对象），再挂起/断连**，
从而真实复现“集群已更新但客户端超时”：

```bash
# backup-job 的下一次 PATCH：先生效，再挂起 10 秒（客户端 2 秒超时）
curl -sS -X POST http://localhost:8001/__admin__/faults \
  -H 'Content-Type: application/json' \
  -d '{"method":"PATCH","namespace":"db-maint","name":"backup-job",
       "action":"delay","delay":10,"times":1}'

# 某失败 Job 的下一次 DELETE：先删除，再挂起（模拟删除已生效但响应超时）
curl -sS -X POST http://localhost:8001/__admin__/faults \
  -H 'Content-Type: application/json' \
  -d '{"method":"DELETE",
       "path":"/apis/batch/v1/namespaces/db-maint/jobs/nightly-backup-29182800",
       "action":"delay","delay":10,"times":1}'
```

- `action`：`delay`（挂读到超时）、`drop`（生效后重置连接）、`error`（返回 500）；
- `times`：命中次数，`-1` 为永久；规则在动作执行前消费，重试不会被反复命中；
- `path`：可选精确路径（同名对象既是 Job 又是 Pod 时用来区分）；
- 也可在单次请求上加头 `X-Fake-K8s-Fault: {"action":"delay","delay":10}`；
- `GET /__admin__/requests`：审计日志，每条记录 `applied`（故障前是否已生效）；
- `GET /__admin__/objects`、`GET /__admin__/jobs`、`GET /__admin__/pods`、
  `GET /__admin__/state/{ns}/{name}`、`GET /__admin__/state/{ns}/{kind}/{name}`：
  查看替身中的对象；
- `POST /__admin__/seed`：一次播种 `cronjobs` / `jobs` / `pods`
  （Job 支持扁平写法：`cronjob`、`failed`、`reason`、`message`；
  Pod 支持 `job`、`job_uid`、`exit_code`、`reason`、`container`，未给 `job_uid` 时
  自动取同名 Job 的 UID）；
- `POST /__admin__/reset`、`POST /__admin__/drain`。

## 重启恢复的验证方式

单元测试中用“新建 Database + 新 K8sClient 指向同一 SQLite 文件”模拟进程重启；
真实进程级验证：

```bash
pip install -r requirements.txt
./scripts/run_local.sh                      # 终端 A：启动两个服务
API=http://127.0.0.1:8000 FAKE=http://127.0.0.1:8001 \
  python3 scripts/e2e_check.py 1            # 终端 B：注入故障并受理（出现待重试）
# 杀掉 8000 端口的 uvicorn 后重新执行 run_local.sh 中的 API 启动命令
python3 scripts/e2e_check.py 2              # 重启后续作 + 结束侧再注入一次故障
# 再次重启 API
python3 scripts/e2e_check.py 3              # 原单号结束，校验基线恢复

# 归档清理同理（删除已生效但响应超时的验证）
API=http://127.0.0.1:8000 FAKE=http://127.0.0.1:8001 \
  python3 scripts/e2e_archive_check.py 1    # 归档 + 另造一个“删除超时”的删除
# 重启 API 后
python3 scripts/e2e_archive_check.py 2      # 重提旧 UID：沿用报告并完成
python3 scripts/e2e_archive_check.py 3      # 同名新 Job 必须保留
```

## 运行测试

```bash
pip install -r requirements.txt
python3 -m pytest tests/ -q
```

32 个用例覆盖：完整生命周期、本就暂停任务的基线保持、多单引用计数、
404 不可重试、幂等续作、409 冲突、GET/PATCH 超时与 500、连接中断、
重启后续作、引用不重复计数、HTTP 层状态码与响应结构；归档清理方面覆盖
首次归档条件校验（Failed 终态、CronJob 控制）、报告内容、采集不全保留 Job、
报告落盘失败保留 Job、先落盘后删除、删除超时后报告可查、重启重提沿用报告、
确认原 UID 消失才完成、同名新 Job 保留、UID 冲突。

## 接入真实集群

通过环境变量切换目标（无需改代码），推荐用 RBAC 限制 ServiceAccount 仅拥有
CronJob 的 `get/patch`，以及归档所需的 Job `get/delete` 和 Pod `list/get` 权限：

| 变量 | 说明 | 默认 |
| --- | --- | --- |
| `K8S_BASE_URL` | apiserver 地址，如 `https://kubernetes.default.svc` | `http://fake-k8s:8001` |
| `K8S_TOKEN` | ServiceAccount 令牌 | 空 |
| `K8S_CA_FILE` | 集群 CA 证书路径 | 空（TLS 验证） |
| `K8S_TIMEOUT` | 单次请求超时秒数 | `2.0` |
| `DB_PATH` | SQLite 文件路径（建议挂载持久卷） | `/data/maintenance.db` |

> 删除使用 `propagationPolicy=Background` 级联清理直属 Pod；报告在删除前已保存，
> 因此 Pod 的退出状态不会因 Pod 被回收而丢失。

> 部署形态说明：服务按单副本设计，工单处理在进程内串行化并配合 SQLite 事务；
> 多副本部署需更换为带行锁/事务的外部数据库。
