#!/usr/bin/env bash
# 端到端演示：
#   1) docker compose 启动检修服务 + Kubernetes API 替身
#   2) 正常受理/结束检修单
#   3) 注入“PATCH 已生效但响应超时”故障，展示待重试标记与原单号续作
#   4) 两张检修单重叠，验证最后一张单结束后才恢复基线
set -euo pipefail

API=${API:-http://localhost:8000}
FAKE=${FAKE:-http://localhost:8001}
NS=db-maint

pp() { python3 -m json.tool; }
req() { # method url [json-body]
  local m=$1 u=$2 body=${3:-}
  if [[ -n $body ]]; then
    curl -sS -X "$m" "$u" -H 'Content-Type: application/json' -d "$body"
  else
    curl -sS -X "$m" "$u"
  fi
}

echo "==> 0. 等待服务就绪"
for _ in $(seq 1 30); do
  curl -sf "$API/healthz" >/dev/null && curl -sf "$FAKE/healthz" >/dev/null && break
  sleep 1
done

echo "==> 1. 替身中的初始 CronJob（report-job 受理前就是暂停态）"
req GET "$FAKE/__admin__/objects" | pp

echo "==> 2. 受理检修单 WO-DEMO-1：暂停两个任务"
req POST "$API/orders/start" "{
  \"order_id\": \"WO-DEMO-1\",
  \"namespace\": \"$NS\",
  \"cron_jobs\": [\"backup-job\", \"report-job\"]
}" | pp

echo "==> 3. 注入故障：backup-job 的下一次 PATCH 先生效、再挂起 10 秒（客户端 2 秒超时）"
req POST "$FAKE/__admin__/faults" "{
  \"method\": \"PATCH\", \"namespace\": \"$NS\", \"name\": \"backup-job\",
  \"action\": \"delay\", \"delay\": 10, \"times\": 1
}" | pp

echo "==> 4. 受理第二张检修单 WO-DEMO-2（同一任务）：backup-job 超时，被标为待重试"
req POST "$API/orders/start" "{
  \"order_id\": \"WO-DEMO-2\",
  \"namespace\": \"$NS\",
  \"cron_jobs\": [\"backup-job\", \"cleanup-job\"]
}" | pp

echo "==> 5. 替身审计：backup-job 的 PATCH 已 applied=true，但客户端收到了超时"
req GET "$FAKE/__admin__/requests" | pp

echo "==> 6. 按原单号 WO-DEMO-2 重新提交（续作）：GET 对账发现已暂停，不再重复 PATCH"
req POST "$API/orders/start" "{
  \"order_id\": \"WO-DEMO-2\",
  \"namespace\": \"$NS\",
  \"cron_jobs\": [\"backup-job\", \"cleanup-job\"]
}" | pp

echo "==> 7. 先结束 WO-DEMO-1：backup-job 仍被 WO-DEMO-2 引用，保持暂停"
req POST "$API/orders/end" '{"order_id": "WO-DEMO-1"}' | pp

echo "==> 8. 再结束 WO-DEMO-2：最后一张单结束，恢复到第一张单受理前的暂停状态"
req POST "$API/orders/end" '{"order_id": "WO-DEMO-2"}' | pp

echo "==> 9. 最终集群状态：backup/cleanup 恢复运行，report 保持受理前的暂停态"
req GET "$FAKE/__admin__/objects" | pp
req GET "$API/cronjobs" | pp

echo "==> 10. 失败 Job 归档清理：凭 namespace + Job 名 + UID 提交"
FAILED_JOB=nightly-backup-29182800
FAILED_UID=failed-run-29182800
req GET "$FAKE/__admin__/state/$NS/job/$FAILED_JOB" | pp
req POST "$API/archives" "{
  \"namespace\": \"$NS\", \"job_name\": \"$FAILED_JOB\", \"uid\": \"$FAILED_UID\"
}" | pp

echo "==> 11. 按 UID 查询归档报告（Job 已删除，报告仍可查）"
req GET "$API/archives/$FAILED_UID" | pp

echo "==> 12. 注入“删除已生效但响应超时”：先删除，再挂起 10 秒"
req POST "$FAKE/__admin__/faults" "{
  \"method\": \"DELETE\",
  \"path\": \"/apis/batch/v1/namespaces/$NS/jobs/cleanup-failed-29182800\",
  \"action\": \"delay\", \"delay\": 10, \"times\": 1
}" | pp
req POST "$FAKE/__admin__/seed" "{
  \"jobs\": [{\"namespace\": \"$NS\", \"name\": \"cleanup-failed-29182800\",
             \"uid\": \"failed-cleanup-run-29182800\", \"cronjob\": \"cleanup-job\",
             \"failed\": true}],
  \"pods\": [{\"namespace\": \"$NS\", \"name\": \"cleanup-failed-29182800-pod1\",
             \"job\": \"cleanup-failed-29182800\",
             \"job_uid\": \"failed-cleanup-run-29182800\",
             \"phase\": \"Failed\", \"container\": \"cleanup\",
             \"exit_code\": 1, \"reason\": \"Error\"}]
}" | pp

echo "==> 13. 归档：删除响应超时，返回 DELETE_PENDING，但报告已可查"
req POST "$API/archives" "{
  \"namespace\": \"$NS\", \"job_name\": \"cleanup-failed-29182800\",
  \"uid\": \"failed-cleanup-run-29182800\"
}" | pp
req GET "$API/archives/failed-cleanup-run-29182800" | pp

echo "==> 14. 同一 UID 重提：沿用已有报告，确认原 UID 消失后返回 COMPLETED"
req POST "$API/archives" "{
  \"namespace\": \"$NS\", \"job_name\": \"cleanup-failed-29182800\",
  \"uid\": \"failed-cleanup-run-29182800\"
}" | pp

echo
echo "演示完成。可用 'docker compose logs maintenance-api' 查看服务日志。"
