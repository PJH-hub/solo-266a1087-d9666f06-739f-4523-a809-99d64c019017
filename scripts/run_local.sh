#!/usr/bin/env bash
# 不使用 Docker 的本地启动方式（需要本机 Python 3.11 并已安装 requirements.txt）。
set -euo pipefail
cd "$(dirname "$0")"

export FAKE_K8S_SEED='[
  {"namespace": "db-maint", "name": "backup-job", "suspend": false},
  {"namespace": "db-maint", "name": "cleanup-job", "suspend": false},
  {"namespace": "db-maint", "name": "report-job", "suspend": true}
]'
export FAKE_K8S_SEED_JOBS='[
  {"namespace": "db-maint", "name": "nightly-backup-29182800",
   "uid": "failed-run-29182800", "cronjob": "backup-job", "failed": true,
   "reason": "BackoffLimitExceeded",
   "message": "Job has reached the specified backoff limit"}
]'
export FAKE_K8S_SEED_PODS='[
  {"namespace": "db-maint", "name": "nightly-backup-29182800-pod1",
   "job": "nightly-backup-29182800", "job_uid": "failed-run-29182800",
   "phase": "Failed", "container": "backup",
   "exit_code": 137, "reason": "OOMKilled"}
]'

python3 -m uvicorn fake_k8s.app:app --host 127.0.0.1 --port 8001 &
FAKE_PID=$!

K8S_BASE_URL=http://127.0.0.1:8001 \
K8S_TIMEOUT=2.0 \
DB_PATH=./data/maintenance.db \
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
API_PID=$!

trap 'kill $FAKE_PID $API_PID 2>/dev/null || true' EXIT
wait
