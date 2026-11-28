#!/usr/bin/env python3
"""失败 Job 归档清理的真实 HTTP 校验（配合 docker compose 或 run_local.sh）。

阶段之间由调用方重启 maintenance-api 进程，验证“删除响应超时 + 服务重启后
沿用已有报告继续对账”。

  phase1: 首次归档 -> 完整报告（失败条件 + 直属 Pod 退出状态）-> 删除完成；
          再对另一个 Job 注入 DELETE 超时（删除已生效但响应挂起）-> 报告仍可查
  phase2: 重启后按同一 UID 重提 -> 沿用报告、不重复 DELETE，确认完成后返回完成
  phase3: 原 UID 消失后出现同名新 Job -> 重提旧 UID 不得删除新 Job
"""
from __future__ import annotations

import os
import sys

import httpx

API = os.getenv("API", "http://127.0.0.1:8000")
FAKE = os.getenv("FAKE", "http://127.0.0.1:8001")
NS = "db-maint"

JOB = "nightly-backup-29182800"
UID = "failed-run-29182800"
JOB2 = "cleanup-failed-29182800"
UID2 = "failed-cleanup-run-29182800"


def check(label: str, cond: bool, detail: str = "") -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {label} {detail}")
    if not cond:
        sys.exit(1)


def seed_failed_runs() -> None:
    """（重新）播种两个失败的 Job 及各自的直属 Pod。"""
    httpx.post(f"{FAKE}/__admin__/seed", json={
        "jobs": [
            {"namespace": NS, "name": JOB, "uid": UID, "cronjob": "backup-job",
             "failed": True, "reason": "BackoffLimitExceeded",
             "message": "Job has reached the specified backoff limit"},
            {"namespace": NS, "name": JOB2, "uid": UID2, "cronjob": "cleanup-job",
             "failed": True, "reason": "BackoffLimitExceeded",
             "message": "Job has reached the specified backoff limit"},
        ],
        "pods": [
            {"namespace": NS, "name": f"{JOB}-pod1", "job": JOB, "job_uid": UID,
             "phase": "Failed", "container": "backup",
             "exit_code": 137, "reason": "OOMKilled"},
            {"namespace": NS, "name": f"{JOB2}-pod1", "job": JOB2, "job_uid": UID2,
             "phase": "Failed", "container": "cleanup",
             "exit_code": 1, "reason": "Error"},
        ],
    }, timeout=5)


def job_state(name: str) -> dict | None:
    r = httpx.get(f"{FAKE}/__admin__/state/{NS}/job/{name}", timeout=5)
    return None if r.status_code == 404 else r.json()


def add_delete_fault(name: str) -> None:
    httpx.post(f"{FAKE}/__admin__/faults", json={
        "method": "DELETE",
        "path": f"/apis/batch/v1/namespaces/{NS}/jobs/{name}",
        "action": "delay", "delay": 5.0, "times": 1,
    }, timeout=5)


def submit(job_name: str, uid: str) -> dict:
    r = httpx.post(
        f"{API}/archives",
        json={"namespace": NS, "job_name": job_name, "uid": uid},
        timeout=10,
    )
    check("归档接口返回 200", r.status_code == 200, str(r.status_code))
    return r.json()


def main(phase: str) -> None:
    if phase == "1":
        seed_failed_runs()
        body = submit(JOB, UID)
        check("清理完成", body["state"] == "COMPLETED", body["state"])
        check("已确认删除", body["deleted"] is True)
        check("报告已保存", body["report_saved"] is True)
        check("失败条件已记录",
              body["report"]["job_conditions"][0]["type"] == "Failed")
        check("Pod 容器退出状态已记录",
              body["report"]["pods"][0]["containers"][0]["exit_code"] == 137)
        check("原 Job 已从替身消失", job_state(JOB) is None)

        r = httpx.get(f"{API}/archives/{UID}", timeout=5)
        check("按 UID 可查报告", r.status_code == 200 and r.json()["report"] is not None)

        # 第二个 Job：DELETE 先生效、再挂起（客户端超时）
        add_delete_fault(JOB2)
        body = submit(JOB2, UID2)
        check("删除响应超时不返回完成", body["state"] == "DELETE_PENDING", body["state"])
        check("未确认删除", body["deleted"] is False)
        check("报告在删除响应前已可查", body["report_saved"] is True, "")
        check("替身侧原 Job 已消失（删除已生效）", job_state(JOB2) is None)
        return

    if phase == "2":
        # 重启后按同一 UID 重提：沿用报告，确认原 UID 消失后完成
        again = submit(JOB2, UID2)
        check("重提后完成", again["state"] == "COMPLETED", again["state"])
        check("沿用同一报告", again["report"]["uid"] == UID2)
        deletes = [
            x for x in httpx.get(f"{FAKE}/__admin__/requests").json()
            if x["method"] == "DELETE" and x["path"].endswith(f"/jobs/{JOB2}")
        ]
        check("未重复发起 DELETE", len(deletes) == 1, str(len(deletes)))
        return

    if phase == "3":
        # 原 UID 消失后同名新 Job 出现
        httpx.post(f"{FAKE}/__admin__/seed", json={
            "jobs": [{"namespace": NS, "name": JOB2, "uid": "uid-new-run",
                      "cronjob": "cleanup-job", "failed": True}],
        }, timeout=5)
        again = submit(JOB2, UID2)
        check("旧 UID 重提仍返回完成", again["state"] == "COMPLETED", again["state"])
        check("同名新 Job 被保留", job_state(JOB2)["metadata"]["uid"] == "uid-new-run")
        print("\n归档清理端到端断言通过 ✅")
        return

    raise SystemExit(f"未知阶段：{phase}")


if __name__ == "__main__":
    main(sys.argv[1])
