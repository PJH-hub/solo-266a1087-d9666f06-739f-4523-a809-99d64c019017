"""替身的内存存储与故障规则匹配。

除 CronJob 外，还保存 batch/v1 Job 与 v1 Pod，用于演练“失败 Job 归档清理”：
- Job 可配置 ``status.conditions``（Failed 终态）与 CronJob ownerReferences；
- Pod 可配置容器退出状态（``status.containerStatuses[].state.terminated``）；
- 故障规则同样作用于 Job 的 GET/DELETE 与 Pod 的 GET。

为了让种子数据写起来简单，也接受“扁平”写法（见 ``seed_job`` / ``seed_pod``）。
"""
from __future__ import annotations

import copy
import json
import threading
import time
import uuid
from typing import Any

from pydantic import BaseModel, Field


class CronJobObject(BaseModel):
    apiVersion: str = "batch/v1"
    kind: str = "CronJob"
    namespace: str
    name: str
    suspend: bool = False
    schedule: str = "*/5 * * * *"

    def to_k8s(self) -> dict[str, Any]:
        return {
            "apiVersion": self.apiVersion,
            "kind": self.kind,
            "metadata": {
                "name": self.name,
                "namespace": self.namespace,
                "resourceVersion": str(self.resource_version),
            },
            "spec": {"schedule": self.schedule, "suspend": self.suspend},
        }

    resource_version: int = 1


class FaultRule(BaseModel):
    method: str = "PATCH"
    namespace: str | None = None
    name: str | None = None
    # 精确路径（可选）。同一 name 可能同时是 Job 与 Pod，靠 path 区分。
    path: str | None = None
    action: str = Field("delay", description="delay=先生效再挂起；drop=先生效再断连；error=返回500")
    delay: float = 30.0
    times: int = 1  # 命中多少次后自动失效；-1 表示永久
    id: str = ""


class AuditEntry(BaseModel):
    ts: float
    method: str
    path: str
    applied: bool  # 故障发生前状态是否已生效
    fault: str | None
    body: dict[str, Any] | None = None


# ---------------------------------------------------------------------- #
# Job / Pod 规范化：既接受完整 K8s JSON，也接受扁平种子写法
# ---------------------------------------------------------------------- #
def _cronjob_owner(namespace: str, cronjob_name: str) -> dict[str, Any]:
    return {
        "apiVersion": "batch/v1",
        "kind": "CronJob",
        "name": cronjob_name,
        "namespace": namespace,
        "uid": f"cj-{cronjob_name}",
        "controller": True,
        "blockOwnerDeletion": True,
    }


def normalize_job(body: dict[str, Any], namespace: str) -> dict[str, Any]:
    job = copy.deepcopy(body)
    meta = job.setdefault("metadata", {})
    meta.setdefault("namespace", namespace)
    meta.setdefault("name", job.get("name") or f"job-{uuid.uuid4().hex[:8]}")
    meta.setdefault("uid", job.get("uid") or uuid.uuid4().hex)
    meta.setdefault("resourceVersion", "1")
    meta.setdefault("labels", {})
    job.setdefault("apiVersion", "batch/v1")
    job.setdefault("kind", "Job")
    job.setdefault("spec", {})

    # 显式给出 ownerReferences（即使是空列表）时尊重原值；未给出才按扁平字段补。
    # 注意：默认“无 owner”，保证未受 CronJob 控制的 Job 不会被误判为可归档。
    if "ownerReferences" not in meta:
        cronjob = job.get("cronjob") or meta.get("labels", {}).get(
            "batch.kubernetes.io/cronjob-name"
        )
        if cronjob:
            meta["ownerReferences"] = [_cronjob_owner(meta["namespace"], cronjob)]
            meta["labels"].setdefault("batch.kubernetes.io/cronjob-name", cronjob)
        elif job.get("controlled_by_cronjob") is True:
            meta["ownerReferences"] = [_cronjob_owner(meta["namespace"], "seed-cronjob")]

    status = job.setdefault("status", {})
    conditions = status.get("conditions")
    if conditions is None:
        conditions = []
        # 扁平写法：failed=True 等价于 Failed 终态条件
        if job.get("failed") is True:
            conditions.append(
                {
                    "type": "Failed",
                    "status": "True",
                    "reason": job.get("reason", "BackoffLimitExceeded"),
                    "message": job.get("message", "Job has reached the specified backoff limit"),
                    "lastTransitionTime": job.get("failed_at", "2026-11-28T00:00:00Z"),
                }
            )
        if job.get("succeeded") is True:
            conditions.append(
                {
                    "type": "Complete",
                    "status": "True",
                    "reason": "CompletionsReached",
                    "message": "Reached expected number of succeeded pods",
                    "lastTransitionTime": "2026-11-28T00:00:00Z",
                }
            )
        status["conditions"] = conditions
    return job


def normalize_pod(body: dict[str, Any], namespace: str) -> dict[str, Any]:
    pod = copy.deepcopy(body)
    meta = pod.setdefault("metadata", {})
    meta.setdefault("namespace", namespace)
    meta.setdefault("name", pod.get("name") or f"pod-{uuid.uuid4().hex[:8]}")
    meta.setdefault("uid", pod.get("uid") or uuid.uuid4().hex)
    meta.setdefault("resourceVersion", "1")
    meta.setdefault("labels", {})
    pod.setdefault("apiVersion", "v1")
    pod.setdefault("kind", "Pod")
    pod.setdefault("spec", {})

    job_name = pod.get("job") or meta["labels"].get("job-name")
    job_uid = pod.get("job_uid") or meta["labels"].get("controller-uid")
    if job_name:
        meta["labels"].setdefault("job-name", job_name)
        meta["labels"].setdefault("batch.kubernetes.io/job-name", job_name)
    if job_uid:
        meta["labels"].setdefault("controller-uid", job_uid)
        meta["labels"].setdefault("batch.kubernetes.io/controller-uid", job_uid)
    if "ownerReferences" not in meta and job_name:
        meta["ownerReferences"] = [
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "name": job_name,
                "uid": job_uid,
                "controller": True,
                "blockOwnerDeletion": True,
            }
        ]

    status = pod.setdefault("status", {})
    status.setdefault("phase", pod.get("phase") or "Failed")
    if "containerStatuses" not in status:
        statuses: list[dict[str, Any]] = []
        containers = pod.get("containers")
        if containers:
            for c in containers:
                statuses.append(
                    {
                        "name": c.get("name", "main"),
                        "state": {
                            "terminated": {
                                "exitCode": c.get("exit_code", c.get("exitCode", 0)),
                                "signal": c.get("signal", 0),
                                "reason": c.get("reason", "Error"),
                                "message": c.get("message", ""),
                                "startedAt": c.get("started_at", "2026-11-28T00:00:00Z"),
                                "finishedAt": c.get("finished_at", "2026-11-28T00:00:01Z"),
                            }
                        },
                    }
                )
        elif "exit_code" in pod:
            statuses.append(
                {
                    "name": pod.get("container", "main"),
                    "state": {
                        "terminated": {
                            "exitCode": pod.get("exit_code", 0),
                            "signal": pod.get("signal", 0),
                            "reason": pod.get("reason", "Error"),
                            "message": pod.get("message", ""),
                            "startedAt": pod.get("started_at", "2026-11-28T00:00:00Z"),
                            "finishedAt": pod.get("finished_at", "2026-11-28T00:00:01Z"),
                        }
                    },
                }
            )
        status["containerStatuses"] = statuses
    return pod


class FakeK8sStore:
    def __init__(self) -> None:
        # key: (namespace, name) -> object
        self.objects: dict[tuple[str, str], CronJobObject] = {}
        self.jobs: dict[tuple[str, str], dict[str, Any]] = {}
        self.pods: dict[tuple[str, str], dict[str, Any]] = {}
        self.faults: list[FaultRule] = []
        self.audit: list[AuditEntry] = []
        # 不绑定事件循环：测试中多个 uvicorn 循环会复用同一模块级 store
        self.lock = threading.RLock()
        # 正在执行故障挂起/断连的请求数（供 drain 接口等待）
        self.inflight = 0

    # ---- CronJob ------------------------------------------------------ #
    def seed(self, namespace: str, name: str, suspend: bool, schedule: str = "*/5 * * * *") -> None:
        self.objects[(namespace, name)] = CronJobObject(
            namespace=namespace, name=name, suspend=suspend, schedule=schedule
        )

    def get(self, namespace: str, name: str) -> CronJobObject | None:
        return self.objects.get((namespace, name))

    # ---- Job ---------------------------------------------------------- #
    def seed_job(self, body: dict[str, Any], namespace: str | None = None) -> dict[str, Any]:
        ns = namespace or body.get("namespace") or body.get("metadata", {}).get("namespace")
        if not ns:
            raise ValueError("seed_job 需要 namespace")
        job = normalize_job(body, ns)
        key = (job["metadata"]["namespace"], job["metadata"]["name"])
        with self.lock:
            self.jobs[key] = job
        return job

    def create_job(self, namespace: str, body: dict[str, Any]) -> dict[str, Any]:
        return self.seed_job(body, namespace)

    def get_job(self, namespace: str, name: str) -> dict[str, Any] | None:
        return self.jobs.get((namespace, name))

    def delete_job(self, namespace: str, name: str) -> dict[str, Any] | None:
        with self.lock:
            return self.jobs.pop((namespace, name), None)

    # ---- Pod ---------------------------------------------------------- #
    def seed_pod(self, body: dict[str, Any], namespace: str | None = None) -> dict[str, Any]:
        ns = namespace or body.get("namespace") or body.get("metadata", {}).get("namespace")
        if not ns:
            raise ValueError("seed_pod 需要 namespace")
        # 便利：种子只给了所属 Job 名时，自动从已种子 Job 补齐 controller-uid
        meta = body.get("metadata") or {}
        labels = meta.get("labels") or {}
        job_name = body.get("job") or labels.get("job-name") or (
            labels.get("batch.kubernetes.io/job-name")
        )
        if not body.get("job_uid") and job_name:
            with self.lock:
                existing = self.jobs.get((ns, job_name))
            if existing is not None:
                body = {**body, "job_uid": existing["metadata"]["uid"]}
        pod = normalize_pod(body, ns)
        key = (pod["metadata"]["namespace"], pod["metadata"]["name"])
        with self.lock:
            self.pods[key] = pod
        return pod

    def create_pod(self, namespace: str, body: dict[str, Any]) -> dict[str, Any]:
        return self.seed_pod(body, namespace)

    def list_pods(
        self, namespace: str, label_selector: str | None = None
    ) -> list[dict[str, Any]]:
        pods = [p for (ns, _), p in self.pods.items() if ns == namespace]
        if label_selector:
            selectors = _parse_label_selector(label_selector)
            pods = [p for p in pods if _matches_labels(p, selectors)]
        return pods

    # ---- 故障注入 ------------------------------------------------------ #
    def match_fault(self, method: str, namespace: str, name: str | None,
                    path: str | None = None) -> FaultRule | None:
        for rule in self.faults:
            if rule.method.upper() != method.upper():
                continue
            if rule.namespace and rule.namespace != namespace:
                continue
            if rule.path and path is not None and rule.path != path:
                continue
            # 规则给了 name 时，只匹配同名对象；Pod 列表等无名称请求不匹配具名规则
            if rule.name and rule.name != name:
                continue
            if rule.times == 0:
                continue
            return rule
        return None

    def consume(self, rule: FaultRule) -> None:
        if rule.times > 0:
            rule.times -= 1
        self.faults = [r for r in self.faults if r.times != 0]

    def log(self, method: str, path: str, applied: bool, fault: str | None,
            body: dict[str, Any] | None = None) -> None:
        self.audit.append(
            AuditEntry(
                ts=time.time(), method=method, path=path, applied=applied,
                fault=fault, body=body,
            )
        )

    def reset(self) -> None:
        self.objects.clear()
        self.jobs.clear()
        self.pods.clear()
        self.faults.clear()
        self.audit.clear()


def _parse_label_selector(selector: str) -> list[tuple[str, str]]:
    """仅实现 labelSelector 的 key=value 形式（逗号分隔，AND 语义）。"""
    pairs: list[tuple[str, str]] = []
    for part in selector.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" in part:
            key, value = part.split("=", 1)
            pairs.append((key.strip(), value.strip()))
        elif "!=" in part:
            key, value = part.split("!=", 1)
            pairs.append((key.strip(), f"!={value.strip()}"))
    return pairs


def _matches_labels(pod: dict[str, Any], selectors: list[tuple[str, str]]) -> bool:
    labels = pod.get("metadata", {}).get("labels", {})
    for key, value in selectors:
        if value.startswith("!="):
            if str(labels.get(key, "")) == value[2:]:
                return False
        elif str(labels.get(key, "")) != value:
            return False
    return True


def parse_header_fault(header_value: str | None) -> FaultRule | None:
    """解析 X-Fake-K8s-Fault 请求头，如 {"action":"delay","delay":30}。"""
    if not header_value:
        return None
    try:
        data = json.loads(header_value)
    except json.JSONDecodeError:
        return None
    return FaultRule(**data)
