"""失败 Job 归档清理。

业务约束（与需求逐条对应）
--------------------------
1. 首次归档只接受**由 CronJob 控制**且已进入 **Failed 终态**的 Job；
   提交凭 ``namespace`` + ``job_name`` + ``uid``，以 UID 识别同一次运行。
2. 报告记录 Job 的失败条件与**直属 Pod** 的容器退出状态。
3. 采集不完整（任一读取失败）或报告落盘失败时，**保留 Job、不发起删除**。
4. **完整报告先落盘，再发起删除**；因此即使删除响应没回来，报告也能按 UID 查到。
5. 删除响应超时 / 服务重启后重提同一请求，**沿用已保存的报告**，不重新采集。
6. 只有“报告已保存 + 确认原 UID 已从集群消失”才返回清理完成；
   期间出现的**同名新 Job（不同 UID）必须保留**，绝不对其发起删除。

状态机：
    REPORT_PENDING -> REPORT_SAVED -> DELETE_PENDING -> COMPLETED
         \\-> REPORT_FAILED（可重试，Job 保留）
    DELETE_PENDING --超时--> DELETE_PENDING（可重试，报告仍可查）
    DELETE_PENDING --重提时原 UID 已消失--> COMPLETED
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any

from .db import Database
from .k8s_client import K8sClient, K8sPermanentError, K8sRetryableError
from .schemas import (
    ArchiveCleanupResponse,
    ArchivedReport,
    ContainerExitStatusView,
    JobConditionView,
    PodExitStatusView,
)


class ArchiveConflict(Exception):
    """同一 UID 已归档，但命名空间或 Job 名不一致。"""


class ArchiveNotFound(Exception):
    """没有该 UID 的归档记录。"""


class ArchiveJobNotFound(Exception):
    """集群中找不到该 Job，且没有可沿用的报告。"""


class ArchiveRetryLater(Exception):
    """暂时无法读取集群状态（超时/5xx），未创建记录，稍后重提即可。"""


class ArchiveRejected(Exception):
    """Job 不满足归档条件（非 CronJob 控制、非 Failed 终态、UID 不匹配等）。"""


_CONTROLLER_UID_LABEL = "batch.kubernetes.io/controller-uid"
_LEGACY_CONTROLLER_UID_LABEL = "controller-uid"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class ArchiveService:
    def __init__(self, db: Database, k8s: K8sClient) -> None:
        self.db = db
        self.k8s = k8s

    # ------------------------------------------------------------------ #
    # 对外入口
    # ------------------------------------------------------------------ #
    def archive_cleanup(self, namespace: str, job_name: str, uid: str) -> ArchiveCleanupResponse:
        with self.db.lock:
            row = self._row(uid)
            if row is None:
                row = self._validate_and_create(namespace, job_name, uid)

            if row["namespace"] != namespace or row["job_name"] != job_name:
                # 同一 UID 已归档为别的对象：冲突，绝不能覆盖既有报告
                raise ArchiveConflict(
                    f"UID {uid} 已归档为 {row['namespace']}/{row['job_name']}，"
                    f"与本次提交 {namespace}/{job_name} 不一致"
                )
            if row["state"] == "COMPLETED":
                return self._response(row)  # 幂等：已完成的重复提交直接回显

            # 报告未保存 -> 采集并落盘；已保存 -> 一律沿用，不重新采集
            if row["report_json"] is None:
                return self._collect_report(row)
            return self._ensure_deleted(row)

    # ------------------------------------------------------------------ #
    # 首次受理：校验 Job 是否满足归档条件
    # ------------------------------------------------------------------ #
    def _validate_and_create(self, namespace: str, job_name: str, uid: str):
        try:
            job = self.k8s.get_job(namespace, job_name)
        except K8sPermanentError as exc:
            raise ArchiveJobNotFound(
                f"集群中不存在 Job {namespace}/{job_name}：{exc}"
            ) from exc
        except K8sRetryableError as exc:
            # 读不到就什么都不做：不建记录、不采集半份报告
            raise ArchiveRetryLater(
                f"暂时无法读取 Job，请稍后重试：{exc}"
            ) from exc

        job_uid = str(job.get("metadata", {}).get("uid", ""))
        if job_uid != uid:
            # 提交的 UID 与当前同名 Job 不一致：可能是失败运行已被替换成新 Job，
            # 绝不能删掉这个“同名新 Job”。
            raise ArchiveRejected(
                f"UID 不匹配：提交 {uid}，当前 {namespace}/{job_name} 的 UID 为 {job_uid}；"
                "同名对象可能是另一次运行，已保留"
            )
        self._ensure_failed_and_cronjob_controlled(job, namespace, job_name)

        now = time.time()
        self.db.conn.execute(
            "INSERT INTO archive_cleanups(uid, namespace, job_name, state, message, "
            "retryable, report_json, created_at, updated_at) "
            "VALUES(?,?,?, 'REPORT_PENDING', '已受理，准备采集失败报告', 1, NULL, ?, ?)",
            (uid, namespace, job_name, now, now),
        )
        self.db.conn.commit()
        return self._row(uid)

    def _ensure_failed_and_cronjob_controlled(
        self, job: dict[str, Any], namespace: str, job_name: str
    ) -> None:
        owners = job.get("metadata", {}).get("ownerReferences") or []
        controlled = any(
            o.get("kind") == "CronJob" and o.get("controller") is not False for o in owners
        )
        if not controlled:
            raise ArchiveRejected(
                f"Job {namespace}/{job_name} 不受 CronJob 控制，拒绝归档"
            )

        conditions = job.get("status", {}).get("conditions") or []
        failed = any(
            str(c.get("type")) == "Failed" and str(c.get("status")).lower() == "true"
            for c in conditions
        )
        if not failed:
            raise ArchiveRejected(
                f"Job {namespace}/{job_name} 尚未进入 Failed 终态，拒绝归档"
            )

    # ------------------------------------------------------------------ #
    # 采集报告并落盘（落盘成功后才允许删除）
    # ------------------------------------------------------------------ #
    def _collect_report(self, row: Any) -> ArchiveCleanupResponse:
        namespace = row["namespace"]
        job_name = row["job_name"]
        uid = row["uid"]

        try:
            job = self.k8s.get_job(namespace, job_name)
        except K8sPermanentError as exc:
            return self._mark_report_failed(row, f"采集失败，Job 已不存在：{exc}")
        except K8sRetryableError as exc:
            return self._mark_report_failed(row, f"采集失败，读取 Job 出错：{exc}")

        job_uid = str(job.get("metadata", {}).get("uid", ""))
        if job_uid != uid:
            # 原 UID 已消失、同名新 Job 出现：保留新 Job，也不生成错误归属的报告
            return self._mark_report_failed(
                row,
                f"原 UID {uid} 已消失，当前同名 Job 属于另一次运行（UID {job_uid}），已保留",
            )

        # 直属 Pod：优先按 controller-uid 标签筛选，再按 ownerReference 复核
        pods: list[dict[str, Any]] = []
        selectors = [
            f"{_CONTROLLER_UID_LABEL}={uid}",
            f"{_LEGACY_CONTROLLER_UID_LABEL}={uid}",
        ]
        seen: set[str] = set()
        try:
            for selector in selectors:
                for pod in self.k8s.list_pods(namespace, selector):
                    pod_name = str(pod.get("metadata", {}).get("name"))
                    if pod_name in seen:
                        continue
                    if not self._is_direct_pod(pod, uid):
                        continue
                    # 补全详情：列表项可能缺少 containerStatuses
                    try:
                        pod = self.k8s.get_pod(namespace, pod_name)
                    except K8sPermanentError:
                        # Pod 在采集期间被清理：跳过，视为已不存在
                        continue
                    seen.add(pod_name)
                    pods.append(pod)
            # 兜底：标签不可用时，按 ownerReferences 全量筛选直属 Pod
            if not seen:
                for pod in self.k8s.list_pods(namespace, ""):
                    pod_name = str(pod.get("metadata", {}).get("name"))
                    if self._is_direct_pod(pod, uid):
                        try:
                            pod = self.k8s.get_pod(namespace, pod_name)
                        except K8sPermanentError:
                            continue
                        seen.add(pod_name)
                        pods.append(pod)
        except K8sRetryableError as exc:
            return self._mark_report_failed(row, f"采集失败，读取 Pod 出错：{exc}")

        report = self._build_report(namespace, job_name, uid, job, pods)

        # 完整报告先落盘；落盘失败也不删除 Job
        try:
            self.db.conn.execute(
                "UPDATE archive_cleanups SET state='REPORT_SAVED', retryable=1, "
                "message='报告已保存，准备删除原 Job', report_json=?, updated_at=? "
                "WHERE uid=?",
                (json.dumps(report.model_dump(), ensure_ascii=False), time.time(), uid),
            )
            self.db.conn.commit()
        except Exception as exc:  # noqa: BLE001 - 落盘失败必须保留 Job
            self.db.conn.rollback()
            return self._mark_report_failed(row, f"报告保存失败，Job 保留：{exc}")

        return self._ensure_deleted(self._row(uid))

    def _is_direct_pod(self, pod: dict[str, Any], job_uid: str) -> bool:
        meta = pod.get("metadata", {})
        owners = meta.get("ownerReferences") or []
        for owner in owners:
            if (
                owner.get("kind") == "Job"
                and owner.get("controller") is not False
                and str(owner.get("uid", "")) == job_uid
            ):
                return True
        labels = meta.get("labels") or {}
        return job_uid in (
            labels.get(_CONTROLLER_UID_LABEL),
            labels.get(_LEGACY_CONTROLLER_UID_LABEL),
        )

    def _build_report(
        self,
        namespace: str,
        job_name: str,
        uid: str,
        job: dict[str, Any],
        pods: list[dict[str, Any]],
    ) -> ArchivedReport:
        conditions = [
            JobConditionView(
                type=str(c.get("type", "")),
                status=str(c.get("status", "")),
                reason=c.get("reason"),
                message=c.get("message"),
                last_transition_time=c.get("lastTransitionTime"),
            )
            for c in (job.get("status", {}).get("conditions") or [])
        ]

        pod_views: list[PodExitStatusView] = []
        for pod in pods:
            meta = pod.get("metadata", {})
            status = pod.get("status", {})
            containers = list(status.get("containerStatuses") or [])
            containers += list(status.get("initContainerStatuses") or [])
            exits: list[ContainerExitStatusView] = []
            for cs in containers:
                terminated = (cs.get("state") or {}).get("terminated") or {}
                exits.append(
                    ContainerExitStatusView(
                        container=str(cs.get("name", "")),
                        exit_code=terminated.get("exitCode"),
                        signal=terminated.get("signal"),
                        reason=terminated.get("reason"),
                        message=terminated.get("message"),
                        started_at=terminated.get("startedAt"),
                        finished_at=terminated.get("finishedAt"),
                    )
                )
            pod_views.append(
                PodExitStatusView(
                    pod=str(meta.get("name", "")),
                    pod_uid=str(meta.get("uid", "")),
                    phase=status.get("phase"),
                    node=(pod.get("spec") or {}).get("nodeName"),
                    containers=exits,
                )
            )

        return ArchivedReport(
            namespace=namespace,
            job_name=job_name,
            uid=uid,
            job_conditions=conditions,
            pods=pod_views,
            captured_at=_utc_now(),
        )

    def _mark_report_failed(self, row: Any, message: str) -> ArchiveCleanupResponse:
        self.db.conn.execute(
            "UPDATE archive_cleanups SET state='REPORT_FAILED', retryable=1, "
            "message=?, updated_at=? WHERE uid=?",
            (message, time.time(), row["uid"]),
        )
        self.db.conn.commit()
        return self._response(self._row(row["uid"]), deleted=False)

    # ------------------------------------------------------------------ #
    # 删除阶段：只删原 UID；确认 UID 消失后才算完成
    # ------------------------------------------------------------------ #
    def _ensure_deleted(self, row: Any) -> ArchiveCleanupResponse:
        namespace = row["namespace"]
        job_name = row["job_name"]
        uid = row["uid"]
        conn = self.db.conn

        if row["state"] != "DELETE_PENDING":
            conn.execute(
                "UPDATE archive_cleanups SET state='DELETE_PENDING', retryable=1, "
                "message='报告已保存，准备删除原 Job', updated_at=? WHERE uid=?",
                (time.time(), uid),
            )
            conn.commit()
            row = self._row(uid)

        # 1) 删除前先按名字对账：原 UID 可能已在超时的上一次请求中消失
        state = self._current_job_state(namespace, job_name)
        if state == "unreadable":
            conn.execute(
                "UPDATE archive_cleanups SET state='DELETE_PENDING', retryable=1, message=?, "
                "updated_at=? WHERE uid=?",
                ("删除前对账失败，待重试；报告已保存可查", time.time(), uid),
            )
            conn.commit()
            return self._response(self._row(uid), deleted=False)
        if state is None:
            return self._complete(row, "原 Job 已从集群消失，清理完成")
        current_uid = state
        if current_uid != uid:
            # 同名新 Job（不同 UID）：绝不能删，直接视为原 Job 已清理
            return self._complete(
                row,
                f"原 UID {uid} 已消失，同名新 Job（UID {current_uid}）已保留，清理完成",
            )

        # 2) 原 UID 仍在：发起删除
        conn.execute(
            "UPDATE archive_cleanups SET delete_attempted_at=?, updated_at=? WHERE uid=?",
            (time.time(), time.time(), uid),
        )
        conn.commit()
        try:
            self.k8s.delete_job(namespace, job_name)
        except K8sPermanentError:
            # 404：删除期间已被清理，进入确认流程
            pass
        except K8sRetryableError as exc:
            # 删除可能已生效；保持 DELETE_PENDING，报告仍可查，重提时先对账
            conn.execute(
                "UPDATE archive_cleanups SET state='DELETE_PENDING', retryable=1, message=?, "
                "updated_at=? WHERE uid=?",
                (
                    f"删除请求已发出但响应超时/失败，待重试对账：{exc}",
                    time.time(),
                    uid,
                ),
            )
            conn.commit()
            return self._response(self._row(uid), deleted=False)

        # 3) 删除后确认原 UID 已消失才返回完成
        confirm = self._current_job_state(namespace, job_name)
        if confirm == "unreadable":
            conn.execute(
                "UPDATE archive_cleanups SET state='DELETE_PENDING', retryable=1, message=?, "
                "updated_at=? WHERE uid=?",
                ("删除已下发，但确认原 UID 消失失败，待重试", time.time(), uid),
            )
            conn.commit()
            return self._response(self._row(uid), deleted=False)
        if confirm == uid:
            conn.execute(
                "UPDATE archive_cleanups SET state='DELETE_PENDING', retryable=1, message=?, "
                "updated_at=? WHERE uid=?",
                ("删除已下发但原 Job 仍存在，待重试", time.time(), uid),
            )
            conn.commit()
            return self._response(self._row(uid), deleted=False)
        if confirm is not None and confirm != uid:
            return self._complete(
                row,
                f"原 UID {uid} 已消失，同名新 Job（UID {confirm}）已保留，清理完成",
            )
        return self._complete(row, "已确认原 Job 消失，清理完成")

    def _current_job_state(self, namespace: str, job_name: str) -> str | None:
        """返回当前同名 Job 的 UID；不存在返回 None；读取失败返回 'unreadable'。"""
        try:
            job = self.k8s.get_job(namespace, job_name)
        except K8sPermanentError:
            return None
        except K8sRetryableError:
            return "unreadable"
        return str(job.get("metadata", {}).get("uid", ""))

    def _complete(self, row: Any, message: str) -> ArchiveCleanupResponse:
        self.db.conn.execute(
            "UPDATE archive_cleanups SET state='COMPLETED', retryable=0, message=?, "
            "completed_at=? WHERE uid=?",
            (message, time.time(), row["uid"]),
        )
        self.db.conn.commit()
        return self._response(self._row(row["uid"]), deleted=True)

    # ------------------------------------------------------------------ #
    # 查询与响应
    # ------------------------------------------------------------------ #
    def get_archive(self, uid: str) -> ArchiveCleanupResponse:
        with self.db.lock:
            row = self._row(uid)
            if row is None:
                raise ArchiveNotFound(uid)
            return self._response(row)

    def list_archives(self) -> list[ArchiveCleanupResponse]:
        with self.db.lock:
            rows = self.db.conn.execute(
                "SELECT * FROM archive_cleanups ORDER BY created_at"
            ).fetchall()
            return [self._response(r) for r in rows]

    def _response(
        self, row: Any, deleted: bool | None = None
    ) -> ArchiveCleanupResponse:
        report = (
            ArchivedReport.model_validate(json.loads(row["report_json"]))
            if row["report_json"]
            else None
        )
        completed = row["state"] == "COMPLETED"
        return ArchiveCleanupResponse(
            namespace=row["namespace"],
            job_name=row["job_name"],
            uid=row["uid"],
            state=row["state"],
            retryable=False if completed else bool(row["retryable"]),
            message=row["message"],
            report_saved=report is not None,
            deleted=completed if deleted is None else deleted,
            report=report,
        )

    def _row(self, uid: str):
        return self.db.conn.execute(
            "SELECT * FROM archive_cleanups WHERE uid=?", (uid,)
        ).fetchone()
