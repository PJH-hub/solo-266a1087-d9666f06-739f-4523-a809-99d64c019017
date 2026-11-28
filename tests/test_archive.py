"""失败 Job 归档清理的端到端用例。

覆盖：首次归档条件校验、报告内容、采集失败保留 Job、先落盘后删除、
删除响应超时/重启后沿用报告、确认 UID 消失才完成、同名新 Job 必须保留。
"""
from __future__ import annotations

import pytest

from app.archive import (
    ArchiveConflict,
    ArchiveJobNotFound,
    ArchiveNotFound,
    ArchiveRejected,
    ArchiveRetryLater,
)
from tests.conftest import NS

UID = "uid-failed-run-1"
JOB = "failed-job"
CRONJOB = "nightly-backup"


def seed_run(
    fake_server,
    uid: str = UID,
    *,
    name: str = JOB,
    failed: bool = True,
    controlled: bool = True,
    pod: bool = True,
    exit_code: int = 137,
    replace: bool = True,
) -> dict:
    """播种一个失败的 Job（可带直属 Pod），返回替身中的 Job 对象。"""
    if replace:
        job = {"namespace": NS, "name": name, "uid": uid, "failed": failed}
        if controlled:
            job["cronjob"] = CRONJOB
        else:
            job["ownerReferences"] = []
        pods = []
        if pod:
            pods.append({
                "namespace": NS, "name": f"{name}-abcde", "job": name,
                "job_uid": uid, "exit_code": exit_code, "container": "main",
            })
        fake_server.seed_all(jobs=[job], pods=pods)
    else:
        # 不清空已有对象，追加/替换单个 Job（模拟“原 UID 消失后出现同名新 Job”）
        fake_server.admin("POST", "/__admin__/seed", {
            "jobs": [{"namespace": NS, "name": name, "uid": uid, "failed": True,
                      "cronjob": CRONJOB}],
            "pods": [{"namespace": NS, "name": f"{name}-new", "job": name,
                      "job_uid": uid, "exit_code": 1}] if pod else [],
        })
    return fake_server.job_state(NS, name)


def test_archive_saves_report_then_deletes(archive, fake_server):
    seed_run(fake_server)

    resp = archive.archive_cleanup(NS, JOB, UID)
    assert resp.state == "COMPLETED"
    assert resp.deleted is True
    assert resp.report_saved is True
    assert fake_server.job_state(NS, JOB) is None  # 原 Job 已删除

    report = resp.report
    assert report is not None
    assert report.uid == UID
    assert [c.type for c in report.job_conditions] == ["Failed"]
    assert report.job_conditions[0].status == "True"
    assert len(report.pods) == 1
    assert report.pods[0].pod == f"{JOB}-abcde"
    assert report.pods[0].containers[0].exit_code == 137

    # 按 UID 查询：即使删除已完成，报告依旧可查
    looked_up = archive.get_archive(UID)
    assert looked_up.state == "COMPLETED"
    assert looked_up.report is not None
    assert looked_up.report.job_conditions[0].type == "Failed"


def test_only_failed_job_controlled_by_cronjob_can_be_archived(archive, fake_server):
    seed_run(fake_server, failed=False)
    with pytest.raises(ArchiveRejected):
        archive.archive_cleanup(NS, JOB, UID)
    # 拒绝时不得删除
    assert fake_server.job_state(NS, JOB) is not None
    # 也没有留下半份记录
    with pytest.raises(ArchiveNotFound):
        archive.get_archive(UID)

    seed_run(fake_server, controlled=False)  # 非 CronJob 控制
    with pytest.raises(ArchiveRejected):
        archive.archive_cleanup(NS, JOB, UID)
    assert fake_server.job_state(NS, JOB) is not None


def test_uid_mismatch_is_rejected_and_new_job_preserved(archive, fake_server):
    # 提交的 UID 指向已消失的旧运行，同名位置上是另一次运行
    seed_run(fake_server, uid="uid-new-run")
    with pytest.raises(ArchiveRejected):
        archive.archive_cleanup(NS, JOB, UID)
    assert fake_server.job_state(NS, JOB)["metadata"]["uid"] == "uid-new-run"


def test_missing_job_is_404_without_report(archive, fake_server):
    fake_server.seed_all()
    with pytest.raises(ArchiveJobNotFound):
        archive.archive_cleanup(NS, "ghost-job", "uid-ghost")


def test_incomplete_collection_keeps_job_and_no_deletion(archive, fake_server):
    seed_run(fake_server)
    # Pod 列表读取失败：采集不完整 -> 报错、Job 保留、不得发起删除
    fake_server.add_fault({
        "method": "GET", "path": f"/api/v1/namespaces/{NS}/pods",
        "action": "error", "times": 1,
    })

    resp = archive.archive_cleanup(NS, JOB, UID)
    assert resp.state == "REPORT_FAILED"
    assert resp.retryable is True
    assert resp.report_saved is False
    assert resp.deleted is False
    assert fake_server.job_state(NS, JOB) is not None
    deletes = [r for r in fake_server.requests() if r["method"] == "DELETE"]
    assert deletes == []

    # 故障消除后重提：补采完整报告并继续删除
    again = archive.archive_cleanup(NS, JOB, UID)
    assert again.state == "COMPLETED"
    assert fake_server.job_state(NS, JOB) is None


def test_delete_timeout_reports_still_queryable_and_retry_reuses_report(
    archive_factory, fake_server
):
    seed_run(fake_server)
    fake_server.add_fault({
        "method": "DELETE", "path": f"/apis/batch/v1/namespaces/{NS}/jobs/{JOB}",
        "action": "delay", "delay": 1.0, "times": 1,
    })

    svc1 = archive_factory()
    resp = svc1.archive_cleanup(NS, JOB, UID)
    # 删除已在替身生效但响应超时：不能返回完成
    assert resp.state == "DELETE_PENDING"
    assert resp.retryable is True
    assert resp.deleted is False
    # 报告在删除响应前就已落盘，可按 UID 查到
    assert resp.report_saved is True
    assert svc1.get_archive(UID).report is not None
    assert fake_server.job_state(NS, JOB) is None  # 替身侧删除其实已生效

    # 服务重启后重提同一请求：沿用已有报告（不再采集），对账发现 UID 已消失 -> 完成
    svc2 = archive_factory()
    again = svc2.archive_cleanup(NS, JOB, UID)
    assert again.state == "COMPLETED"
    assert again.deleted is True
    assert again.report_saved is True
    assert again.report is not None and again.report.uid == UID
    # 删除可能已生效，重提不应再发起 DELETE
    deletes = [r for r in fake_server.requests() if r["method"] == "DELETE"]
    assert len(deletes) == 1
    # 重提复用报告：不再采集 Pod 列表（首次采集按两种标签各查一次）
    pod_lists = [r for r in fake_server.requests()
                 if r["method"] == "GET" and r["path"].endswith("/pods")]
    assert len(pod_lists) == 2
    assert again.report.job_conditions[0].type == "Failed"


def test_new_same_name_job_after_delete_is_preserved(archive, fake_server):
    seed_run(fake_server, uid=UID)
    # 先完成归档
    first = archive.archive_cleanup(NS, JOB, UID)
    assert first.state == "COMPLETED"

    # 原 UID 消失后，同名位置出现新一次运行（不同 UID）
    new_uid = "uid-new-run-2"
    fake_server.admin("POST", "/__admin__/seed", {
        "jobs": [{"namespace": NS, "name": JOB, "uid": new_uid, "failed": True,
                  "cronjob": CRONJOB}],
    })
    # 重提旧请求：旧记录已完成，直接回显，绝不能碰新 Job
    again = archive.archive_cleanup(NS, JOB, UID)
    assert again.state == "COMPLETED"
    assert again.uid == UID
    assert fake_server.job_state(NS, JOB)["metadata"]["uid"] == new_uid

    # 对新的 UID 发起归档，才允许删除新 Job
    fresh = archive.archive_cleanup(NS, JOB, new_uid)
    assert fresh.state == "COMPLETED"
    assert fake_server.job_state(NS, JOB) is None


def test_delete_pending_with_same_name_new_job_marks_original_gone(archive_factory, fake_server):
    seed_run(fake_server)
    fake_server.add_fault({
        "method": "DELETE", "path": f"/apis/batch/v1/namespaces/{NS}/jobs/{JOB}",
        "action": "delay", "delay": 1.0, "times": 1,
    })
    svc1 = archive_factory()
    resp = svc1.archive_cleanup(NS, JOB, UID)
    assert resp.state == "DELETE_PENDING"

    # 删除已生效后，新的同名 Job 出现；服务重启后重提旧 UID
    fake_server.admin("POST", "/__admin__/seed", {
        "jobs": [{"namespace": NS, "name": JOB, "uid": "uid-new-run-3",
                  "failed": True, "cronjob": CRONJOB}],
    })
    svc2 = archive_factory()
    again = svc2.archive_cleanup(NS, JOB, UID)
    assert again.state == "COMPLETED"
    assert again.uid == UID
    assert "新 Job" in again.message
    # 同名新 Job 必须保留
    assert fake_server.job_state(NS, JOB)["metadata"]["uid"] == "uid-new-run-3"


def test_report_save_failure_keeps_job(archive, fake_server):
    seed_run(fake_server)
    conn = archive.db.conn
    # 用数据库触发器模拟“报告落盘失败”（例如磁盘写满）
    conn.execute(
        "CREATE TRIGGER fail_report_save BEFORE UPDATE OF state ON archive_cleanups "
        "WHEN NEW.state = 'REPORT_SAVED' "
        "BEGIN SELECT RAISE(ABORT, 'disk full'); END"
    )
    conn.commit()

    resp = archive.archive_cleanup(NS, JOB, UID)
    assert resp.state == "REPORT_FAILED"
    assert resp.report_saved is False
    assert resp.deleted is False
    assert fake_server.job_state(NS, JOB) is not None  # Job 保留
    assert [r for r in fake_server.requests() if r["method"] == "DELETE"] == []

    # 保存能力恢复后重提：补存完整报告并继续删除
    conn.execute("DROP TRIGGER fail_report_save")
    conn.commit()
    again = archive.archive_cleanup(NS, JOB, UID)
    assert again.state == "COMPLETED"
    assert again.report_saved is True
    assert fake_server.job_state(NS, JOB) is None


def test_job_uid_changes_during_collection_new_job_preserved(archive, fake_server):
    seed_run(fake_server)
    # 受理校验通过后，原 Job 在校验与采集之间消失，同名新 Job 出现
    original = fake_server.job_state(NS, JOB)

    class SwapAfterValidation:
        """第一次 GET 返回原 Job；之后返回同名新 Job（不同 UID）。"""

        def __init__(self, inner, fake_server):
            self.inner = inner
            self.fake_server = fake_server
            self.calls = 0

        def __getattr__(self, item):
            return getattr(self.inner, item)

        def get_job(self, namespace, name):
            self.calls += 1
            if self.calls == 1:
                return original
            self.fake_server.admin("POST", "/__admin__/seed", {
                "jobs": [{"namespace": NS, "name": JOB, "uid": "uid-replacement",
                          "failed": True, "cronjob": CRONJOB}],
            })
            return {"metadata": {"name": JOB, "uid": "uid-replacement"}}

    archive.k8s = SwapAfterValidation(archive.k8s, fake_server)
    resp = archive.archive_cleanup(NS, JOB, UID)
    assert resp.state == "REPORT_FAILED"
    assert resp.report_saved is False
    assert resp.deleted is False
    assert fake_server.job_state(NS, JOB)["metadata"]["uid"] == "uid-replacement"
    assert [r for r in fake_server.requests() if r["method"] == "DELETE"] == []


def test_unreadable_job_at_first_submission_creates_nothing(archive, fake_server):
    seed_run(fake_server)
    # 首次受理时读不到 Job：返回可稍后重试，且不建记录、不下发删除
    fake_server.add_fault({
        "method": "GET", "path": f"/apis/batch/v1/namespaces/{NS}/jobs/{JOB}",
        "action": "error", "times": 1,
    })
    with pytest.raises(ArchiveRetryLater):
        archive.archive_cleanup(NS, JOB, UID)
    with pytest.raises(ArchiveNotFound):
        archive.get_archive(UID)

    # 稍后重提即可正常归档
    resp = archive.archive_cleanup(NS, JOB, UID)
    assert resp.state == "COMPLETED"


def test_repeated_submission_with_different_name_conflicts(archive, fake_server):
    seed_run(fake_server, uid=UID)
    archive.archive_cleanup(NS, JOB, UID)
    # 用同一 UID 但不同 Job 名：冲突，不能覆盖既有归档（即使记录已完成）
    with pytest.raises(ArchiveConflict):
        archive.archive_cleanup(NS, "other-job", UID)
