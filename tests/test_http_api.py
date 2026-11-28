"""HTTP 接口层测试：校验状态码、响应结构与待重试任务标注。"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app import main as web
from tests.conftest import NS


@pytest.fixture
def client(service, monkeypatch) -> TestClient:
    monkeypatch.setattr(web, "service", service)
    monkeypatch.setattr(web, "db", service.db)
    monkeypatch.setattr(web, "k8s", service.k8s)
    return TestClient(web.app)


def test_start_and_end_http(client, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    r = client.post("/orders/start", json={
        "order_id": "WO-100",
        "namespace": NS,
        "cron_jobs": ["backup-job"],
    })
    assert r.status_code == 200
    body = r.json()
    assert body["order_id"] == "WO-100"
    assert body["phase"] == "ACTIVE"
    assert body["items"][0]["state"] == "SUSPENDED"
    assert body["retryable_jobs"] == []

    r = client.get(f"/orders/{'WO-100'}")
    assert r.status_code == 200
    assert r.json()["phase"] == "ACTIVE"

    r = client.post("/orders/end", json={"order_id": "WO-100"})
    assert r.status_code == 200
    assert r.json()["phase"] == "COMPLETED"


def test_http_timeout_response_flags_retryable(client, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "delay", "delay": 1.0, "times": 1,
    })

    r = client.post("/orders/start", json={
        "order_id": "WO-101",
        "namespace": NS,
        "cron_jobs": ["backup-job"],
    })
    assert r.status_code == 200  # 业务可处理失败不以 5xx 表达
    body = r.json()
    assert body["retryable_jobs"] == ["backup-job"]
    assert body["items"][0]["state"] == "SUSPENDING"
    assert body["items"][0]["retryable"] is True

    # 原单号重试即成功
    r = client.post("/orders/start", json={
        "order_id": "WO-101",
        "namespace": NS,
        "cron_jobs": ["backup-job"],
    })
    assert r.json()["items"][0]["state"] == "SUSPENDED"


def test_http_404_and_conflict(client, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    r = client.post("/orders/end", json={"order_id": "UNKNOWN"})
    assert r.status_code == 404

    client.post("/orders/start", json={
        "order_id": "WO-1", "namespace": NS, "cron_jobs": ["backup-job"],
    })
    r = client.post("/orders/start", json={
        "order_id": "WO-1", "namespace": NS, "cron_jobs": ["other-job"],
    })
    assert r.status_code == 409


def test_http_validation_error_on_empty_list(client):
    r = client.post("/orders/start", json={
        "order_id": "WO-2", "namespace": NS, "cron_jobs": [],
    })
    assert r.status_code == 422


# ---------------------------------------------------------------------- #
# 归档清理 HTTP 层
# ---------------------------------------------------------------------- #
ARCHIVE_UID = "uid-http-1"
ARCHIVE_JOB = "failed-job"


@pytest.fixture
def archive_client(archive, monkeypatch) -> TestClient:
    from app import main as web

    monkeypatch.setattr(web, "archives", archive)
    monkeypatch.setattr(web, "db", archive.db)
    monkeypatch.setattr(web, "k8s", archive.k8s)
    return TestClient(web.app)


def _seed_failed(fake_server, uid=ARCHIVE_UID):
    fake_server.seed_all(
        jobs=[{
            "namespace": NS, "name": ARCHIVE_JOB, "uid": uid,
            "cronjob": "nightly-backup", "failed": True,
        }],
        pods=[{
            "namespace": NS, "name": f"{ARCHIVE_JOB}-abcde", "job": ARCHIVE_JOB,
            "job_uid": uid, "exit_code": 137,
        }],
    )


def test_archive_http_success_and_lookup_by_uid(archive_client, fake_server):
    _seed_failed(fake_server)
    r = archive_client.post("/archives", json={
        "namespace": NS, "job_name": ARCHIVE_JOB, "uid": ARCHIVE_UID,
    })
    assert r.status_code == 200
    body = r.json()
    assert body["state"] == "COMPLETED"
    assert body["report_saved"] is True
    assert body["deleted"] is True
    assert body["report"]["uid"] == ARCHIVE_UID
    assert body["report"]["pods"][0]["containers"][0]["exit_code"] == 137

    r = archive_client.get(f"/archives/{ARCHIVE_UID}")
    assert r.status_code == 200
    assert r.json()["report"]["job_conditions"][0]["type"] == "Failed"

    r = archive_client.get("/archives")
    assert r.status_code == 200
    assert [a["uid"] for a in r.json()] == [ARCHIVE_UID]


def test_archive_http_accepts_name_alias(archive_client, fake_server):
    _seed_failed(fake_server)
    r = archive_client.post("/archives", json={
        "namespace": NS, "name": ARCHIVE_JOB, "uid": ARCHIVE_UID,
    })
    assert r.status_code == 200
    assert r.json()["job_name"] == ARCHIVE_JOB


def test_archive_http_rejections(archive_client, fake_server):
    fake_server.seed_all(
        jobs=[{"namespace": NS, "name": "succeeded-job", "cronjob": "nightly-backup",
               "succeeded": True}],
    )
    r = archive_client.post("/archives", json={
        "namespace": NS, "job_name": "succeeded-job", "uid": ARCHIVE_UID,
    })
    assert r.status_code == 409  # 非 Failed 终态

    r = archive_client.post("/archives", json={
        "namespace": NS, "job_name": "ghost", "uid": "uid-ghost",
    })
    assert r.status_code == 404  # Job 不存在

    r = archive_client.get("/archives/uid-unknown")
    assert r.status_code == 404

    r = archive_client.post("/archives", json={"namespace": NS, "job_name": "x"})
    assert r.status_code == 422  # uid 必填


def test_archive_http_delete_timeout_keeps_report_queryable(archive_client, fake_server):
    _seed_failed(fake_server)
    fake_server.add_fault({
        "method": "DELETE", "path": f"/apis/batch/v1/namespaces/{NS}/jobs/{ARCHIVE_JOB}",
        "action": "delay", "delay": 1.0, "times": 1,
    })
    r = archive_client.post("/archives", json={
        "namespace": NS, "job_name": ARCHIVE_JOB, "uid": ARCHIVE_UID,
    })
    assert r.status_code == 200
    body = r.json()
    assert body["state"] == "DELETE_PENDING"
    assert body["deleted"] is False
    assert body["retryable"] is True
    assert body["report_saved"] is True

    # 删除响应还没回来，但报告已可查询
    r = archive_client.get(f"/archives/{ARCHIVE_UID}")
    assert r.status_code == 200
    assert r.json()["report"] is not None
