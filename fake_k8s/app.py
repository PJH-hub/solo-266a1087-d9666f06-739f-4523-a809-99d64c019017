"""替身 FastAPI 应用：实现 batch/v1 CronJob 的 GET / PATCH 及管理接口。

同时实现失败 Job 归档清理所需的资源：
- ``GET/DELETE /apis/batch/v1/namespaces/{ns}/jobs/{name}``
- ``GET /api/v1/namespaces/{ns}/pods?labelSelector=...``
- ``GET /api/v1/namespaces/{ns}/pods/{name}``

DELETE 的关键语义与 PATCH 一致：**先删除对象（状态生效），再按故障规则挂起/断连**，
从而真实复现“删除已在集群生效但客户端超时”。
"""
from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from .store import FakeK8sStore, FaultRule, parse_header_fault

store = FakeK8sStore()


@asynccontextmanager
async def lifespan(_: FastAPI):
    # 支持通过环境变量播种初始对象：
    # FAKE_K8S_SEED='[{"namespace":"db-maint","name":"backup-job","suspend":false}]'
    # FAKE_K8S_SEED_JOBS='[{"namespace":"db-maint","name":"failed-job","failed":true,...}]'
    # FAKE_K8S_SEED_PODS='[{"namespace":"db-maint","name":"failed-job-abc","job":"failed-job",...}]'
    raw = os.getenv("FAKE_K8S_SEED")
    if raw:
        for item in json.loads(raw):
            store.seed(
                item["namespace"], item["name"],
                bool(item.get("suspend", False)),
                item.get("schedule", "*/5 * * * *"),
            )
    raw_jobs = os.getenv("FAKE_K8S_SEED_JOBS")
    if raw_jobs:
        for item in json.loads(raw_jobs):
            store.seed_job(item, item.get("namespace"))
    raw_pods = os.getenv("FAKE_K8S_SEED_PODS")
    if raw_pods:
        for item in json.loads(raw_pods):
            store.seed_pod(item, item.get("namespace"))
    yield


app = FastAPI(title="fake-k8s", version="1.1.0", lifespan=lifespan)


async def _apply_fault(rule: FaultRule) -> Response | None:
    """执行故障动作。调用前业务状态必须已经生效。"""
    store.inflight += 1
    try:
        # 规则在动作前消费：即使客户端超时断连，重试也不会被同一规则反复命中
        store.consume(rule)
        if rule.action == "error":
            return JSONResponse(status_code=500, content={"message": "fake-k8s injected 500"})
        if rule.action == "drop":
            # 模拟 TCP 连接被对端重置，客户端表现为连接错误
            await asyncio.sleep(min(rule.delay, 0.2))
            raise ConnectionResetError("fake-k8s injected connection reset")
        # delay：挂起超过客户端超时时间，客户端收到 ReadTimeout，
        # 但此时对象变更已在内存生效
        try:
            await asyncio.sleep(rule.delay)
        except asyncio.CancelledError:
            # 客户端断开（超时）正是预期场景，吞掉取消异常
            return None
        return None
    finally:
        store.inflight -= 1


def _not_found(kind: str, name: str) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={
            "kind": "Status",
            "status": "Failure",
            "reason": "NotFound",
            "message": f'{kind} "{name}" not found',
            "code": 404,
        },
    )


def _select_rule(request: Request, namespace: str, name: str | None) -> FaultRule | None:
    rule = parse_header_fault(request.headers.get("x-fake-k8s-fault"))
    if rule is None:
        rule = store.match_fault(
            request.method, namespace, name, path=request.url.path
        )
    return rule


@app.api_route(
    "/apis/batch/v1/namespaces/{namespace}/cronjobs/{name}",
    methods=["GET", "PATCH", "PUT"],
)
async def cronjob_object(namespace: str, name: str, request: Request) -> Response:
    # 第一步（持锁）：完成对象读取与状态变更，保证“先生效”
    with store.lock:
        obj = store.get(namespace, name)
        if obj is None:
            store.log(request.method, request.url.path, applied=False, fault=None)
            return _not_found("cronjobs.batch", name)

        rule = _select_rule(request, namespace, name)

        if request.method in ("PATCH", "PUT"):
            body = await request.json()
            spec = body.get("spec") or {}
            if "suspend" in spec:
                obj.suspend = bool(spec["suspend"])
            if "schedule" in spec:
                obj.schedule = str(spec["schedule"])
            obj.resource_version += 1
            store.log(request.method, request.url.path, applied=True,
                      fault=rule.action if rule else None, body=body)
        else:
            store.log(request.method, request.url.path, applied=True,
                      fault=rule.action if rule else None)
        snapshot = obj.to_k8s()

    # 第二步（锁外）：故障挂起/断连。残留的 delay 协程不会阻塞后续请求
    if rule is not None:
        fault_resp = await _apply_fault(rule)
        if fault_resp is not None:
            return fault_resp
    return JSONResponse(snapshot)


@app.api_route(
    "/apis/batch/v1/namespaces/{namespace}/jobs/{name}",
    methods=["GET", "DELETE"],
)
async def job_object(namespace: str, name: str, request: Request) -> Response:
    """Job 的 GET/DELETE。DELETE 先移除对象（生效），再触发故障挂起/断连。"""
    with store.lock:
        job = store.get_job(namespace, name)
        if job is None:
            store.log(request.method, request.url.path, applied=False, fault=None)
            return _not_found("jobs.batch", name)

        rule = _select_rule(request, namespace, name)

        if request.method == "DELETE":
            # 先删除，再返回/挂起 —— 与真实集群“删除已生效但响应超时”一致
            deleted = store.delete_job(namespace, name)
            body = None
            if request.headers.get("content-type", "").startswith("application/json"):
                try:
                    body = await request.json()
                except json.JSONDecodeError:
                    body = None
            store.log(request.method, request.url.path, applied=True,
                      fault=rule.action if rule else None, body=body)
            snapshot = deleted
        else:
            store.log(request.method, request.url.path, applied=True,
                      fault=rule.action if rule else None)
            snapshot = job

    if rule is not None:
        fault_resp = await _apply_fault(rule)
        if fault_resp is not None:
            return fault_resp
    if request.method == "DELETE":
        # K8s 删除返回 Status 对象
        return JSONResponse(
            {"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Success"}
        )
    return JSONResponse(snapshot)


@app.get("/api/v1/namespaces/{namespace}/pods")
async def pod_list(namespace: str, request: Request) -> Response:
    selector = request.query_params.get("labelSelector")
    with store.lock:
        rule = _select_rule(request, namespace, None)
        pods = [p for p in store.list_pods(namespace, selector)]
        store.log(request.method, request.url.path, applied=True,
                  fault=rule.action if rule else None)
    if rule is not None:
        fault_resp = await _apply_fault(rule)
        if fault_resp is not None:
            return fault_resp
    return JSONResponse(
        {
            "apiVersion": "v1",
            "kind": "PodList",
            "items": pods,
            "metadata": {"resourceVersion": "1"},
        }
    )


@app.get("/api/v1/namespaces/{namespace}/pods/{name}")
async def pod_object(namespace: str, name: str, request: Request) -> Response:
    with store.lock:
        pod = store.pods.get((namespace, name))
        if pod is None:
            store.log(request.method, request.url.path, applied=False, fault=None)
            return _not_found("pods", name)
        rule = _select_rule(request, namespace, name)
        store.log(request.method, request.url.path, applied=True,
                  fault=rule.action if rule else None)
    if rule is not None:
        fault_resp = await _apply_fault(rule)
        if fault_resp is not None:
            return fault_resp
    return JSONResponse(pod)


# ---------------------------------------------------------------------- #
# 管理接口：种子数据、故障注入、审计日志、状态查看
# ---------------------------------------------------------------------- #
@app.post("/__admin__/seed")
async def seed(request: Request) -> dict[str, str]:
    body = await request.json()
    for item in body.get("cronjobs", []):
        store.seed(
            item["namespace"], item["name"],
            bool(item.get("suspend", False)),
            item.get("schedule", "*/5 * * * *"),
        )
    for item in body.get("jobs", []):
        store.seed_job(item, item.get("namespace"))
    for item in body.get("pods", []):
        store.seed_pod(item, item.get("namespace"))
    return {"status": "seeded"}


@app.post("/__admin__/faults")
async def add_fault(rule: FaultRule) -> dict[str, Any]:
    if not rule.id:
        rule.id = f"fault-{len(store.faults) + 1}"
    store.faults.append(rule)
    return {"status": "added", "rule": rule.model_dump()}


@app.delete("/__admin__/faults")
async def clear_faults() -> dict[str, str]:
    store.faults.clear()
    return {"status": "cleared"}


@app.get("/__admin__/faults")
async def list_faults() -> list[dict[str, Any]]:
    return [r.model_dump() for r in store.faults]


@app.get("/__admin__/requests")
async def list_requests() -> list[dict[str, Any]]:
    return [a.model_dump() for a in store.audit]


@app.get("/__admin__/objects")
async def list_objects() -> list[dict[str, Any]]:
    return [obj.to_k8s() for obj in store.objects.values()]


@app.get("/__admin__/jobs")
async def list_jobs_any() -> list[dict[str, Any]]:
    return list(store.jobs.values())


@app.get("/__admin__/pods")
async def list_pods_any() -> list[dict[str, Any]]:
    return list(store.pods.values())


@app.get("/__admin__/state/{namespace}/{name}")
async def get_state(namespace: str, name: str) -> dict[str, Any]:
    obj = store.get(namespace, name)
    if obj is None:
        return JSONResponse(status_code=404, content={"message": "not found"})
    return obj.to_k8s()


@app.get("/__admin__/state/{namespace}/{kind}/{name}")
async def get_state_any(namespace: str, kind: str, name: str) -> dict[str, Any]:
    if kind in ("job", "jobs"):
        obj = store.get_job(namespace, name)
    elif kind in ("pod", "pods"):
        obj = store.pods.get((namespace, name))
    else:
        return JSONResponse(status_code=404, content={"message": "unknown kind"})
    if obj is None:
        return JSONResponse(status_code=404, content={"message": "not found"})
    return obj


@app.post("/__admin__/reset")
async def reset() -> dict[str, str]:
    store.reset()
    return {"status": "reset"}


@app.post("/__admin__/drain")
async def drain() -> dict[str, Any]:
    """等待所有故障挂起协程结束（最多 10 秒），用于测试间清理。"""
    for _ in range(200):
        if store.inflight == 0:
            return {"status": "drained"}
        await asyncio.sleep(0.05)
    return {"status": "timeout", "inflight": store.inflight}


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}
