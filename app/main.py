"""FastAPI 入口：检修暂停接口 + 失败 Job 归档清理接口。"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .archive import (
    ArchiveConflict,
    ArchiveJobNotFound,
    ArchiveNotFound,
    ArchiveRejected,
    ArchiveRetryLater,
    ArchiveService,
)
from .config import get_settings
from .db import Database
from .k8s_client import K8sClient
from .schemas import (
    ArchiveCleanupRequest,
    ArchiveCleanupResponse,
    CronJobView,
    EndOrderRequest,
    OrderResponse,
    StartOrderRequest,
)
from .service import MaintenanceService, OrderConflict, OrderNotFound

settings = get_settings()
db = Database(settings.db_path)
k8s = K8sClient(
    base_url=settings.k8s_base_url,
    timeout=settings.k8s_timeout,
    token=settings.k8s_token,
    ca_file=settings.k8s_ca_file,
)
service = MaintenanceService(db, k8s)
archives = ArchiveService(db, k8s)


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    k8s.close()
    db.close()


app = FastAPI(
    title="数据库检修 CronJob 暂停与失败 Job 归档服务",    version="1.1.0",
    description=(
        "值班员按检修单号提交同一命名空间的 CronJob 清单进行暂停，"
        "检修结束按原单号恢复。支持超时/重启后按原单号续作。\n\n"
        "另提供失败 Job 归档清理：凭命名空间、Job 名和 UID 提交，先保存失败报告"
        "（Job 失败条件 + 直属 Pod 容器退出状态），确认报告落盘后才删除原 Job，"
        "并以 UID 对账防止误删同名新 Job。"
    ),
    lifespan=lifespan,
)


@app.post("/orders/start", response_model=OrderResponse, tags=["工单"])
def start_order(req: StartOrderRequest) -> OrderResponse:
    """受理检修单并逐项暂停 CronJob；重复提交同一单号即续作/重试。"""
    try:
        return service.start_order(req.order_id, req.namespace, req.cron_jobs)
    except OrderConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/orders/end", response_model=OrderResponse, tags=["工单"])
def end_order(req: EndOrderRequest) -> OrderResponse:
    """按原单号结束检修单；最后一张单结束后恢复受理前的暂停状态。"""
    try:
        return service.end_order(req.order_id)
    except OrderNotFound as exc:
        raise HTTPException(status_code=404, detail=f"单号不存在：{exc}") from exc


@app.get("/orders/{order_id}", response_model=OrderResponse, tags=["工单"])
def get_order(order_id: str) -> OrderResponse:
    try:
        return service.get_order(order_id)
    except OrderNotFound as exc:
        raise HTTPException(status_code=404, detail=f"单号不存在：{exc}") from exc


@app.get("/orders", response_model=list[OrderResponse], tags=["工单"])
def list_orders() -> list[OrderResponse]:
    return service.list_orders()


@app.get("/cronjobs", response_model=list[CronJobView], tags=["CronJob 状态"])
def list_cronjobs() -> list[CronJobView]:
    """查看各 CronJob 的引用计数、基线与当前暂停状态。"""
    return [CronJobView(**row) for row in service.list_cronjobs()]


@app.get("/healthz", tags=["运维"])
def healthz() -> dict[str, str]:
    return {"status": "ok"}


# ---------------------------------------------------------------------- #
# 失败 Job 归档清理
# ---------------------------------------------------------------------- #
@app.post(
    "/archives",
    response_model=ArchiveCleanupResponse,
    tags=["归档清理"],
    status_code=200,
)
def create_archive(req: ArchiveCleanupRequest) -> ArchiveCleanupResponse:
    """归档失败 Job 并清理。

    首次提交：只接受由 CronJob 控制且已 Failed 的 Job；先保存报告，再删除。
    同一 UID 重提：删除响应超时或服务重启后，沿用已保存的报告继续对账，
    只有确认原 UID 消失才返回 ``state=COMPLETED``。
    """
    try:
        return archives.archive_cleanup(req.namespace, req.job_name, req.uid)
    except ArchiveConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ArchiveNotFound as exc:
        raise HTTPException(status_code=404, detail=f"归档记录不存在：{exc}") from exc
    except ArchiveJobNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ArchiveRetryLater as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ArchiveRejected as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get(
    "/archives/{uid}",
    response_model=ArchiveCleanupResponse,
    tags=["归档清理"],
)
def get_archive(uid: str) -> ArchiveCleanupResponse:
    """按 UID 查询报告与清理状态（删除响应未回来时报告同样可查）。"""
    try:
        return archives.get_archive(uid)
    except ArchiveNotFound as exc:
        raise HTTPException(status_code=404, detail=f"归档记录不存在：{exc}") from exc


@app.get("/archives", response_model=list[ArchiveCleanupResponse], tags=["归档清理"])
def list_archives() -> list[ArchiveCleanupResponse]:
    return archives.list_archives()
