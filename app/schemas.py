"""请求/响应数据模型。"""
from __future__ import annotations

from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

# ---- 任务项状态机 -------------------------------------------------------
# 开始（暂停）流程：
#   PENDING_START -> SUSPENDING -> SUSPENDED(终态)
#                     \-> START_FAILED(可重试)
# 结束（恢复）流程：
#   SUSPENDED -> RESUMING -> RELEASED(终态)
#                \-> END_FAILED(可重试)
# CronJob 在集群中消失时进入不可重试终态。
ItemState = Literal[
    "PENDING_START",
    "SUSPENDING",
    "SUSPENDED",
    "START_FAILED",
    "RESUMING",
    "RELEASED",
    "END_FAILED",
    "NOT_FOUND",
]

# 工单阶段：开始中 -> 暂停中 -> 结束中 -> 已完成
OrderPhase = Literal["STARTING", "ACTIVE", "ENDING", "COMPLETED"]


class StartOrderRequest(BaseModel):
    order_id: str = Field(..., min_length=1, description="检修单号，全局唯一")
    namespace: str = Field(..., min_length=1)
    cron_jobs: list[str] = Field(..., min_length=1, description="同一命名空间下的 CronJob 名称清单")


class EndOrderRequest(BaseModel):
    order_id: str = Field(..., min_length=1)


class ItemResult(BaseModel):
    cron_job: str
    state: ItemState
    retryable: bool
    message: str
    suspend: bool | None = Field(None, description="当前已知的集群 suspend 值（未知时为 null）")


class OrderResponse(BaseModel):
    order_id: str
    namespace: str
    phase: OrderPhase
    retryable_jobs: list[str] = Field(
        default_factory=list, description="本次处理后仍待重试的任务清单"
    )
    items: list[ItemResult]


class CronJobView(BaseModel):
    namespace: str
    name: str
    suspend: bool | None
    ref_count: int
    baseline_suspend: bool


# ---- 失败 Job 归档清理 ---------------------------------------------------
# 归档状态机：
#   REPORT_PENDING -> REPORT_SAVED -> DELETE_PENDING -> COMPLETED(终态)
#        \-> REPORT_FAILED（可重试，Job 保留）
#   DELETE_PENDING --删除响应超时/失败--> 保持 DELETE_PENDING（可重试）
#   DELETE_PENDING --重提时原 UID 已消失--> COMPLETED（沿用已有报告）
ArchiveState = Literal[
    "REPORT_PENDING",
    "REPORT_FAILED",
    "REPORT_SAVED",
    "DELETE_PENDING",
    "COMPLETED",
]


class ArchiveCleanupRequest(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    namespace: str = Field(..., min_length=1)
    job_name: str = Field(
        ...,
        min_length=1,
        validation_alias=AliasChoices("job_name", "name"),
        description="失败的 Job 名称（兼容字段名 name）",
    )
    uid: str = Field(..., min_length=1, description="Job 的 metadata.uid")


class JobConditionView(BaseModel):
    type: str
    status: str
    reason: str | None = None
    message: str | None = None
    last_transition_time: str | None = None


class ContainerExitStatusView(BaseModel):
    container: str
    exit_code: int | None = None
    signal: int | None = None
    reason: str | None = None
    message: str | None = None
    started_at: str | None = None
    finished_at: str | None = None


class PodExitStatusView(BaseModel):
    pod: str
    pod_uid: str
    phase: str | None = None
    node: str | None = None
    containers: list[ContainerExitStatusView] = Field(default_factory=list)


class ArchivedReport(BaseModel):
    namespace: str
    job_name: str
    uid: str
    job_conditions: list[JobConditionView] = Field(default_factory=list)
    pods: list[PodExitStatusView] = Field(default_factory=list)
    captured_at: str


class ArchiveCleanupResponse(BaseModel):
    namespace: str
    job_name: str
    uid: str
    state: ArchiveState
    retryable: bool = Field(..., description="state=COMPLETED 时为 false")
    message: str
    report_saved: bool = Field(..., description="报告是否已完整保存（重试时沿用同一报告）")
    deleted: bool = Field(..., description="是否已确认原 UID 的 Job 从集群消失并完成清理")
    report: ArchivedReport | None = Field(
        None, description="只在报告已保存时返回；未采集完整时为 null"
    )
