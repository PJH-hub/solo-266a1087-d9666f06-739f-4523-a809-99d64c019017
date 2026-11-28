"""Kubernetes client：CronJob 暂停 + 失败 Job 归档删除。

真实集群与本地替身共用同一接口；所有异常被归一化为两种业务异常，
服务层据此区分“待重试”（超时/连接失败/5xx/409）与“不可重试”（404/400 等）。
"""
from __future__ import annotations

from typing import Any

import httpx

_CRONJOB_API = (
    "/apis/batch/v1/namespaces/{namespace}/cronjobs/{name}"
)
_JOB_API = "/apis/batch/v1/namespaces/{namespace}/jobs/{name}"
_POD_LIST_API = "/api/v1/namespaces/{namespace}/pods"
_POD_API = "/api/v1/namespaces/{namespace}/pods/{name}"


class K8sRetryableError(Exception):
    """请求失败但目标状态可能已生效（超时、连接错误、服务端错误）——必须可重试。"""


class K8sPermanentError(Exception):
    """确定性的失败（如 404 对象不存在），重试无意义。"""


def _raise_for_status(resp: httpx.Response, action: str) -> None:
    if resp.status_code == 404:
        raise K8sPermanentError(f"对象不存在（404）：{action}")
    if resp.status_code >= 500 or resp.status_code == 409:
        raise K8sRetryableError(f"{action} 返回 {resp.status_code}")
    if resp.status_code >= 400:
        raise K8sPermanentError(f"{action} 返回 {resp.status_code}: {resp.text[:200]}")


class K8sClient:
    def __init__(
        self,
        base_url: str,
        timeout: float,
        token: str | None = None,
        ca_file: str | None = None,
    ) -> None:
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        verify = ca_file if ca_file else True
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            headers=headers,
            timeout=timeout,
            verify=verify,
        )

    def _url(self, namespace: str, name: str) -> str:
        return _CRONJOB_API.format(namespace=namespace, name=name)

    # ------------------------------------------------------------------ #
    # CronJob
    # ------------------------------------------------------------------ #
    def get_suspend(self, namespace: str, name: str) -> bool:
        try:
            resp = self._http.get(self._url(namespace, name))
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"GET 失败：{exc!r}") from exc
        _raise_for_status(resp, "GET CronJob")
        return bool(resp.json()["spec"].get("suspend", False))

    def patch_suspend(self, namespace: str, name: str, suspend: bool) -> bool:
        """将 spec.suspend 改为目标值并返回集群中的最新值。

        注意：超时/连接错误时 PATCH 可能已经在服务端生效，
        调用方绝不能假定状态未改变，只能落盘为“处理中”待后续对账。
        """
        try:
            resp = self._http.patch(
                self._url(namespace, name),
                json={"spec": {"suspend": suspend}},
                headers={"Content-Type": "application/merge-patch+json"},
            )
        except httpx.TimeoutException as exc:
            raise K8sRetryableError(f"PATCH 响应超时（状态可能已生效）：{exc!r}") from exc
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"PATCH 请求失败：{exc!r}") from exc
        _raise_for_status(resp, "PATCH CronJob")
        return bool(resp.json()["spec"].get("suspend", False))

    # ------------------------------------------------------------------ #
    # Job / Pod（归档清理用）
    # ------------------------------------------------------------------ #
    def get_job(self, namespace: str, name: str) -> dict[str, Any]:
        """返回 Job 原始对象；404 视为不可重试。"""
        try:
            resp = self._http.get(_JOB_API.format(namespace=namespace, name=name))
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"GET Job 失败：{exc!r}") from exc
        _raise_for_status(resp, "GET Job")
        return resp.json()

    def delete_job(self, namespace: str, name: str) -> None:
        """删除 Job。使用 Background 级联，删除直属 Pod。

        超时/连接错误时删除可能已经生效，调用方必须按 UID 对账，
        不能仅凭异常判定失败。
        """
        try:
            resp = self._http.delete(
                _JOB_API.format(namespace=namespace, name=name),
                params={"propagationPolicy": "Background"},
            )
        except httpx.TimeoutException as exc:
            raise K8sRetryableError(f"DELETE 响应超时（删除可能已生效）：{exc!r}") from exc
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"DELETE 请求失败：{exc!r}") from exc
        _raise_for_status(resp, "DELETE Job")

    def list_pods(self, namespace: str, label_selector: str) -> list[dict[str, Any]]:
        """按标签选择器列出 Pod。"""
        try:
            resp = self._http.get(
                _POD_LIST_API.format(namespace=namespace),
                params={"labelSelector": label_selector},
            )
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"GET PodList 失败：{exc!r}") from exc
        _raise_for_status(resp, "GET PodList")
        return list(resp.json().get("items", []))

    def get_pod(self, namespace: str, name: str) -> dict[str, Any]:
        try:
            resp = self._http.get(_POD_API.format(namespace=namespace, name=name))
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"GET Pod 失败：{exc!r}") from exc
        _raise_for_status(resp, "GET Pod")
        return resp.json()

    def close(self) -> None:
        self._http.close()
