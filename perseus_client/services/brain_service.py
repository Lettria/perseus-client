import asyncio
import logging
from time import time
from typing import Any, Dict, List, Optional

from .base_service import BaseService
from .build_service import _NOT_PROVIDED
from ..models import (
    Brain,
    BrainFindResult,
    BrainMetrics,
    BrainMetricsRange,
    BrainSize,
    BrainStatus,
    BrainStatusResponse,
    BrainUpgradeResponse,
)
from ..exceptions import APIException, PerseusException

logger = logging.getLogger(__name__)


class BrainService(BaseService):
    def __init__(self, session, api_host, loop, transfer_session=None):
        super().__init__(session, api_host, loop, transfer_session)

    def create(
        self,
        name: str,
        size: BrainSize | str,
        workspace_id: Optional[str] = None,
    ) -> Brain:
        """Create a brain. Non-paid plans raise APIException with status_code 403."""
        return self._loop.run_until_complete(
            self.create_async(name, size, workspace_id)
        )

    def find(
        self,
        name: Optional[str] = None,
        statuses: Optional[List[BrainStatus | str]] = None,
        sizes: Optional[List[BrainSize | str]] = None,
        ids: Optional[List[str]] = None,
        workspace_id: Optional[str] = None,
        limit: int = 10,
        skip: int = 0,
        order_by: Optional[str] = None,
        order_direction: Optional[str] = None,
    ) -> BrainFindResult:
        """Search brains with optional filters and pagination."""
        return self._loop.run_until_complete(
            self.find_async(
                name,
                statuses,
                sizes,
                ids,
                workspace_id,
                limit,
                skip,
                order_by,
                order_direction,
            )
        )

    def get_status(self, brain_id: str) -> BrainStatusResponse:
        """Get the brain with its stack status and attached job statuses."""
        return self._loop.run_until_complete(self.get_status_async(brain_id))

    def update(
        self,
        brain_id: str,
        name: Any = _NOT_PROVIDED,
        description: Any = _NOT_PROVIDED,
        instructions: Any = _NOT_PROVIDED,
    ) -> Brain:
        """Update the given fields of a brain. Pass None to clear a field."""
        return self._loop.run_until_complete(
            self.update_async(brain_id, name, description, instructions)
        )

    def delete(self, brain_id: str) -> Brain:
        """Delete a brain. Irreversible: the brain moves to DELETING."""
        return self._loop.run_until_complete(self.delete_async(brain_id))

    def wait_until_ready(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> Brain:
        """Wait until the brain is READY. A new brain takes several minutes.
        Timeout is wall-clock seconds."""
        return self._loop.run_until_complete(
            self.wait_until_ready_async(brain_id, polling_interval, timeout)
        )

    def wait_until_deleted(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> None:
        """Wait until the brain is deleted. Timeout is wall-clock seconds."""
        return self._loop.run_until_complete(
            self.wait_until_deleted_async(brain_id, polling_interval, timeout)
        )

    def upgrade(self, brain_id: str) -> BrainUpgradeResponse:
        """Upgrade a brain to the latest engine. May rebuild the brain: retrieval is
        unavailable while REBUILDING. Does not wait: call wait_until_ready afterwards.
        Raises APIException with status_code 409 when the brain is busy or already up to date."""
        return self._loop.run_until_complete(self.upgrade_async(brain_id))

    def get_metrics(
        self, brain_id: str, range: BrainMetricsRange | str = BrainMetricsRange.HOUR
    ) -> BrainMetrics:
        """Get CPU, memory and running-task metrics of the brain containers.
        Raises APIException with status_code 502 when AWS metrics are unreadable."""
        return self._loop.run_until_complete(self.get_metrics_async(brain_id, range))

    async def create_async(
        self,
        name: str,
        size: BrainSize | str,
        workspace_id: Optional[str] = None,
    ) -> Brain:
        """Create a brain. Non-paid plans raise APIException with status_code 403."""
        payload: Dict[str, Any] = {"name": name, "size": BrainSize(size).value}
        if workspace_id is not None:
            payload["workspaceId"] = workspace_id
        response = await self._request("POST", "/api/v0/brain", json=payload)
        logger.debug(f"Created brain {name}.")
        return Brain.model_validate(response["brain"])

    async def find_async(
        self,
        name: Optional[str] = None,
        statuses: Optional[List[BrainStatus | str]] = None,
        sizes: Optional[List[BrainSize | str]] = None,
        ids: Optional[List[str]] = None,
        workspace_id: Optional[str] = None,
        limit: int = 10,
        skip: int = 0,
        order_by: Optional[str] = None,
        order_direction: Optional[str] = None,
    ) -> BrainFindResult:
        """Search brains with optional filters and pagination."""
        params: Dict[str, Any] = {"limit": limit, "skip": skip}
        if order_by is not None:
            params["orderBy"] = order_by
        if order_direction is not None:
            params["orderDirection"] = order_direction
        candidates = {
            "workspaceId": workspace_id,
            "name": name,
            "statuses": statuses,
            "sizes": sizes,
            "ids": ids,
        }
        body = {key: value for key, value in candidates.items() if value is not None}
        response = await self._request(
            "POST", "/api/v0/brain/find", params=params, json=body
        )
        logger.debug("Found brains.")
        return BrainFindResult.model_validate(response)

    async def get_status_async(self, brain_id: str) -> BrainStatusResponse:
        """Get the brain with its stack status and attached job statuses."""
        response = await self._request("GET", f"/api/v0/brain/{brain_id}/status")
        return BrainStatusResponse.model_validate(response)

    async def update_async(
        self,
        brain_id: str,
        name: Any = _NOT_PROVIDED,
        description: Any = _NOT_PROVIDED,
        instructions: Any = _NOT_PROVIDED,
    ) -> Brain:
        """Update the given fields of a brain. Pass None to clear a field."""
        candidates = {
            "name": name,
            "description": description,
            "instructions": instructions,
        }
        body = {k: v for k, v in candidates.items() if v is not _NOT_PROVIDED}
        response = await self._request("PATCH", f"/api/v0/brain/{brain_id}", json=body)
        logger.debug(f"Updated brain {brain_id}.")
        return Brain.model_validate(response["brain"])

    async def delete_async(self, brain_id: str) -> Brain:
        """Delete a brain. Irreversible: the brain moves to DELETING."""
        response = await self._request("DELETE", f"/api/v0/brain/{brain_id}")
        logger.debug(f"Deleting brain {brain_id}.")
        return Brain.model_validate(response["brain"])

    async def wait_until_ready_async(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> Brain:
        """Wait until the brain is READY. A new brain takes several minutes.
        Timeout is wall-clock seconds."""
        start_time = time()
        while True:
            brain = (await self.get_status_async(brain_id)).brain
            if brain.status == BrainStatus.READY:
                return brain
            if brain.status == BrainStatus.FAILED:
                raise PerseusException(
                    f"Brain {brain_id} failed: {brain.status_message}"
                )
            if time() - start_time > timeout:
                raise PerseusException(f"Timeout reached for brain {brain_id}")
            await asyncio.sleep(polling_interval)

    async def wait_until_deleted_async(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> None:
        """Wait until the brain is deleted. Timeout is wall-clock seconds."""
        start_time = time()
        while True:
            try:
                await self.get_status_async(brain_id)
            except APIException as e:
                if e.status_code == 404:
                    return
                raise
            if time() - start_time > timeout:
                raise PerseusException(f"Timeout reached for brain {brain_id} deletion")
            await asyncio.sleep(polling_interval)

    async def upgrade_async(self, brain_id: str) -> BrainUpgradeResponse:
        """Upgrade a brain to the latest engine. May rebuild the brain: retrieval is
        unavailable while REBUILDING. Does not wait: call wait_until_ready afterwards.
        Raises APIException with status_code 409 when the brain is busy or already up to date."""
        response = await self._request("POST", f"/api/v0/brain/{brain_id}/upgrade")
        logger.debug(f"Upgrade requested for brain {brain_id}.")
        return BrainUpgradeResponse.model_validate(response)

    async def get_metrics_async(
        self, brain_id: str, range: BrainMetricsRange | str = BrainMetricsRange.HOUR
    ) -> BrainMetrics:
        """Get CPU, memory and running-task metrics of the brain containers.
        Raises APIException with status_code 502 when AWS metrics are unreadable."""
        response = await self._request(
            "GET",
            f"/api/v0/brain/{brain_id}/metrics",
            params={"range": BrainMetricsRange(range).value},
        )
        return BrainMetrics.model_validate(response)
