import asyncio
import json
import logging
from time import time
from typing import Any, AsyncIterator, Dict, Iterator, List, Literal, Optional, Tuple

import aiohttp

from .base_service import BaseService
from .build_service import _NOT_PROVIDED
from ..models import (
    Brain,
    BrainFindResult,
    BrainJob,
    BrainJobsResponse,
    BrainJobStatus,
    BrainMetrics,
    BrainMetricsRange,
    BrainSize,
    BrainStatus,
    BrainStatusResponse,
    BrainUpgradeResponse,
    AskResult,
    CypherResult,
    GraphSettings,
    GraphSettingsResponse,
    Nl2CypherConfig,
    RetrievalConfig,
    RetrievalConfigResponse,
    SearchDone,
    SearchResult,
    SearchStep,
)
from ..exceptions import APIException, BrainNotReadyException, PerseusException

logger = logging.getLogger(__name__)

_NOT_READY_PREFIXES = ("The Brain is stopped", "The Brain is not ready")


def _raise_if_not_ready(e: APIException) -> None:
    """Re-raise the backend's 409 'stopped'/'not ready' as BrainNotReadyException."""
    if e.status_code != 409 or not str(e.message).startswith(_NOT_READY_PREFIXES):
        return
    try:
        retry_after = int((e.headers or {}).get("Retry-After"))
    except (TypeError, ValueError):
        retry_after = None
    raise BrainNotReadyException(
        e.status_code, e.message, headers=e.headers, retry_after=retry_after
    ) from e


async def _sse_events(
    response: aiohttp.ClientResponse,
) -> AsyncIterator[Tuple[str, str]]:
    """Yield (event, data) for each complete SSE event (blank-line terminated).
    Reads raw chunks, not lines: the done line can exceed aiohttp's 128 KiB line limit."""
    buffer = bytearray()
    event = "message"
    data: List[str] = []
    async for chunk in response.content.iter_any():
        buffer += chunk
        if b"\n" not in chunk:
            continue  # no new complete line
        *lines, buffer = buffer.split(b"\n")
        for raw in lines:
            line = raw.rstrip(b"\r").decode("utf-8")
            if not line:  # blank line ends the event
                if data:
                    yield event, "\n".join(data)
                event, data = "message", []
                continue
            if line.startswith(":"):  # comment / keep-alive
                continue
            field, _, value = line.partition(":")
            if value.startswith(" "):
                value = value[1:]
            if field == "event":
                event = value
            elif field == "data":
                data.append(value)
    # An event left without its blank line at stream end is incomplete: ignored.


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

    def stop(self, brain_id: str) -> Brain:
        """Stop a brain to save costs. Data is kept. Retrieval is unavailable while stopped
        (search, ask and cypher raise BrainNotReadyException, 409). Graphs attached while
        stopped sync after start. Does not wait: call wait_until_stopped afterwards.
        Raises APIException with status_code 409 when the brain is not READY or a sync is running."""
        return self._loop.run_until_complete(self.stop_async(brain_id))

    def start(self, brain_id: str) -> Brain:
        """Start a stopped brain. Data is kept. Does not wait: call wait_until_ready afterwards.
        Raises APIException with status_code 409 when the brain is not STOPPED."""
        return self._loop.run_until_complete(self.start_async(brain_id))

    def wait_until_stopped(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> Brain:
        """Wait until the brain is STOPPED. Timeout is wall-clock seconds."""
        return self._loop.run_until_complete(
            self.wait_until_stopped_async(brain_id, polling_interval, timeout)
        )

    def get_metrics(
        self, brain_id: str, range: BrainMetricsRange | str = BrainMetricsRange.HOUR
    ) -> BrainMetrics:
        """Get CPU, memory and running-task metrics of the brain containers.
        Raises APIException with status_code 502 when AWS metrics are unreadable."""
        return self._loop.run_until_complete(self.get_metrics_async(brain_id, range))

    def list_jobs(self, brain_id: str) -> BrainJobsResponse:
        """List the jobs attached to a brain, in attach order, and the followed project ids."""
        return self._loop.run_until_complete(self.list_jobs_async(brain_id))

    def attach_job(self, brain_id: str, job_id: str) -> BrainJob:
        """Attach a graph (job) to a brain. Idempotent; re-attaching a FAILED job retries it.
        Only succeeded text-to-graph jobs of the same workspace (APIException 400/404 otherwise).
        The brain must be READY and the job must not be REMOVING (APIException 409 otherwise).
        Does not wait: call wait_for_sync afterwards."""
        return self._loop.run_until_complete(self.attach_job_async(brain_id, job_id))

    def detach_job(self, brain_id: str, job_id: str) -> BrainJob:
        """Detach a graph (job) from a brain; it moves to REMOVING. A graph added through a followed
        project cannot be detached one by one (APIException 400): unfollow the project instead.
        Does not wait: call wait_for_sync afterwards."""
        return self._loop.run_until_complete(self.detach_job_async(brain_id, job_id))

    def update_jobs(
        self,
        brain_id: str,
        add: Optional[List[str]] = None,
        remove: Optional[List[str]] = None,
        follow: Optional[List[str]] = None,
        unfollow: Optional[List[str]] = None,
    ) -> BrainJobsResponse:
        """Add/remove jobs and follow/unfollow projects in one call; one sync per change.
        Limits: 500 job ids per add/remove, 50 project ids per follow/unfollow, no id in both lists
        (PerseusException before any request). batch_job_id is None when nothing changed or a sync is
        already running. Does not wait: call wait_for_sync afterwards."""
        return self._loop.run_until_complete(
            self.update_jobs_async(brain_id, add, remove, follow, unfollow)
        )

    def wait_for_sync(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> BrainStatusResponse:
        """Wait until the brain is READY and no attached job is PENDING, INDEXING or REMOVING.
        Raises PerseusException listing FAILED jobs, when the brain FAILED, or on timeout (wall-clock seconds)."""
        return self._loop.run_until_complete(
            self.wait_for_sync_async(brain_id, polling_interval, timeout)
        )

    def get_retrieval_config(self, brain_id: str) -> RetrievalConfigResponse:
        """Get the saved retrieval config of a brain (only overridden fields set) and the server defaults."""
        return self._loop.run_until_complete(self.get_retrieval_config_async(brain_id))

    def set_retrieval_config(
        self, brain_id: str, config: RetrievalConfig | Dict[str, Any]
    ) -> RetrievalConfigResponse:
        """Update the saved retrieval config. Only fields set on config change; a field set to None
        resets it to the server default. Bounds are checked client-side (pydantic.ValidationError).
        Needs edit rights (APIException 403)."""
        return self._loop.run_until_complete(
            self.set_retrieval_config_async(brain_id, config)
        )

    def reset_retrieval_config(self, brain_id: str) -> RetrievalConfigResponse:
        """Reset the saved retrieval config to the server defaults. Needs edit rights (APIException 403)."""
        return self._loop.run_until_complete(
            self.reset_retrieval_config_async(brain_id)
        )

    def get_graph_settings(self, brain_id: str) -> GraphSettingsResponse:
        """Get the graph settings of a brain (every setting with its value), the server defaults,
        and rebuilding (True when the brain is, or will be, rebuilt with the settings)."""
        return self._loop.run_until_complete(self.get_graph_settings_async(brain_id))

    def set_graph_settings(
        self, brain_id: str, settings: GraphSettings | Dict[str, Any]
    ) -> GraphSettingsResponse:
        """Update the graph settings. Only fields set on settings change (nested merge too); a field
        set to None resets it to the server default. A dict may use snake_case or camelCase keys.
        Bounds are checked client-side (pydantic.ValidationError). Needs edit rights (APIException 403).
        When merge is set, the current settings are read first (one extra GET) because the server
        rejects a partial merge object: the unset merge fields are sent with their current value.

        Saving REBUILDS the brain from its graphs: now, once the running sync ends, or after start
        if the brain is stopped. The status goes to REBUILDING and retrieval is unavailable meanwhile
        (BrainNotReadyException, 409). No rebuild when nothing changed or the brain has no graph.
        Saving again retries a failed rebuild (status_message starts with "Rebuild failed").
        Needs data engine 1.0.0-rc.23+. Check rebuilding in the response; this call does not wait.
        The status can still read READY right after saving, so wait_until_ready may return too
        early: poll get_graph_settings until rebuilding is False and the status is READY."""
        return self._loop.run_until_complete(
            self.set_graph_settings_async(brain_id, settings)
        )

    def search(
        self,
        brain_id: str,
        query: str,
        config: RetrievalConfig | Dict[str, Any] | None = None,
    ) -> SearchResult:
        """Search a brain in natural language. config overrides the brain's saved retrieval
        config for this call only (None fields are not sent). Bounds are checked client-side
        (pydantic.ValidationError). Raises BrainNotReadyException when the brain is not READY."""
        return self._loop.run_until_complete(self.search_async(brain_id, query, config))

    def ask(
        self,
        brain_id: str,
        query: str,
        mode: Literal["freeform", "seed_nodes"] = "freeform",
        config: Nl2CypherConfig | Dict[str, Any] | None = None,
    ) -> AskResult:
        """Ask a question answered by generated Cypher queries. Raises BrainNotReadyException
        when the brain is not READY."""
        return self._loop.run_until_complete(
            self.ask_async(brain_id, query, mode, config)
        )

    def cypher(
        self,
        brain_id: str,
        query: str,
        params: Optional[Dict[str, Any]] = None,
        limit: Optional[int] = None,
    ) -> CypherResult:
        """Run a read-only Cypher query on a brain. Raises BrainNotReadyException when the
        brain is not READY."""
        return self._loop.run_until_complete(
            self.cypher_async(brain_id, query, params, limit)
        )

    def search_stream(
        self,
        brain_id: str,
        query: str,
        config: RetrievalConfig | Dict[str, Any] | None = None,
    ) -> Iterator[SearchStep | SearchDone]:
        """Search a brain and stream its progress. Yields SearchStep events (step keys are free
        strings, do not rely on a fixed list), then one SearchDone holding the SearchResult.
        An error event raises PerseusException. Each call is independent (stateless, no chat
        history). config works as in search. Lazy: the request is sent on the first iteration,
        so ValidationError and BrainNotReadyException are raised there. A stream longer than
        the session timeout (300 s) raises asyncio.TimeoutError."""
        agen = self.search_stream_async(brain_id, query, config)
        try:
            while True:
                try:
                    item = self._loop.run_until_complete(agen.__anext__())
                except StopAsyncIteration:
                    return
                yield item
        finally:
            # Early break/close: close the async generator so the HTTP response is released.
            if not self._loop.is_closed():
                self._loop.run_until_complete(agen.aclose())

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
        return Brain.model_validate(response)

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

    async def stop_async(self, brain_id: str) -> Brain:
        """Stop a brain to save costs. Data is kept. Retrieval is unavailable while stopped
        (search, ask and cypher raise BrainNotReadyException, 409). Graphs attached while
        stopped sync after start. Does not wait: call wait_until_stopped afterwards.
        Raises APIException with status_code 409 when the brain is not READY or a sync is running."""
        response = await self._request("POST", f"/api/v0/brain/{brain_id}/stop")
        logger.debug(f"Stopping brain {brain_id}.")
        return Brain.model_validate(response)

    async def start_async(self, brain_id: str) -> Brain:
        """Start a stopped brain. Data is kept. Does not wait: call wait_until_ready afterwards.
        Raises APIException with status_code 409 when the brain is not STOPPED."""
        response = await self._request("POST", f"/api/v0/brain/{brain_id}/start")
        logger.debug(f"Starting brain {brain_id}.")
        return Brain.model_validate(response)

    async def wait_until_stopped_async(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> Brain:
        """Wait until the brain is STOPPED. Timeout is wall-clock seconds."""
        start_time = time()
        while True:
            brain = (await self.get_status_async(brain_id)).brain
            if brain.status == BrainStatus.STOPPED:
                return brain
            if brain.status == BrainStatus.FAILED:
                raise PerseusException(
                    f"Brain {brain_id} failed: {brain.status_message}"
                )
            if time() - start_time > timeout:
                raise PerseusException(f"Timeout reached for brain {brain_id} stop")
            await asyncio.sleep(polling_interval)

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

    async def list_jobs_async(self, brain_id: str) -> BrainJobsResponse:
        """List the jobs attached to a brain, in attach order, and the followed project ids."""
        response = await self._request("GET", f"/api/v0/brain/{brain_id}/jobs")
        return BrainJobsResponse.model_validate(response)

    async def attach_job_async(self, brain_id: str, job_id: str) -> BrainJob:
        """Attach a graph (job) to a brain. Idempotent; re-attaching a FAILED job retries it.
        Only succeeded text-to-graph jobs of the same workspace (APIException 400/404 otherwise).
        The brain must be READY and the job must not be REMOVING (APIException 409 otherwise).
        Does not wait: call wait_for_sync afterwards."""
        response = await self._request(
            "POST", f"/api/v0/brain/{brain_id}/jobs", json={"jobId": job_id}
        )
        logger.debug(f"Attached job {job_id} to brain {brain_id}.")
        return BrainJob.model_validate(response["brainJob"])

    async def detach_job_async(self, brain_id: str, job_id: str) -> BrainJob:
        """Detach a graph (job) from a brain; it moves to REMOVING. A graph added through a followed
        project cannot be detached one by one (APIException 400): unfollow the project instead.
        Does not wait: call wait_for_sync afterwards."""
        response = await self._request(
            "DELETE", f"/api/v0/brain/{brain_id}/jobs/{job_id}"
        )
        logger.debug(f"Detaching job {job_id} from brain {brain_id}.")
        return BrainJob.model_validate(response["brainJob"])

    async def update_jobs_async(
        self,
        brain_id: str,
        add: Optional[List[str]] = None,
        remove: Optional[List[str]] = None,
        follow: Optional[List[str]] = None,
        unfollow: Optional[List[str]] = None,
    ) -> BrainJobsResponse:
        """Add/remove jobs and follow/unfollow projects in one call; one sync per change.
        Limits: 500 job ids per add/remove, 50 project ids per follow/unfollow, no id in both lists
        (PerseusException before any request). batch_job_id is None when nothing changed or a sync is
        already running. Does not wait: call wait_for_sync afterwards."""
        if len(add or []) > 500 or len(remove or []) > 500:
            raise PerseusException("At most 500 job ids per add or remove.")
        if len(follow or []) > 50 or len(unfollow or []) > 50:
            raise PerseusException("At most 50 project ids per follow or unfollow.")
        both_jobs = set(add or []) & set(remove or [])
        if both_jobs:
            raise PerseusException(
                f"Job ids in both add and remove: {', '.join(sorted(both_jobs))}"
            )
        both_projects = set(follow or []) & set(unfollow or [])
        if both_projects:
            raise PerseusException(
                f"Project ids in both follow and unfollow: {', '.join(sorted(both_projects))}"
            )
        candidates = {
            "add": add,
            "remove": remove,
            "follow": follow,
            "unfollow": unfollow,
        }
        body = {k: v for k, v in candidates.items() if v}
        response = await self._request(
            "PATCH", f"/api/v0/brain/{brain_id}/jobs", json=body
        )
        logger.debug(f"Updated jobs of brain {brain_id}.")
        return BrainJobsResponse.model_validate(response)

    async def wait_for_sync_async(
        self,
        brain_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> BrainStatusResponse:
        """Wait until the brain is READY and no attached job is PENDING, INDEXING or REMOVING.
        Raises PerseusException listing FAILED jobs, when the brain FAILED, or on timeout (wall-clock seconds)."""
        start_time = time()
        busy = (
            BrainJobStatus.PENDING,
            BrainJobStatus.INDEXING,
            BrainJobStatus.REMOVING,
        )
        while True:
            status = await self.get_status_async(brain_id)
            brain = status.brain
            if brain.status == BrainStatus.FAILED:
                raise PerseusException(
                    f"Brain {brain_id} failed: {brain.status_message}"
                )
            if brain.status == BrainStatus.READY and not any(
                j.status in busy for j in status.jobs
            ):
                failed = [j for j in status.jobs if j.status == BrainJobStatus.FAILED]
                if failed:
                    details = ", ".join(
                        f"{j.job_id}: {j.status_message}" for j in failed
                    )
                    raise PerseusException(
                        f"Brain {brain_id} sync failed for jobs {details}"
                    )
                return status
            if time() - start_time > timeout:
                raise PerseusException(f"Timeout reached for brain {brain_id} sync")
            await asyncio.sleep(polling_interval)

    async def get_retrieval_config_async(
        self, brain_id: str
    ) -> RetrievalConfigResponse:
        """Get the saved retrieval config of a brain (only overridden fields set) and the server defaults."""
        response = await self._request(
            "GET", f"/api/v0/brain/{brain_id}/retrieval-config"
        )
        return RetrievalConfigResponse.model_validate(response)

    async def set_retrieval_config_async(
        self, brain_id: str, config: RetrievalConfig | Dict[str, Any]
    ) -> RetrievalConfigResponse:
        """Update the saved retrieval config. Only fields set on config change; a field set to None
        resets it to the server default. Bounds are checked client-side (pydantic.ValidationError).
        Needs edit rights (APIException 403)."""
        if isinstance(config, dict):
            config = RetrievalConfig.model_validate(config)
        # exclude_unset: explicit None stays and goes out as null (server resets that field)
        body = config.model_dump(exclude_unset=True, mode="json")
        response = await self._request(
            "PATCH", f"/api/v0/brain/{brain_id}/retrieval-config", json=body
        )
        logger.debug(f"Updated retrieval config of brain {brain_id}.")
        return RetrievalConfigResponse.model_validate(response)

    async def reset_retrieval_config_async(
        self, brain_id: str
    ) -> RetrievalConfigResponse:
        """Reset the saved retrieval config to the server defaults. Needs edit rights (APIException 403)."""
        response = await self._request(
            "DELETE", f"/api/v0/brain/{brain_id}/retrieval-config"
        )
        logger.debug(f"Reset retrieval config of brain {brain_id}.")
        return RetrievalConfigResponse.model_validate(response)

    async def get_graph_settings_async(self, brain_id: str) -> GraphSettingsResponse:
        """Get the graph settings of a brain (every setting with its value), the server defaults,
        and rebuilding (True when the brain is, or will be, rebuilt with the settings)."""
        response = await self._request("GET", f"/api/v0/brain/{brain_id}/settings")
        return GraphSettingsResponse.model_validate(response)

    async def set_graph_settings_async(
        self, brain_id: str, settings: GraphSettings | Dict[str, Any]
    ) -> GraphSettingsResponse:
        """Update the graph settings. Only fields set on settings change (nested merge too); a field
        set to None resets it to the server default. A dict may use snake_case or camelCase keys.
        Bounds are checked client-side (pydantic.ValidationError). Needs edit rights (APIException 403).
        When merge is set, the current settings are read first (one extra GET) because the server
        rejects a partial merge object: the unset merge fields are sent with their current value.

        Saving REBUILDS the brain from its graphs: now, once the running sync ends, or after start
        if the brain is stopped. The status goes to REBUILDING and retrieval is unavailable meanwhile
        (BrainNotReadyException, 409). No rebuild when nothing changed or the brain has no graph.
        Saving again retries a failed rebuild (status_message starts with "Rebuild failed").
        Needs data engine 1.0.0-rc.23+. Check rebuilding in the response; this call does not wait.
        The status can still read READY right after saving, so wait_until_ready may return too
        early: poll get_graph_settings until rebuilding is False and the status is READY."""
        if isinstance(settings, dict):
            settings = GraphSettings.model_validate(settings)
        # exclude_unset: explicit None stays and goes out as null (server resets that field)
        body = settings.model_dump(exclude_unset=True, by_alias=True, mode="json")
        if isinstance(body.get("merge"), dict):
            # the server answers 500 to a partial merge object: send it whole, filled from the
            # current values (None -> server default; null inside merge is not sent)
            current = await self.get_graph_settings_async(brain_id)
            whole = current.settings.model_dump(
                by_alias=True, mode="json", exclude_none=True
            )
            default = current.defaults.model_dump(
                by_alias=True, mode="json", exclude_none=True
            )
            for key, value in body["merge"].items():
                whole["merge"][key] = default["merge"][key] if value is None else value
            body["merge"] = whole["merge"]
        response = await self._request(
            "PATCH", f"/api/v0/brain/{brain_id}/settings", json=body
        )
        logger.debug(f"Updated graph settings of brain {brain_id}.")
        return GraphSettingsResponse.model_validate(response)

    async def search_async(
        self,
        brain_id: str,
        query: str,
        config: RetrievalConfig | Dict[str, Any] | None = None,
    ) -> SearchResult:
        """Search a brain in natural language. config overrides the brain's saved retrieval
        config for this call only (None fields are not sent). Bounds are checked client-side
        (pydantic.ValidationError). Raises BrainNotReadyException when the brain is not READY."""
        body: Dict[str, Any] = {"query": query}
        if config is not None:
            if isinstance(config, dict):
                config = RetrievalConfig.model_validate(config)
            # exclude_none: a null would override the brain's saved value
            dumped = config.model_dump(exclude_none=True, mode="json")
            if dumped:
                body["config"] = dumped
        try:
            response = await self._request(
                "POST", f"/api/v0/brain/{brain_id}/retrieval/retrieve", json=body
            )
        except APIException as e:
            _raise_if_not_ready(e)
            raise
        return SearchResult.model_validate(response)

    async def ask_async(
        self,
        brain_id: str,
        query: str,
        mode: Literal["freeform", "seed_nodes"] = "freeform",
        config: Nl2CypherConfig | Dict[str, Any] | None = None,
    ) -> AskResult:
        """Ask a question answered by generated Cypher queries. Raises BrainNotReadyException
        when the brain is not READY."""
        body: Dict[str, Any] = {"query": query, "mode": mode}
        if config is not None:
            if isinstance(config, dict):
                config = Nl2CypherConfig.model_validate(config)
            # exclude_none: a null would override the brain's saved value
            dumped = config.model_dump(exclude_none=True, mode="json")
            if dumped:
                body["config"] = dumped
        try:
            response = await self._request(
                "POST", f"/api/v0/brain/{brain_id}/retrieval/query", json=body
            )
        except APIException as e:
            _raise_if_not_ready(e)
            raise
        return AskResult.model_validate(response)

    async def cypher_async(
        self,
        brain_id: str,
        query: str,
        params: Optional[Dict[str, Any]] = None,
        limit: Optional[int] = None,
    ) -> CypherResult:
        """Run a read-only Cypher query on a brain. Raises BrainNotReadyException when the
        brain is not READY."""
        body: Dict[str, Any] = {"query": query}
        if params is not None:
            body["params"] = params
        if limit is not None:
            body["limit"] = limit
        try:
            response = await self._request(
                "POST", f"/api/v0/brain/{brain_id}/retrieval/cypher", json=body
            )
        except APIException as e:
            _raise_if_not_ready(e)
            raise
        return CypherResult.model_validate(response)

    async def search_stream_async(
        self,
        brain_id: str,
        query: str,
        config: RetrievalConfig | Dict[str, Any] | None = None,
    ) -> AsyncIterator[SearchStep | SearchDone]:
        """Search a brain and stream its progress. Yields SearchStep events (step keys are free
        strings, do not rely on a fixed list), then one SearchDone holding the SearchResult.
        An error event raises PerseusException. Each call is independent (stateless, no chat
        history). config works as in search. Lazy: the request is sent on the first iteration,
        so ValidationError and BrainNotReadyException are raised there. A stream longer than
        the session timeout (300 s) raises asyncio.TimeoutError."""
        body: Dict[str, Any] = {"query": query}
        if config is not None:
            if isinstance(config, dict):
                config = RetrievalConfig.model_validate(config)
            # exclude_none: a null would override the brain's saved value
            dumped = config.model_dump(exclude_none=True, mode="json")
            if dumped:
                body["config"] = dumped
        try:
            # shortcut: aiohttp's default ClientTimeout(total=300) of the session applies, raise it if searches run longer.
            async with self._stream(
                "POST",
                f"/api/v0/brain/{brain_id}/retrieval/retrieve/stream",
                json=body,
                headers={"Accept": "text/event-stream"},
            ) as response:
                async for event, data in _sse_events(response):
                    if event == "step":
                        yield SearchStep.model_validate(json.loads(data))
                    elif event == "done":
                        payload = json.loads(data)
                        yield SearchDone(
                            output=payload.get("output") or "",
                            result=SearchResult.model_validate(payload["result"]),
                        )
                        return
                    elif event == "error":
                        try:
                            error: Any = json.loads(data)
                        except ValueError:
                            error = data
                        detail = (
                            error.get("detail") if isinstance(error, dict) else None
                        )
                        raise PerseusException(detail or str(error))
                    # other event names: ignored
        except APIException as e:
            # Only HTTP errors before the stream starts can be a not-ready 409.
            _raise_if_not_ready(e)
            raise
        raise PerseusException("stream ended without done")
