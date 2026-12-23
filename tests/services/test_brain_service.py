import asyncio
import itertools
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError

from perseus_client.client import PerseusClient
from perseus_client.exceptions import (
    APIException,
    BrainNotReadyException,
    PerseusException,
)
from perseus_client.models import (
    Brain,
    BrainContainer,
    BrainFindResult,
    BrainJob,
    BrainJobSource,
    BrainJobsResponse,
    BrainJobStatus,
    BrainMetrics,
    BrainMetricsRange,
    BrainStatus,
    AskResult,
    BrainUpgradeOutcome,
    CypherResult,
    GraphSettings,
    GraphSettingsResponse,
    MergeSettings,
    Nl2CypherConfig,
    RetrievalConfig,
    RetrievalConfigResponse,
    SearchDone,
    SearchResult,
    SearchStep,
)
from perseus_client.services.brain_service import BrainService


def _brain(**overrides):
    data = {
        "id": "b1",
        "name": "my brain",
        "size": "S",
        "status": "READY",
        "statusMessage": None,
        "description": None,
        "instructions": None,
        "profile": None,
        "retrievalConfig": None,
        "workspaceId": "w1",
        "templateVersion": "1",
        "dataEngineVersion": None,
        "embeddingModel": "text-embedding-3-small",
        "embeddingDimensions": 1536,
        "createdAt": "2026-01-01T00:00:00.000Z",
        "updatedAt": "2026-01-01T00:00:00.000Z",
    }
    data.update(overrides)
    return data


def _response(status: int, payload: dict) -> AsyncMock:
    ctx = AsyncMock()
    ctx.__aenter__.return_value.json.return_value = payload
    ctx.__aenter__.return_value.status = status
    return ctx


def _set_single(mock_session, status: int, payload: dict) -> None:
    mock_session.request.return_value.__aenter__.return_value.json.return_value = (
        payload
    )
    mock_session.request.return_value.__aenter__.return_value.status = status


def _set_error(mock_session, status: int, payload: dict, headers: dict | None = None) -> None:
    _set_single(mock_session, status, payload)
    mock_session.request.return_value.__aenter__.return_value.headers = headers or {}


_SEARCH_PAYLOAD = {
    "nodes": [{"element_id": "4:a:1", "community_id": 3, "label": "Fox", "uuid": "u1",
               "sourceFiles": [], "hasDescription": True, "labels": ["Fox", "_CommunityMember"]}],
    "relationships": [{"element_id": "5:a:1", "start_node_element_id": "4:a:1",
                       "end_node_element_id": "4:a:2", "type": "LIVES_IN", "sourceFiles": []}],
    "generated_cypher": [], "cypher_results": [], "targets": [],
}
_ASK_PAYLOAD = {"cypher": ["MATCH (n) RETURN n"], "results": [[{"location": "forest", "description": "beautiful"}]]}
_CYPHER_PAYLOAD = {"columns": ["n"], "rows": [{"n": 14}], "truncated": False, "graph": {"nodes": [], "relationships": []}}
_RETRIEVAL_BASE = "/api/v0/brain/b1/retrieval"
_STEP_EMBED = {"key": "embed_query", "title": "Embedding query", "output": "Embedded query into a 1024-dim vector.",
               "sub_events": [], "data": {"dimensions": 1024}, "result": None}
_STEP_NL2CYPHER = {"key": "nl2cypher", "title": "Generating Cypher", "output": "Generated 1 Cypher query; 1 total rows returned.",
                   "sub_events": [{"title": "Query 1", "output": "MATCH (n:Fox) RETURN n"}],
                   "data": {"generated_cypher": ["MATCH (n:Fox) RETURN n"], "results": [[{"id": "x"}]]}, "result": None}
_DONE = {"key": "done", "title": "Done", "output": "Retrieval complete.", "sub_events": [], "data": None,
         "result": {**_SEARCH_PAYLOAD, "targets": [{"node": {"id": "x"}, "relevance": 0.9, "matches": []}]}}


def _sse(event: str, payload: dict | str) -> bytes:
    data = payload if isinstance(payload, str) else json.dumps(payload)
    return f"event: {event}\ndata: {data}\n\n".encode()


def _set_stream(mock_session, chunks: list[bytes]) -> AsyncMock:
    """200 streamed response yielding chunks; returns the request context (for __aexit__ checks)."""
    async def gen():
        for chunk in chunks:
            yield chunk

    resp = mock_session.request.return_value.__aenter__.return_value
    resp.status = 200
    resp.content = MagicMock()
    resp.content.iter_any.return_value = gen()
    return mock_session.request.return_value


_FULL = [_sse("step", _STEP_EMBED), _sse("step", _STEP_NL2CYPHER), _sse("done", _DONE)]


def _metrics(range_: str = "1h") -> dict:
    point = {"time": 1700000000000, "value": 256.0}
    series = {
        "cpuUsed": [point],
        "cpuReserved": [point],
        "memoryUsed": [point],
        "memoryReserved": [point],
        "runningTasks": [],
    }
    return {
        "range": range_,
        "periodSeconds": 60,
        "from": 1699996400000,
        "to": 1700000000000,
        "containers": [{"container": "neo4j", "series": series}],
    }


@pytest.mark.asyncio
async def test_create_brain(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(mock_aiohttp_session_instance, 200, {"brain": _brain()})
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.create_async("my brain", "S", workspace_id="w1")

    assert isinstance(result, Brain)
    assert result.id == "b1"
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST",
        url,
        json={"name": "my brain", "size": "S", "workspaceId": "w1"},
    )


@pytest.mark.asyncio
async def test_create_brain_without_workspace_omits_key(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(mock_aiohttp_session_instance, 200, {"brain": _brain()})
    url = f"{client.api_host}/api/v0/brain"

    await client.brain.create_async("my brain", "S")

    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST", url, json={"name": "my brain", "size": "S"}
    )


@pytest.mark.asyncio
async def test_create_brain_403(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(
        mock_aiohttp_session_instance, 403, {"message": "Brain requires a paid plan"}
    )

    with pytest.raises(APIException) as exc:
        await client.brain.create_async("my brain", "S")

    assert exc.value.status_code == 403


@pytest.mark.asyncio
async def test_find_brains_defaults(
    client: PerseusClient, mock_aiohttp_session_instance
):
    brain = _brain(
        jobCounts={"INDEXED": 2}, followedProjectIds=["p1"], updateAvailable=None
    )
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brains": [brain], "count": 1, "canUseBrains": True},
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.find_async()

    assert isinstance(result, BrainFindResult)
    assert result.count == 1
    assert result.can_use_brains is True
    assert result.brains[0].job_counts == {"INDEXED": 2}
    assert result.brains[0].followed_project_ids == ["p1"]
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST",
        f"{url}/find",
        params={"limit": 10, "skip": 0},
        json={},
    )


@pytest.mark.asyncio
async def test_find_brains_with_filters(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brains": [], "count": 0, "canUseBrains": True},
    )
    url = f"{client.api_host}/api/v0/brain"

    await client.brain.find_async(
        name="my brain",
        statuses=["READY"],
        workspace_id="w1",
        order_by="createdAt",
        order_direction="DESC",
    )

    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST",
        f"{url}/find",
        params={
            "limit": 10,
            "skip": 0,
            "orderBy": "createdAt",
            "orderDirection": "DESC",
        },
        json={"workspaceId": "w1", "name": "my brain", "statuses": ["READY"]},
    )


@pytest.mark.asyncio
async def test_get_status(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {
            "brain": _brain(),
            "stackStatus": "CREATE_COMPLETE",
            "jobs": [{"jobId": "j1", "status": "INDEXING", "statusMessage": None}],
        },
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.get_status_async("b1")

    assert result.brain.id == "b1"
    assert result.stack_status == "CREATE_COMPLETE"
    assert result.jobs[0].job_id == "j1"
    assert result.jobs[0].status == BrainJobStatus.INDEXING
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "GET", f"{url}/b1/status"
    )


@pytest.mark.asyncio
async def test_get_status_404(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(mock_aiohttp_session_instance, 404, {"message": "Not found"})

    with pytest.raises(APIException) as exc:
        await client.brain.get_status_async("b1")

    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_update_null_and_omitted_keys(
    client: PerseusClient, mock_aiohttp_session_instance
):
    # PATCH returns the bare brain, not wrapped like create and delete
    _set_single(mock_aiohttp_session_instance, 200, _brain(name="renamed"))
    url = f"{client.api_host}/api/v0/brain/b1"

    result = await client.brain.update_async("b1", description=None)

    assert result.name == "renamed"

    mock_aiohttp_session_instance.request.assert_called_once_with(
        "PATCH", url, json={"description": None}
    )

    mock_aiohttp_session_instance.request.reset_mock()
    await client.brain.update_async("b1", name="x")

    mock_aiohttp_session_instance.request.assert_called_once_with(
        "PATCH", url, json={"name": "x"}
    )


@pytest.mark.asyncio
async def test_delete_brain(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(
        mock_aiohttp_session_instance,
        202,
        {"brain": _brain(status="DELETING")},
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.delete_async("b1")

    assert result.status == BrainStatus.DELETING
    mock_aiohttp_session_instance.request.assert_called_once_with("DELETE", f"{url}/b1")


@pytest.mark.asyncio
async def test_wait_until_ready(client: PerseusClient, mock_aiohttp_session_instance):
    mock_aiohttp_session_instance.request.side_effect = [
        _response(200, {"brain": _brain(status="CREATING"), "jobs": []}),
        _response(200, {"brain": _brain(status="READY"), "jobs": []}),
    ]

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        result = await client.brain.wait_until_ready_async("b1", polling_interval=1)

    assert result.status == BrainStatus.READY
    assert mock_aiohttp_session_instance.request.call_count == 2


@pytest.mark.asyncio
async def test_wait_until_ready_failed(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brain": _brain(status="FAILED", statusMessage="boom"), "jobs": []},
    )

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        with pytest.raises(PerseusException, match="boom"):
            await client.brain.wait_until_ready_async("b1", polling_interval=1)


@pytest.mark.asyncio
async def test_wait_until_ready_timeout(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brain": _brain(status="CREATING"), "jobs": []},
    )

    with (
        patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()),
        patch(
            "perseus_client.services.brain_service.time",
            side_effect=itertools.count(0, 100),
        ),
    ):
        with pytest.raises(PerseusException, match="Timeout"):
            await client.brain.wait_until_ready_async(
                "b1", polling_interval=1, timeout=10
            )


@pytest.mark.asyncio
async def test_wait_until_deleted_treats_404_as_done(
    client: PerseusClient, mock_aiohttp_session_instance
):
    mock_aiohttp_session_instance.request.side_effect = [
        _response(200, {"brain": _brain(status="DELETING"), "jobs": []}),
        _response(404, {"message": "Not found"}),
    ]

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        result = await client.brain.wait_until_deleted_async("b1", polling_interval=1)

    assert result is None
    assert mock_aiohttp_session_instance.request.call_count == 2


@pytest.mark.asyncio
async def test_stop_brain(client: PerseusClient, mock_aiohttp_session_instance):
    url = f"{client.api_host}/api/v0/brain"
    request = mock_aiohttp_session_instance.request
    _set_single(mock_aiohttp_session_instance, 200, _brain(status="STOPPING"))

    result = await client.brain.stop_async("b1")

    assert isinstance(result, Brain)
    assert result.status == BrainStatus.STOPPING
    request.assert_called_once_with("POST", f"{url}/b1/stop")


@pytest.mark.asyncio
async def test_start_brain(client: PerseusClient, mock_aiohttp_session_instance):
    url = f"{client.api_host}/api/v0/brain"
    request = mock_aiohttp_session_instance.request
    _set_single(mock_aiohttp_session_instance, 200, _brain(status="STARTING"))

    result = await client.brain.start_async("b1")

    assert isinstance(result, Brain)
    assert result.status == BrainStatus.STARTING
    request.assert_called_once_with("POST", f"{url}/b1/start")


@pytest.mark.asyncio
async def test_stop_busy_409(client: PerseusClient, mock_aiohttp_session_instance):
    message = "The Brain is busy: stop it once it is ready and no sync is running."
    _set_error(mock_aiohttp_session_instance, 409, {"message": message})

    with pytest.raises(APIException) as exc_info:
        await client.brain.stop_async("b1")

    assert exc_info.value.status_code == 409
    assert exc_info.value.message == message
    assert not isinstance(exc_info.value, BrainNotReadyException)


@pytest.mark.asyncio
async def test_start_not_stopped_409(
    client: PerseusClient, mock_aiohttp_session_instance
):
    message = "Only a stopped Brain can be started."
    _set_error(mock_aiohttp_session_instance, 409, {"message": message})

    with pytest.raises(APIException) as exc_info:
        await client.brain.start_async("b1")

    assert exc_info.value.status_code == 409
    assert exc_info.value.message == message
    assert not isinstance(exc_info.value, BrainNotReadyException)


@pytest.mark.asyncio
async def test_wait_until_stopped(client: PerseusClient, mock_aiohttp_session_instance):
    mock_aiohttp_session_instance.request.side_effect = [
        _response(200, {"brain": _brain(status="STOPPING"), "jobs": []}),
        _response(200, {"brain": _brain(status="STOPPED"), "jobs": []}),
    ]

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        result = await client.brain.wait_until_stopped_async("b1", polling_interval=1)

    assert result.status == BrainStatus.STOPPED
    assert mock_aiohttp_session_instance.request.call_count == 2


@pytest.mark.asyncio
async def test_wait_until_stopped_failed(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brain": _brain(status="FAILED", statusMessage="boom"), "jobs": []},
    )

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        with pytest.raises(PerseusException, match="boom"):
            await client.brain.wait_until_stopped_async("b1", polling_interval=1)


@pytest.mark.asyncio
async def test_wait_until_stopped_timeout(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brain": _brain(status="STOPPING"), "jobs": []},
    )

    with (
        patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()),
        patch(
            "perseus_client.services.brain_service.time",
            side_effect=itertools.count(0, 100),
        ),
    ):
        with pytest.raises(PerseusException, match="Timeout"):
            await client.brain.wait_until_stopped_async(
                "b1", polling_interval=1, timeout=10
            )


def test_parse_brain_with_full_profile():
    profile = {
        "syncId": "s1",
        "generatedAt": "2026-01-01T00:00:00.000Z",
        "documents": [],
        "documentCount": 3,
        "topics": [
            {
                "size": 2,
                "entities": [{"type": "Person", "name": "Ada"}],
                "summary": "s",
            }
        ],
        "overview": "o",
    }

    brain = Brain.model_validate(_brain(profile=profile))

    assert brain.profile is not None
    assert brain.profile.sync_id == "s1"
    assert brain.profile.document_count == 3
    assert brain.profile.overview == "o"
    assert brain.profile.topics[0].size == 2
    assert brain.profile.topics[0].summary == "s"
    assert brain.profile.topics[0].entities[0].name == "Ada"


def test_parse_brain_profile_without_overview():
    profile = {
        "generatedAt": "2026-01-01T00:00:00.000Z",
        "documents": [],
        "documentCount": 0,
        "topics": [],
    }

    brain = Brain.model_validate(_brain(profile=profile))

    assert brain.profile is not None
    assert brain.profile.overview is None
    assert brain.profile.sync_id is None


def test_parse_brain_profile_null():
    brain = Brain.model_validate(_brain(profile=None))

    assert brain.profile is None


@pytest.mark.parametrize("status", ["STOPPING", "STOPPED", "STARTING"])
def test_parse_brain_stop_start_statuses(status):
    brain = Brain.model_validate(_brain(status=status))

    assert brain.status == BrainStatus(status)


def test_client_exposes_brain_service(client: PerseusClient):
    assert isinstance(client.brain, BrainService)


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["started", "rebuilding", "unchanged"])
async def test_upgrade(client: PerseusClient, mock_aiohttp_session_instance, value):
    _set_single(mock_aiohttp_session_instance, 200, {"outcome": value})
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.upgrade_async("b1")

    assert result.outcome == BrainUpgradeOutcome(value)
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST", f"{url}/b1/upgrade"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message",
    [
        "The Brain is busy: update it once it is ready and no sync is running.",
        "The Brain is already up to date.",
    ],
)
async def test_upgrade_409(
    client: PerseusClient, mock_aiohttp_session_instance, message
):
    _set_single(mock_aiohttp_session_instance, 409, {"message": message})

    with pytest.raises(APIException) as exc:
        await client.brain.upgrade_async("b1")

    assert exc.value.status_code == 409
    assert exc.value.message == message


@pytest.mark.asyncio
async def test_get_metrics_default_range(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(mock_aiohttp_session_instance, 200, _metrics())
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.get_metrics_async("b1")

    assert isinstance(result, BrainMetrics)
    assert result.range == BrainMetricsRange.HOUR
    assert result.period_seconds == 60
    assert result.from_ == 1699996400000
    assert result.containers[0].container == BrainContainer.NEO4J
    assert result.containers[0].series.cpu_used[0].value == 256.0
    assert result.containers[0].series.running_tasks == []
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "GET", f"{url}/b1/metrics", params={"range": "1h"}
    )


@pytest.mark.asyncio
async def test_get_metrics_explicit_range(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(mock_aiohttp_session_instance, 200, _metrics("7d"))
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.get_metrics_async("b1", BrainMetricsRange.WEEK)

    assert result.range == BrainMetricsRange.WEEK
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "GET", f"{url}/b1/metrics", params={"range": "7d"}
    )


@pytest.mark.asyncio
async def test_get_metrics_502(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(mock_aiohttp_session_instance, 502, {"message": "Metrics unavailable"})

    with pytest.raises(APIException) as exc:
        await client.brain.get_metrics_async("b1")

    assert exc.value.status_code == 502


def _brain_job(**overrides) -> dict:
    data = {
        "id": "bj1",
        "brainId": "b1",
        "jobId": "j1",
        "status": "INDEXED",
        "statusMessage": None,
        "source": "USER",
        "createdAt": "2026-01-01T00:00:00.000Z",
        "updatedAt": "2026-01-01T00:00:00.000Z",
    }
    data.update(overrides)
    return data


@pytest.mark.asyncio
async def test_list_jobs(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {
            "brainJobs": [_brain_job()],
            "followedProjectIds": ["p1"],
            "batchJobId": None,
        },
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.list_jobs_async("b1")

    assert isinstance(result, BrainJobsResponse)
    assert result.brain_jobs[0].source == BrainJobSource.USER
    assert result.brain_jobs[0].status == BrainJobStatus.INDEXED
    assert result.followed_project_ids == ["p1"]
    assert result.batch_job_id is None
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "GET", f"{url}/b1/jobs"
    )


@pytest.mark.asyncio
async def test_attach_job_wrapped(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brainJob": _brain_job(status="PENDING")},
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.attach_job_async("b1", "j1")

    assert isinstance(result, BrainJob)
    assert result.status == BrainJobStatus.PENDING
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST", f"{url}/b1/jobs", json={"jobId": "j1"}
    )


@pytest.mark.asyncio
async def test_attach_job_409(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(mock_aiohttp_session_instance, 409, {"message": "Brain is not READY"})

    with pytest.raises(APIException) as exc:
        await client.brain.attach_job_async("b1", "j1")

    assert exc.value.status_code == 409


@pytest.mark.asyncio
async def test_detach_job_wrapped(client: PerseusClient, mock_aiohttp_session_instance):
    _set_single(
        mock_aiohttp_session_instance,
        202,
        {"brainJob": _brain_job(status="REMOVING")},
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.detach_job_async("b1", "j1")

    assert result.status == BrainJobStatus.REMOVING
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "DELETE", f"{url}/b1/jobs/j1"
    )


@pytest.mark.asyncio
async def test_update_jobs_omits_none(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {
            "brainJobs": [_brain_job(status="PENDING")],
            "followedProjectIds": [],
            "batchJobId": "batch1",
        },
    )
    url = f"{client.api_host}/api/v0/brain"

    result = await client.brain.update_jobs_async("b1", add=["j1"], remove=[])

    assert isinstance(result, BrainJobsResponse)
    assert result.batch_job_id == "batch1"
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "PATCH", f"{url}/b1/jobs", json={"add": ["j1"]}
    )


@pytest.mark.asyncio
async def test_update_jobs_full_body(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {"brainJobs": [], "followedProjectIds": [], "batchJobId": None},
    )
    url = f"{client.api_host}/api/v0/brain"

    await client.brain.update_jobs_async(
        "b1", add=["j1"], remove=["j2"], follow=["p1"], unfollow=["p2"]
    )

    mock_aiohttp_session_instance.request.assert_called_once_with(
        "PATCH",
        f"{url}/b1/jobs",
        json={"add": ["j1"], "remove": ["j2"], "follow": ["p1"], "unfollow": ["p2"]},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs",
    [
        {"add": ["j"] * 501},
        {"follow": ["p"] * 51},
        {"add": ["j1"], "remove": ["j1"]},
        {"follow": ["p1"], "unfollow": ["p1"]},
    ],
)
async def test_update_jobs_validation(
    client: PerseusClient, mock_aiohttp_session_instance, kwargs
):
    with pytest.raises(PerseusException):
        await client.brain.update_jobs_async("b1", **kwargs)

    mock_aiohttp_session_instance.request.assert_not_called()


@pytest.mark.asyncio
async def test_wait_for_sync_success(
    client: PerseusClient, mock_aiohttp_session_instance
):
    mock_aiohttp_session_instance.request.side_effect = [
        _response(
            200,
            {
                "brain": _brain(status="READY"),
                "jobs": [{"jobId": "j1", "status": "INDEXING", "statusMessage": None}],
            },
        ),
        _response(
            200,
            {
                "brain": _brain(status="UPDATING"),
                "jobs": [
                    {"jobId": "j1", "status": "INDEXED", "statusMessage": None},
                    {"jobId": "j2", "status": "REMOVING", "statusMessage": None},
                ],
            },
        ),
        _response(
            200,
            {
                "brain": _brain(status="READY"),
                "jobs": [{"jobId": "j1", "status": "INDEXED", "statusMessage": None}],
            },
        ),
    ]

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        result = await client.brain.wait_for_sync_async("b1", polling_interval=1)

    assert result.brain.status == BrainStatus.READY
    assert mock_aiohttp_session_instance.request.call_count == 3


@pytest.mark.asyncio
async def test_wait_for_sync_failed_job(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {
            "brain": _brain(status="READY"),
            "jobs": [{"jobId": "j2", "status": "FAILED", "statusMessage": "bad graph"}],
        },
    )

    with patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()):
        with pytest.raises(PerseusException, match="bad graph"):
            await client.brain.wait_for_sync_async("b1", polling_interval=1)


@pytest.mark.asyncio
async def test_wait_for_sync_timeout(
    client: PerseusClient, mock_aiohttp_session_instance
):
    _set_single(
        mock_aiohttp_session_instance,
        200,
        {
            "brain": _brain(status="READY"),
            "jobs": [{"jobId": "j1", "status": "INDEXING", "statusMessage": None}],
        },
    )

    with (
        patch("perseus_client.services.brain_service.asyncio.sleep", new=AsyncMock()),
        patch(
            "perseus_client.services.brain_service.time",
            side_effect=itertools.count(0, 100),
        ),
    ):
        with pytest.raises(PerseusException, match="Timeout"):
            await client.brain.wait_for_sync_async("b1", polling_interval=1, timeout=10)


def _rc_response(saved: dict | None = None) -> dict:
    defaults = {
        "max_hops": 1,
        "max_seed_nodes": 10,
        "nl2cypher_mode": "seed_nodes",
        "nl2cypher_config": {"top_k_schema": 10, "max_queries": 3, "result_limit": 50},
    }
    return {"saved": saved or {}, "defaults": defaults}


@pytest.mark.parametrize(
    "field, value",
    [
        ("max_communities", 0),
        ("max_communities", 21),
        ("max_seed_nodes", 101),
        ("max_hops", 4),
        ("community_score_threshold", 1.1),
        ("node_score_threshold", -0.1),
        ("community_expansion_limit", 201),
        ("max_targets", 0),
        ("max_targets", 51),
        ("target_max_hops", 6),
        ("target_min_seed_score", 1.5),
        ("target_distance_decay", 0.01),
        ("allowed_rel_types", ["x"] * 101),
        ("denied_rel_types", ["a" * 101]),
        ("target_types", ["x"] * 21),
        ("target_types", ["a" * 201]),
    ],
)
def test_retrieval_config_bounds(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        RetrievalConfig(**{field: value})


def test_nl2cypher_config_bounds() -> None:
    with pytest.raises(ValidationError):
        Nl2CypherConfig(max_queries=6)
    with pytest.raises(ValidationError):
        RetrievalConfig(nl2cypher_config={"top_k_schema": 0})


def test_retrieval_config_bad_mode() -> None:
    with pytest.raises(ValidationError):
        RetrievalConfig(nl2cypher_mode="other")
    assert RetrievalConfig(nl2cypher_mode="freeform").nl2cypher_mode == "freeform"


def test_retrieval_config_dump_excludes_unset() -> None:
    config = RetrievalConfig(
        max_hops=2, nl2cypher_config=Nl2CypherConfig(max_queries=2)
    )
    assert config.model_dump(exclude_unset=True, mode="json") == {
        "max_hops": 2,
        "nl2cypher_config": {"max_queries": 2},
    }


@pytest.mark.asyncio
async def test_get_retrieval_config(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(
        mock_aiohttp_session_instance,
        200,
        _rc_response({"max_hops": 2, "future_field": 1}),
    )
    url = f"{client.api_host}/api/v0/brain/b1/retrieval-config"

    result = await client.brain.get_retrieval_config_async("b1")

    assert isinstance(result, RetrievalConfigResponse)
    assert result.saved.max_hops == 2
    assert result.saved.max_seed_nodes is None
    assert result.defaults.nl2cypher_config.max_queries == 3
    request = mock_aiohttp_session_instance.request
    request.assert_called_once_with("GET", url)


@pytest.mark.asyncio
async def test_set_retrieval_config_sends_only_set_and_null(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _rc_response())
    url = f"{client.api_host}/api/v0/brain/b1/retrieval-config"

    await client.brain.set_retrieval_config_async(
        "b1", RetrievalConfig(max_hops=2, use_nl2cypher=None)
    )

    request = mock_aiohttp_session_instance.request
    request.assert_called_once_with(
        "PATCH", url, json={"max_hops": 2, "use_nl2cypher": None}
    )


@pytest.mark.asyncio
async def test_set_retrieval_config_dict_input(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _rc_response())
    url = f"{client.api_host}/api/v0/brain/b1/retrieval-config"
    request = mock_aiohttp_session_instance.request

    await client.brain.set_retrieval_config_async(
        "b1", {"max_targets": 5, "nl2cypher_mode": "freeform"}
    )
    request.assert_called_once_with(
        "PATCH", url, json={"max_targets": 5, "nl2cypher_mode": "freeform"}
    )

    request.reset_mock()
    with pytest.raises(ValidationError):
        await client.brain.set_retrieval_config_async("b1", {"max_hops": 9})
    request.assert_not_called()


@pytest.mark.asyncio
async def test_reset_retrieval_config(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _rc_response())
    url = f"{client.api_host}/api/v0/brain/b1/retrieval-config"

    result = await client.brain.reset_retrieval_config_async("b1")

    assert result.saved.max_hops is None
    request = mock_aiohttp_session_instance.request
    request.assert_called_once_with("DELETE", url)


@pytest.mark.asyncio
async def test_set_retrieval_config_403(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 403, {"message": "Forbidden"})

    with pytest.raises(APIException) as exc_info:
        await client.brain.set_retrieval_config_async("b1", RetrievalConfig(max_hops=2))
    assert exc_info.value.status_code == 403


@pytest.mark.asyncio
async def test_search_parses_and_sends_query_only(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _SEARCH_PAYLOAD)

    result = await client.brain.search_async("b1", "q")

    mock_aiohttp_session_instance.request.assert_called_once_with(
        "POST", f"{client.api_host}{_RETRIEVAL_BASE}/retrieve", json={"query": "q"}
    )
    assert isinstance(result, SearchResult)
    assert result.nodes[0].source_files == []
    assert result.nodes[0].labels == ["Fox", "_CommunityMember"]
    assert result.nodes[0].model_extra["hasDescription"] is True
    assert result.relationships[0].type == "LIVES_IN"


@pytest.mark.asyncio
async def test_search_config_dump_without_nulls(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _SEARCH_PAYLOAD)
    config = RetrievalConfig(
        max_hops=2, use_nodes=None, nl2cypher_config=Nl2CypherConfig(max_queries=2)
    )

    await client.brain.search_async("b1", "q", config)
    body = mock_aiohttp_session_instance.request.call_args.kwargs["json"]
    assert body == {
        "query": "q",
        "config": {"max_hops": 2, "nl2cypher_config": {"max_queries": 2}},
    }
    assert "include_chunks" not in body

    mock_aiohttp_session_instance.request.reset_mock()
    await client.brain.search_async("b1", "q", RetrievalConfig())
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {"query": "q"}


@pytest.mark.asyncio
async def test_search_dict_config_validated(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _SEARCH_PAYLOAD)

    await client.brain.search_async("b1", "q", {"max_targets": 5})
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {
        "query": "q",
        "config": {"max_targets": 5},
    }

    mock_aiohttp_session_instance.request.reset_mock()
    with pytest.raises(ValidationError):
        await client.brain.search_async("b1", "q", {"max_hops": 9})
    mock_aiohttp_session_instance.request.assert_not_called()


@pytest.mark.asyncio
async def test_ask_body_and_parse(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _ASK_PAYLOAD)

    result = await client.brain.ask_async("b1", "q")
    assert mock_aiohttp_session_instance.request.call_args.args == (
        "POST",
        f"{client.api_host}{_RETRIEVAL_BASE}/query",
    )
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {
        "query": "q",
        "mode": "freeform",
    }
    assert isinstance(result, AskResult)
    assert result.results[0][0]["location"] == "forest"

    await client.brain.ask_async("b1", "q", mode="seed_nodes", config={"max_queries": 2})
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {
        "query": "q",
        "mode": "seed_nodes",
        "config": {"max_queries": 2},
    }

    mock_aiohttp_session_instance.request.reset_mock()
    with pytest.raises(ValidationError):
        await client.brain.ask_async("b1", "q", config={"max_queries": 6})
    mock_aiohttp_session_instance.request.assert_not_called()


@pytest.mark.asyncio
async def test_cypher_body_and_parse(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _CYPHER_PAYLOAD)

    result = await client.brain.cypher_async("b1", "MATCH (n) RETURN count(n) AS n")
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {
        "query": "MATCH (n) RETURN count(n) AS n"
    }
    assert isinstance(result, CypherResult)
    assert result.rows == [{"n": 14}]
    assert result.truncated is False
    assert result.graph.nodes == []

    await client.brain.cypher_async("b1", "q", params={"x": 1}, limit=5)
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {
        "query": "q",
        "params": {"x": 1},
        "limit": 5,
    }
    assert CypherResult.model_validate({"columns": [], "rows": []}).graph.nodes == []


def test_search_sync_wrapper(client: PerseusClient, mock_aiohttp_session_instance) -> None:
    _set_single(mock_aiohttp_session_instance, 200, _SEARCH_PAYLOAD)
    loop = asyncio.new_event_loop()  # sync wrappers need a real loop; the fixture's mock uses get_event_loop
    client.brain._loop = loop

    try:
        result = client.brain.search("b1", "q")
    finally:
        loop.close()
    assert isinstance(result, SearchResult)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["search_async", "ask_async", "cypher_async"])
@pytest.mark.parametrize(
    "message, headers, expected_retry_after",
    [
        ("The Brain is not ready (status UPDATING).", {"Retry-After": "30"}, 30),
        ("The Brain is not ready (status FAILED).", {}, None),
        ("The Brain is stopped: start it to use it.", {}, None),
    ],
)
async def test_retrieval_not_ready(
    client: PerseusClient,
    mock_aiohttp_session_instance,
    method: str,
    message: str,
    headers: dict,
    expected_retry_after: int | None,
) -> None:
    _set_error(mock_aiohttp_session_instance, 409, {"message": message}, headers)

    with pytest.raises(BrainNotReadyException) as exc_info:
        await getattr(client.brain, method)("b1", "q")
    exc = exc_info.value
    assert exc.retry_after == expected_retry_after
    assert exc.status_code == 409
    assert exc.message == message
    assert isinstance(exc, APIException)


@pytest.mark.asyncio
async def test_retrieval_not_ready_bad_retry_after(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_error(
        mock_aiohttp_session_instance,
        409,
        {"message": "The Brain is not ready (status CREATING)."},
        {"Retry-After": "soon"},
    )

    with pytest.raises(BrainNotReadyException) as exc_info:
        await client.brain.search_async("b1", "q")
    assert exc_info.value.retry_after is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message",
    ["This Brain has not been indexed yet.", "The Brain retrieval is not available yet."],
)
async def test_retrieval_other_409_stays_api_exception(
    client: PerseusClient, mock_aiohttp_session_instance, message: str
) -> None:
    _set_error(mock_aiohttp_session_instance, 409, {"message": message})

    with pytest.raises(APIException) as exc_info:
        await client.brain.ask_async("b1", "q")
    assert not isinstance(exc_info.value, BrainNotReadyException)
    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, payload",
    [
        (400, {"message": "bad query"}),
        (422, {"detail": [{"loc": ["body", "query"], "msg": "field required"}]}),
        (502, {"message": "engine down"}),
    ],
)
async def test_retrieval_errors_pass_through(
    client: PerseusClient, mock_aiohttp_session_instance, status: int, payload: dict
) -> None:
    _set_error(mock_aiohttp_session_instance, status, payload)

    with pytest.raises(APIException) as exc_info:
        await client.brain.cypher_async("b1", "q")
    assert not isinstance(exc_info.value, BrainNotReadyException)
    assert exc_info.value.status_code == status


def test_api_exception_headers_default() -> None:
    assert APIException(500, "x").headers is None


@pytest.mark.asyncio
async def test_search_stream_steps_then_done(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_stream(mock_aiohttp_session_instance, _FULL)
    request = mock_aiohttp_session_instance.request
    items = [i async for i in client.brain.search_stream_async("b1", "q")]

    assert [type(i) for i in items] == [SearchStep, SearchStep, SearchDone]
    assert [i.key for i in items[:2]] == ["embed_query", "nl2cypher"]
    assert items[0].data == {"dimensions": 1024}
    assert items[1].sub_events[0]["title"] == "Query 1"
    assert items[1].data["results"] == [[{"id": "x"}]]
    assert items[2].output == "Retrieval complete."
    assert isinstance(items[2].result, SearchResult)
    assert items[2].result.nodes[0].label == "Fox"
    assert items[2].result.targets[0].relevance == 0.9
    request.assert_called_once_with(
        "POST",
        f"{client.api_host}{_RETRIEVAL_BASE}/retrieve/stream",
        json={"query": "q"},
        headers={"Accept": "text/event-stream"},
    )


@pytest.mark.asyncio
async def test_search_stream_config_body(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_stream(mock_aiohttp_session_instance, _FULL)
    [i async for i in client.brain.search_stream_async(
        "b1", "q", RetrievalConfig(max_hops=2, use_nodes=None)
    )]
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {
        "query": "q",
        "config": {"max_hops": 2},
    }

    _set_stream(mock_aiohttp_session_instance, _FULL)
    [i async for i in client.brain.search_stream_async("b1", "q", RetrievalConfig())]
    assert mock_aiohttp_session_instance.request.call_args.kwargs["json"] == {"query": "q"}


@pytest.mark.asyncio
async def test_search_stream_error_event(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_stream(
        mock_aiohttp_session_instance,
        [_sse("step", _STEP_EMBED), _sse("error", {"detail": "engine down"})],
    )
    items = []
    with pytest.raises(PerseusException) as exc_info:
        async for item in client.brain.search_stream_async("b1", "q"):
            items.append(item)

    assert str(exc_info.value) == "engine down"
    assert not isinstance(exc_info.value, APIException)
    assert len(items) == 1


@pytest.mark.asyncio
async def test_search_stream_error_not_json(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_stream(mock_aiohttp_session_instance, [b"event: error\ndata: boom\n\n"])
    with pytest.raises(PerseusException) as exc_info:
        [i async for i in client.brain.search_stream_async("b1", "q")]
    assert str(exc_info.value) == "boom"


@pytest.mark.asyncio
@pytest.mark.parametrize("eol", [b"\n", b"\r\n"])
@pytest.mark.parametrize("size", [1, 7, 100000])
async def test_search_stream_split_chunks(
    client: PerseusClient, mock_aiohttp_session_instance, eol: bytes, size: int
) -> None:
    raw = b"".join(_FULL).replace(b"\n", eol)
    chunks = [raw[i:i + size] for i in range(0, len(raw), size)]
    _set_stream(mock_aiohttp_session_instance, chunks)

    items = [i async for i in client.brain.search_stream_async("b1", "q")]

    assert [type(i) for i in items] == [SearchStep, SearchStep, SearchDone]
    assert [i.key for i in items[:2]] == ["embed_query", "nl2cypher"]
    assert items[2].result.nodes[0].label == "Fox"


@pytest.mark.asyncio
async def test_search_stream_ignores_comments_unknown_and_joins_data(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_stream(
        mock_aiohttp_session_instance,
        [
            b": keep-alive\n\n",
            b"retry: 1000\n\n",
            b"event: ping\ndata: {}\n\n",
            b'event: step\ndata: {"key": "a",\ndata: "title": "T"}\n\n',
            _sse("done", _DONE),
        ],
    )
    items = [i async for i in client.brain.search_stream_async("b1", "q")]

    assert len(items) == 2
    assert items[0].key == "a"
    assert items[0].title == "T"
    assert isinstance(items[1], SearchDone)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "chunks",
    [
        [_sse("step", _STEP_EMBED)],
        [_sse("step", _STEP_EMBED), _sse("done", _DONE)[:-1]],
    ],
)
async def test_search_stream_ends_without_done(
    client: PerseusClient, mock_aiohttp_session_instance, chunks: list[bytes]
) -> None:
    _set_stream(mock_aiohttp_session_instance, chunks)
    with pytest.raises(PerseusException) as exc_info:
        [i async for i in client.brain.search_stream_async("b1", "q")]
    assert "stream ended without done" in str(exc_info.value)


@pytest.mark.asyncio
async def test_search_stream_not_ready(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_error(
        mock_aiohttp_session_instance,
        409,
        {"message": "The Brain is not ready (status UPDATING)."},
        {"Retry-After": "30"},
    )
    agen = client.brain.search_stream_async("b1", "q")
    mock_aiohttp_session_instance.request.assert_not_called()

    with pytest.raises(BrainNotReadyException) as exc_info:
        await agen.__anext__()
    assert exc_info.value.retry_after == 30
    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
async def test_search_stream_other_409_stays_api_exception(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_error(
        mock_aiohttp_session_instance,
        409,
        {"message": "This Brain has not been indexed yet."},
    )
    agen = client.brain.search_stream_async("b1", "q")
    with pytest.raises(APIException) as exc_info:
        await agen.__anext__()
    assert not isinstance(exc_info.value, BrainNotReadyException)


def test_search_stream_sync_wrapper(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_stream(mock_aiohttp_session_instance, _FULL)
    loop = asyncio.new_event_loop()  # real loop, the fixture's mock cannot run the stream
    client.brain._loop = loop

    try:
        items = list(client.brain.search_stream("b1", "q"))
    finally:
        loop.close()
    assert len(items) == 3
    assert isinstance(items[-1], SearchDone)


def test_search_stream_sync_early_close(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    ctx = _set_stream(mock_aiohttp_session_instance, _FULL)
    loop = asyncio.new_event_loop()
    client.brain._loop = loop

    try:
        gen = client.brain.search_stream("b1", "q")
        first = next(gen)
        gen.close()
    finally:
        loop.close()
    assert isinstance(first, SearchStep)
    ctx.__aexit__.assert_awaited()


_GRAPH_DEFAULTS = {
    "merge": {
        "enabled": True,
        "scope": "all",
        "keyProperties": ["http://www.w3.org/2000/01/rdf-schema#label"],
        "immutableProperties": ["name", "hasName", "hasFullName"],
        "mergePropertiesOnConflict": False,
        "mergeDifferentTypes": False,
    },
    "sourceJobIds": False,
    "sourceFiles": True,
}


def _gs_response(settings: dict | None = None, rebuilding: bool = False) -> dict:
    return {
        "settings": settings or _GRAPH_DEFAULTS,
        "defaults": _GRAPH_DEFAULTS,
        "rebuilding": rebuilding,
    }


@pytest.mark.asyncio
async def test_get_graph_settings(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    url = f"{client.api_host}/api/v0/brain/b1/settings"
    _set_single(
        mock_aiohttp_session_instance,
        200,
        _gs_response({**_GRAPH_DEFAULTS, "sourceJobIds": True}),
    )
    result = await client.brain.get_graph_settings_async("b1")
    assert isinstance(result, GraphSettingsResponse)
    assert result.settings.source_job_ids is True
    assert result.defaults.source_job_ids is False
    assert result.defaults.source_files is True
    assert result.defaults.merge.key_properties == [
        "http://www.w3.org/2000/01/rdf-schema#label"
    ]
    assert result.defaults.merge.immutable_properties == [
        "name",
        "hasName",
        "hasFullName",
    ]
    assert result.defaults.merge.merge_different_types is False
    assert result.rebuilding is False
    mock_aiohttp_session_instance.request.assert_called_once_with("GET", url)


@pytest.mark.asyncio
async def test_set_graph_settings_sends_only_set_camel_case(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    url = f"{client.api_host}/api/v0/brain/b1/settings"
    mock_aiohttp_session_instance.request.side_effect = [
        _response(200, _gs_response()),
        _response(200, _gs_response(rebuilding=True)),
    ]
    result = await client.brain.set_graph_settings_async(
        "b1",
        GraphSettings(
            source_job_ids=True,
            merge=MergeSettings(scope="within_graph", key_properties=["id"]),
        ),
    )
    calls = mock_aiohttp_session_instance.request.call_args_list
    assert calls[0].args == ("GET", url)
    # merge is sent whole: unset fields keep their current value
    assert calls[1].args == ("PATCH", url)
    assert calls[1].kwargs["json"] == {
        "sourceJobIds": True,
        "merge": {
            **_GRAPH_DEFAULTS["merge"],
            "scope": "within_graph",
            "keyProperties": ["id"],
        },
    }
    assert result.rebuilding is True


@pytest.mark.asyncio
async def test_set_graph_settings_without_merge_does_not_read_first(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    url = f"{client.api_host}/api/v0/brain/b1/settings"
    _set_single(mock_aiohttp_session_instance, 200, _gs_response())
    await client.brain.set_graph_settings_async("b1", GraphSettings(source_files=False))
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "PATCH", url, json={"sourceFiles": False}
    )


@pytest.mark.asyncio
async def test_set_graph_settings_null_resets(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    url = f"{client.api_host}/api/v0/brain/b1/settings"
    current = {
        **_GRAPH_DEFAULTS,
        "merge": {**_GRAPH_DEFAULTS["merge"], "immutableProperties": ["x"]},
    }
    mock_aiohttp_session_instance.request.side_effect = [
        _response(200, _gs_response(current)),
        _response(200, _gs_response()),
    ]
    await client.brain.set_graph_settings_async(
        "b1",
        GraphSettings(
            source_files=None, merge=MergeSettings(immutable_properties=None)
        ),
    )
    # top level: null; inside merge: the server default is sent, never null
    mock_aiohttp_session_instance.request.assert_called_with(
        "PATCH",
        url,
        json={"sourceFiles": None, "merge": _GRAPH_DEFAULTS["merge"]},
    )


@pytest.mark.asyncio
async def test_set_graph_settings_dict_input(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    url = f"{client.api_host}/api/v0/brain/b1/settings"
    request = mock_aiohttp_session_instance.request
    request.side_effect = [
        _response(200, _gs_response()),
        _response(200, _gs_response()),
    ]
    await client.brain.set_graph_settings_async(
        "b1", {"source_files": False, "merge": {"merge_different_types": True}}
    )
    request.assert_called_with(
        "PATCH",
        url,
        json={
            "sourceFiles": False,
            "merge": {**_GRAPH_DEFAULTS["merge"], "mergeDifferentTypes": True},
        },
    )
    request.reset_mock(side_effect=True)
    _set_single(mock_aiohttp_session_instance, 200, _gs_response())
    await client.brain.set_graph_settings_async("b1", {"sourceJobIds": True})
    request.assert_called_once_with("PATCH", url, json={"sourceJobIds": True})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "settings",
    [
        {"merge": {"key_properties": []}},
        {"merge": {"key_properties": ["x"] * 21}},
        {"merge": {"key_properties": ["a" * 501]}},
        {"merge": {"key_properties": [""]}},
        {"merge": {"scope": "other"}},
        {"merge": {"immutable_properties": ["x"] * 21}},
        {"merge": {"immutable_properties": [""]}},
    ],
)
async def test_set_graph_settings_bounds(
    client: PerseusClient, mock_aiohttp_session_instance, settings: dict
) -> None:
    with pytest.raises(ValidationError):
        await client.brain.set_graph_settings_async("b1", settings)
    mock_aiohttp_session_instance.request.assert_not_called()


def test_merge_settings_bounds_ok() -> None:
    MergeSettings(
        key_properties=["x"] * 20, immutable_properties=[], scope="within_graph"
    )


@pytest.mark.asyncio
async def test_set_graph_settings_empty_sends_empty_body(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    url = f"{client.api_host}/api/v0/brain/b1/settings"
    _set_single(mock_aiohttp_session_instance, 200, _gs_response())
    await client.brain.set_graph_settings_async("b1", GraphSettings())
    mock_aiohttp_session_instance.request.assert_called_once_with(
        "PATCH", url, json={}
    )


@pytest.mark.asyncio
async def test_set_graph_settings_403(
    client: PerseusClient, mock_aiohttp_session_instance
) -> None:
    _set_single(mock_aiohttp_session_instance, 403, {"message": "Forbidden"})
    with pytest.raises(APIException) as exc_info:
        await client.brain.set_graph_settings_async(
            "b1", GraphSettings(source_files=False)
        )
    assert exc_info.value.status_code == 403
