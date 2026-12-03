import asyncio
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from perseus_client.models import FileStatus, JobStatus, KnowledgeGraph
from perseus_client.services.build_service import (
    BuildService,
    DEFAULT_MAX_CONCURRENCY,
)
from perseus_client.services.cql_service import CQLService
from perseus_client.services.ttl_service import TTLService


def make_build_service(**overrides) -> BuildService:
    services = dict(
        file_service=MagicMock(),
        job_service=MagicMock(),
        ontology_service=MagicMock(),
        ttl_service=TTLService(),
        cql_service=CQLService(),
        neo4j_service=MagicMock(),
        falkordb_service=MagicMock(),
        graph_service=MagicMock(),
        interlink_service=MagicMock(),
        rdflib_service=MagicMock(),
    )
    services.update(overrides)
    return BuildService(**services)


class ConcurrencyTracker:
    """Stands in for `_build_single_graph_async` and records peak concurrency."""

    def __init__(self, fail_on=None, delay=0.01):
        self.running = 0
        self.peak = 0
        self.started = []
        self.completed = []
        self.cancelled = []
        self.fail_on = fail_on
        self.delay = delay

    async def __call__(self, file_path, **kwargs):
        self.started.append(file_path)
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            if file_path == self.fail_on:
                raise RuntimeError(f"failed: {file_path}")
            await asyncio.sleep(self.delay)
            self.completed.append(file_path)
            return KnowledgeGraph(cql_content=file_path)
        except asyncio.CancelledError:
            self.cancelled.append(file_path)
            raise
        finally:
            self.running -= 1


@pytest.mark.asyncio
async def test_build_graph_async_respects_max_concurrency():
    service = make_build_service()
    tracker = ConcurrencyTracker()
    service._build_single_graph_async = tracker
    paths = [f"file_{i}.txt" for i in range(50)]

    results = await service.build_graph_async(paths, max_concurrency=5)

    assert tracker.peak == 5
    assert [kg.cql_content for kg in results] == paths


@pytest.mark.asyncio
async def test_build_graph_async_default_concurrency_is_bounded():
    service = make_build_service()
    tracker = ConcurrencyTracker()
    service._build_single_graph_async = tracker
    paths = [f"file_{i}.txt" for i in range(DEFAULT_MAX_CONCURRENCY * 3)]

    await service.build_graph_async(paths)

    assert tracker.peak == DEFAULT_MAX_CONCURRENCY


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [0, -1])
async def test_build_graph_async_rejects_invalid_max_concurrency(value):
    service = make_build_service()
    service._build_single_graph_async = AsyncMock()

    with pytest.raises(ValueError):
        await service.build_graph_async(["a.txt"], max_concurrency=value)
    service._build_single_graph_async.assert_not_called()


@pytest.mark.asyncio
async def test_build_graph_async_fail_fast_cancels_remaining():
    service = make_build_service()
    tracker = ConcurrencyTracker(fail_on="file_1.txt", delay=1)
    service._build_single_graph_async = tracker
    paths = [f"file_{i}.txt" for i in range(6)]

    with pytest.raises(RuntimeError, match="file_1.txt"):
        await service.build_graph_async(paths, max_concurrency=3)

    # Everything that started (other than the failing file) was cancelled, nothing
    # completed, and files beyond the concurrency window never started.
    assert tracker.completed == []
    assert sorted(tracker.cancelled) == sorted(set(tracker.started) - {"file_1.txt"})
    assert len(tracker.started) < len(paths)
    assert tracker.running == 0
    pending = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    assert pending == []


@pytest.mark.asyncio
async def test_build_graph_async_return_exceptions_keeps_partial_results():
    service = make_build_service()
    tracker = ConcurrencyTracker(fail_on="file_2.txt")
    service._build_single_graph_async = tracker
    paths = [f"file_{i}.txt" for i in range(5)]

    results = await service.build_graph_async(
        paths, max_concurrency=2, return_exceptions=True
    )

    assert len(results) == 5
    assert isinstance(results[2], RuntimeError)
    for i in [0, 1, 3, 4]:
        assert isinstance(results[i], KnowledgeGraph)
        assert results[i].cql_content == paths[i]
    assert tracker.cancelled == []


def make_single_graph_service(download_side_effect):
    file_service = MagicMock()
    file_service.upload_file_async = AsyncMock(
        return_value=SimpleNamespace(id="file1", status=FileStatus.UPLOADED)
    )
    job = SimpleNamespace(id="job1", status=JobStatus.SUCCEEDED)
    job_service = MagicMock()
    job_service.find_latest_job_async = AsyncMock(return_value=None)
    job_service.submit_job_async = AsyncMock(return_value=job)
    job_service.run_job_async = AsyncMock(return_value=job)
    job_service.download_job_output_async = AsyncMock(
        side_effect=download_side_effect
    )
    return make_build_service(file_service=file_service, job_service=job_service)


@pytest.mark.asyncio
async def test_build_single_graph_removes_temp_dir_on_success():
    output_paths = []

    async def download(job_id, output_path):
        output_paths.append(output_path)
        with open(f"{output_path}.cql", "w", encoding="utf-8") as f:
            f.write("CREATE (n)")
        return output_path

    service = make_single_graph_service(download)

    kg = await service._build_single_graph_async("doc.txt")

    assert isinstance(kg, KnowledgeGraph)
    output_dir = os.path.dirname(output_paths[0])
    assert not os.path.exists(output_dir)


@pytest.mark.asyncio
async def test_build_single_graph_removes_temp_dir_on_error():
    output_paths = []

    async def download(job_id, output_path):
        output_paths.append(output_path)
        with open(f"{output_path}.ttl", "w", encoding="utf-8") as f:
            f.write("partial")
        raise RuntimeError("download failed")

    service = make_single_graph_service(download)

    with pytest.raises(RuntimeError, match="download failed"):
        await service._build_single_graph_async("doc.txt")

    output_dir = os.path.dirname(output_paths[0])
    assert not os.path.exists(output_dir)


def make_ontology_generation_service(download, file_status=FileStatus.UPLOADED):
    from perseus_client.models import (
        File,
        Job,
        Ontology,
        OntologyGenerationJob,
        OntologyStatus,
    )
    from datetime import datetime

    uploaded = iter(range(100))

    async def upload_file(path):
        return File(
            id=f"file{next(uploaded)}",
            name=os.path.basename(path),
            status=file_status,
            created_at=datetime.now(),
        )

    file_service = MagicMock()
    file_service.upload_file_async = AsyncMock(side_effect=upload_file)
    file_service.wait_for_file_upload_async = AsyncMock()

    job_service = MagicMock()
    job_service.find_ontology_generation_jobs_async = AsyncMock(return_value=[])
    job_service.update_job_project_async = AsyncMock()
    job_service.submit_ontology_generation_job_async = AsyncMock(
        return_value=OntologyGenerationJob(
            job=Job(id="job1", status=JobStatus.PENDING), ontology_id="onto1"
        )
    )
    job_service.run_job_async = AsyncMock(
        return_value=Job(id="job1", status=JobStatus.SUCCEEDED)
    )

    ontology_service = MagicMock()
    ontology_service.wait_for_ontology_upload_async = AsyncMock(
        return_value=Ontology(
            id="onto1",
            name="suppliers.ttl",
            status=OntologyStatus.UPLOADED,
            created_at=datetime.now(),
        )
    )
    ontology_service.download_ontology_async = AsyncMock(side_effect=download)

    return make_build_service(
        file_service=file_service,
        job_service=job_service,
        ontology_service=ontology_service,
    )


@pytest.mark.asyncio
async def test_generate_ontology_async():
    output_paths = []

    async def download(ontology_id, output_path):
        output_paths.append(output_path)
        with open(output_path, "w", encoding="utf-8") as f:
            f.write("@prefix ex: <http://example.org/> .")
        return output_path

    service = make_ontology_generation_service(download)

    result = await service.generate_ontology_async(
        file_paths=["a.txt", "b.txt"],
        usecase="Track suppliers",
        languages=["en"],
        ontology_name="suppliers",
        project_id="project1",
        timeout=60,
    )

    assert result.id == "onto1"
    assert result.name == "suppliers.ttl"
    assert result.job_id == "job1"
    assert result.ttl_content == "@prefix ex: <http://example.org/> ."
    service._job.submit_ontology_generation_job_async.assert_awaited_once_with(
        file_ids=["file0", "file1"],
        usecase="Track suppliers",
        languages=["en"],
        ontology_name="suppliers",
        project_id="project1",
    )
    service._job.run_job_async.assert_awaited_once_with(job_id="job1", timeout=60)
    service._ontology.wait_for_ontology_upload_async.assert_awaited_once_with("onto1")
    service._file.wait_for_file_upload_async.assert_not_called()
    assert not os.path.exists(os.path.dirname(output_paths[0]))


@pytest.mark.asyncio
async def test_generate_ontology_async_waits_for_pending_files():
    async def download(ontology_id, output_path):
        with open(output_path, "w", encoding="utf-8") as f:
            f.write("")
        return output_path

    service = make_ontology_generation_service(download, file_status=FileStatus.PENDING)

    await service.generate_ontology_async(
        file_paths=["a.txt"], usecase="usecase", languages=["en"]
    )

    service._file.wait_for_file_upload_async.assert_awaited_once_with("file0")


@pytest.mark.asyncio
async def test_generate_ontology_async_removes_temp_dir_on_error():
    output_paths = []

    async def download(ontology_id, output_path):
        output_paths.append(output_path)
        raise RuntimeError("download failed")

    service = make_ontology_generation_service(download)

    with pytest.raises(RuntimeError, match="download failed"):
        await service.generate_ontology_async(
            file_paths=["a.txt"], usecase="usecase", languages=["en"]
        )

    assert not os.path.exists(os.path.dirname(output_paths[0]))


@pytest.mark.asyncio
async def test_generate_ontology_async_stops_when_job_fails():
    from perseus_client.exceptions import PerseusException

    async def download(ontology_id, output_path):
        return output_path

    service = make_ontology_generation_service(download)
    service._job.run_job_async.side_effect = PerseusException("Job job1 failed.")

    with pytest.raises(PerseusException, match="failed"):
        await service.generate_ontology_async(
            file_paths=["a.txt"], usecase="usecase", languages=["en"]
        )

    service._ontology.download_ontology_async.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("kwargs", [{"file_paths": []}, {"max_concurrency": 0}])
async def test_generate_ontology_async_rejects_invalid_input(kwargs):
    service = make_build_service()
    args = {"file_paths": ["a.txt"], "usecase": "usecase", "languages": ["en"]}
    args.update(kwargs)

    with pytest.raises(ValueError):
        await service.generate_ontology_async(**args)


def write_empty_ttl(ontology_id, output_path):
    with open(output_path, "w", encoding="utf-8") as f:
        f.write("")
    return output_path


async def _empty_download(ontology_id, output_path):
    return write_empty_ttl(ontology_id, output_path)


def _previous(job_id, status=JobStatus.SUCCEEDED, stopped=False):
    from perseus_client.models import Job

    return Job(id=job_id, status=status, stopped=stopped)


def _generated(ontology_id, job_id, status=None):
    from datetime import datetime
    from perseus_client.models import Ontology, OntologyStatus

    return Ontology(
        id=ontology_id,
        name=f"{ontology_id}.ttl",
        status=status or OntologyStatus.UPLOADED,
        created_at=datetime.now(),
        generation_job_id=job_id,
    )


@pytest.mark.asyncio
async def test_generate_ontology_async_reuses_the_same_generation():
    service = make_ontology_generation_service(_empty_download)
    service._job.find_ontology_generation_jobs_async.return_value = [
        _previous("previous-job")
    ]
    service._ontology.find_ontologies_async = AsyncMock(
        return_value=[_generated("previous-onto", "previous-job")]
    )

    result = await service.generate_ontology_async(
        file_paths=["a.txt", "b.txt"],
        usecase="Track suppliers",
        languages=["en", "fr"],
        project_id="project1",
    )

    assert result.job_id == "previous-job"
    service._job.find_ontology_generation_jobs_async.assert_awaited_once_with(
        ["file0", "file1"], "Track suppliers", ["en", "fr"]
    )
    service._ontology.find_ontologies_async.assert_awaited_once_with(
        generation_job_ids=["previous-job"]
    )
    service._job.submit_ontology_generation_job_async.assert_not_called()
    service._job.update_job_project_async.assert_awaited_once_with(
        "previous-job", "project1"
    )
    service._job.run_job_async.assert_awaited_once_with(
        job_id="previous-job", timeout=3600
    )
    service._ontology.wait_for_ontology_upload_async.assert_awaited_once_with(
        "previous-onto"
    )


@pytest.mark.asyncio
async def test_generate_ontology_async_refresh_ontology_submits_a_new_job():
    service = make_ontology_generation_service(_empty_download)
    service._job.find_ontology_generation_jobs_async.return_value = [
        _previous("previous-job")
    ]

    result = await service.generate_ontology_async(
        file_paths=["a.txt"],
        usecase="usecase",
        languages=["en"],
        refresh_ontology=True,
    )

    assert result.job_id == "job1"
    service._job.find_ontology_generation_jobs_async.assert_not_called()
    service._job.submit_ontology_generation_job_async.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "job",
    [
        _previous("previous-job", status=JobStatus.FAILED),
        _previous("previous-job", stopped=True),
    ],
)
async def test_generate_ontology_async_skips_failed_or_stopped_generations(job):
    service = make_ontology_generation_service(_empty_download)
    service._job.find_ontology_generation_jobs_async.return_value = [job]
    service._ontology.find_ontologies_async = AsyncMock()

    result = await service.generate_ontology_async(
        file_paths=["a.txt"], usecase="usecase", languages=["en"]
    )

    assert result.job_id == "job1"
    service._ontology.find_ontologies_async.assert_not_called()
    service._job.submit_ontology_generation_job_async.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("ontologies", [[], "failed"])
async def test_generate_ontology_async_submits_when_the_ontology_is_gone(ontologies):
    from perseus_client.models import OntologyStatus

    service = make_ontology_generation_service(_empty_download)
    service._job.find_ontology_generation_jobs_async.return_value = [
        _previous("previous-job")
    ]
    service._ontology.find_ontologies_async = AsyncMock(
        return_value=(
            [_generated("previous-onto", "previous-job", OntologyStatus.FAILED)]
            if ontologies == "failed"
            else ontologies
        )
    )

    result = await service.generate_ontology_async(
        file_paths=["a.txt"], usecase="usecase", languages=["en"]
    )

    assert result.job_id == "job1"
    service._job.submit_ontology_generation_job_async.assert_awaited_once()


@pytest.mark.asyncio
async def test_generate_ontology_async_reuses_the_newest_match_with_an_ontology():
    service = make_ontology_generation_service(_empty_download)
    service._job.find_ontology_generation_jobs_async.return_value = [
        _previous("newest", status=JobStatus.RUNNING),
        _previous("older"),
    ]
    service._ontology.find_ontologies_async = AsyncMock(
        return_value=[_generated("older-onto", "older")]
    )

    result = await service.generate_ontology_async(
        file_paths=["a.txt"], usecase="usecase", languages=["en"]
    )

    assert result.job_id == "older"
    service._ontology.wait_for_ontology_upload_async.assert_awaited_once_with(
        "older-onto"
    )


def test_generated_ontology_save_ttl(tmp_path):
    from perseus_client.models import GeneratedOntology

    onto = GeneratedOntology(id="o", name="o.ttl", job_id="j", ttl_content="ttl")
    path = tmp_path / "nested" / "o.ttl"

    onto.save_ttl(str(path))

    assert path.read_text(encoding="utf-8") == "ttl"
    assert onto.to_ttl() == "ttl"
