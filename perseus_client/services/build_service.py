import asyncio
import logging
import shutil
import tempfile
import os
from typing import Dict, Optional, Any, List, Union, Literal, overload

from ..models import (
    MergeScope,
    KnowledgeGraph,
    FileStatus,
    JobStatus,
    OntologyStatus,
    GeneratedOntology,
    OntologyGenerationJob,
)

# Sentinel to distinguish between "not provided" and "explicitly None"
_NOT_PROVIDED = object()
from .file_service import FileService
from .job_service import JobService
from .ontology_service import OntologyService
from .ttl_service import TTLService
from .cql_service import CQLService
from .neo4j_service import Neo4jService
from .falkordb_service import FalkorDBService
from .spgl_service import SPGLService
from .spanner_graph_service import SpannerGraphService
from .graph_service import GraphService
from .interlink_service import InterlinkService
from .rdflib_service import RDFLibService

logger = logging.getLogger(__name__)

DEFAULT_MAX_CONCURRENCY = 10


class BuildService:
    def __init__(
        self,
        file_service: FileService,
        job_service: JobService,
        ontology_service: OntologyService,
        ttl_service: TTLService,
        cql_service: CQLService,
        neo4j_service: Neo4jService,
        falkordb_service: FalkorDBService,
        graph_service: GraphService,
        interlink_service: InterlinkService,
        rdflib_service: RDFLibService,
        spgl_service: Optional[SPGLService] = None,
        spanner_graph_service: Optional[SpannerGraphService] = None,
    ):
        self._file = file_service
        self._job = job_service
        self._ontology = ontology_service
        self._ttl = ttl_service
        self._cql = cql_service
        self._neo4j = neo4j_service
        self._falkordb = falkordb_service
        self._graph = graph_service
        self._interlink = interlink_service
        self._rdflib = rdflib_service
        self._spgl = spgl_service
        self._spanner_graph = spanner_graph_service

    @overload
    def build_graph(
        self,
        file_paths: List[str],
        ontology_path: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        return_exceptions: Literal[False] = False,
    ) -> List[KnowledgeGraph]: ...

    @overload
    def build_graph(
        self,
        file_paths: List[str],
        ontology_path: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        return_exceptions: Literal[True] = ...,
    ) -> List[Union[KnowledgeGraph, BaseException]]: ...

    def build_graph(
        self,
        file_paths: List[str],
        ontology_path: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        return_exceptions: bool = False,
    ) -> List[Union[KnowledgeGraph, BaseException]]:
        """
        Synchronously processes one or more files by uploading them, optionally with an ontology,
        running jobs, and returning KnowledgeGraph objects.
        See `build_graph_async` for the arguments.
        """
        return self._job._loop.run_until_complete(
            self.build_graph_async(
                file_paths,
                ontology_path,
                refresh_graph,
                metadata,
                base_uri,
                project_id,
                max_concurrency,
                return_exceptions,
            )
        )

    async def _build_single_graph_async(
        self,
        file_path: str,
        ontology_id: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
    ) -> KnowledgeGraph:
        """
        Processes a single file to build a KnowledgeGraph with resilient job handling.
        """
        logger.debug(f"Building graph for file: {file_path}")
        created_file = await self._file.upload_file_async(file_path)
        if created_file.status == FileStatus.PENDING:
            await self._file.wait_for_file_upload_async(created_file.id)

        job_to_run = None
        logger.debug(
            f"Searching for existing job for file_id: {created_file.id}, ontology_id: {ontology_id}"
        )
        latest_job = await self._job.find_latest_job_async(
            file_id=created_file.id, ontology_id=ontology_id
        )

        if latest_job:
            logger.debug(
                f"Found latest job {latest_job.id} with status {latest_job.status}"
            )
            if latest_job.status in [
                JobStatus.PENDING,
                JobStatus.RUNNING,
                JobStatus.STARTING,
                JobStatus.RUNNABLE,
            ]:
                logger.debug(f"Attaching to existing in-progress job: {latest_job.id}")
                job_to_run = latest_job
            elif latest_job.status == JobStatus.SUCCEEDED:
                if refresh_graph:
                    logger.info(
                        f"Job {latest_job.id} already succeeded, but refresh_graph=True, so submitting a new job."
                    )
                else:
                    logger.debug(f"Using existing completed job: {latest_job.id}")
                    job_to_run = latest_job
            elif latest_job.status == JobStatus.FAILED:
                logger.warning(
                    f"Latest job {latest_job.id} failed. Submitting a new job."
                )

        if not job_to_run:
            logger.debug("No suitable existing job found, submitting a new job.")
            job_to_run = await self._job.submit_job_async(
                file_id=created_file.id, ontology_id=ontology_id
            )

        # Update project assignment if project_id was explicitly provided
        if project_id is not _NOT_PROVIDED:
            logger.debug(f"Updating job {job_to_run.id} project to: {project_id}")
            await self._job.update_job_project_async(job_to_run.id, project_id)

        # Wait for the job (either new or pre-existing) to complete
        completed_job = await self._job.run_job_async(job_id=job_to_run.id)

        # Create a temporary directory for job outputs
        output_dir = tempfile.mkdtemp(prefix="perseus-client-")
        try:
            output_path = os.path.join(output_dir, f"{completed_job.id}_output")
            logger.debug(f"Downloading job output to temporary path: {output_path}")

            await self._job.download_job_output_async(completed_job.id, output_path)

            cql_file_path = f"{output_path}.cql"
            ttl_file_path = f"{output_path}.ttl"

            cql_content: Optional[str] = None
            ttl_content: Optional[str] = None

            if metadata:
                logger.debug(f"Applying metadata: {metadata}")
                if os.path.exists(ttl_file_path):
                    with open(ttl_file_path, "r", encoding="utf-8") as f:
                        ttl_content = f.read()
                    modified_ttl = self._ttl.add_metadata_to_ttl(ttl_content, metadata)
                    with open(ttl_file_path, "w", encoding="utf-8") as f:
                        f.write(modified_ttl)
                    ttl_content = modified_ttl
                    logger.debug("Successfully applied metadata to TTL content.")

                if os.path.exists(cql_file_path):
                    with open(cql_file_path, "r", encoding="utf-8") as f:
                        cql_content = f.read()
                    cql_content = self._cql.add_metadata_to_cql(cql_content, metadata)
                    with open(cql_file_path, "w", encoding="utf-8") as f:
                        f.write(cql_content)
                    logger.debug("Successfully applied metadata to CQL content.")

            if os.path.exists(cql_file_path) and cql_content is None:
                with open(cql_file_path, "r", encoding="utf-8") as f:
                    cql_content = f.read()

            if os.path.exists(ttl_file_path):
                logger.debug(
                    f"TTL file found at {ttl_file_path}, parsing to KnowledgeGraph."
                )
                if ttl_content is None:
                    with open(ttl_file_path, "r", encoding="utf-8") as f:
                        ttl_content = f.read()

                kg = self._ttl.parse_ttl_to_knowledge_graph(ttl_content)
                kg.ttl_content = ttl_content
                kg.cql_content = cql_content
            else:
                logger.warning(
                    f"TTL file not found at {ttl_file_path}. Returning empty KnowledgeGraph."
                )
                # Create an empty graph but still attach content if available
                kg = KnowledgeGraph(cql_content=cql_content)
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

        if base_uri:
            logger.debug(f"Rebasing knowledge graph to base URI: {base_uri}")
            PLACEHOLDER = "http://example.org/data/"

            def rebase(uri: str) -> str:
                if uri and uri.startswith(PLACEHOLDER):
                    return base_uri + uri[len(PLACEHOLDER) :]
                return uri

            uri_map = {e.uri: rebase(e.uri) for e in kg.entities}

            for entity in kg.entities:
                entity.uri = uri_map.get(entity.uri, entity.uri)

            for relation in kg.relations:
                relation.source_uri = uri_map.get(
                    relation.source_uri, relation.source_uri
                )
                relation.target_uri = uri_map.get(
                    relation.target_uri, relation.target_uri
                )

        kg.ttl_content = self._ttl.to_ttl(kg)
        kg.cql_content = self._cql.to_cql(kg)

        # Inject services into the created KnowledgeGraph instance
        logger.debug("Injecting services into KnowledgeGraph instance.")
        kg._ttl_service = self._ttl
        kg._cql_service = self._cql
        kg._neo4j_service = self._neo4j
        kg._falkordb_service = self._falkordb
        kg._spgl_service = self._spgl
        kg._spanner_graph_service = self._spanner_graph
        kg._graph_service = self._graph
        kg._interlink_service = self._interlink
        kg._rdflib_service = self._rdflib

        return kg

    @overload
    async def build_graph_async(
        self,
        file_paths: List[str],
        ontology_path: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        return_exceptions: Literal[False] = False,
    ) -> List[KnowledgeGraph]: ...

    @overload
    async def build_graph_async(
        self,
        file_paths: List[str],
        ontology_path: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        return_exceptions: Literal[True] = ...,
    ) -> List[Union[KnowledgeGraph, BaseException]]: ...

    async def build_graph_async(
        self,
        file_paths: List[str],
        ontology_path: Optional[str] = None,
        refresh_graph: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
        base_uri: Optional[str] = None,
        project_id = _NOT_PROVIDED,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        return_exceptions: bool = False,
    ) -> List[Union[KnowledgeGraph, BaseException]]:
        """
        Processes one or more files by uploading them, optionally with an ontology,
        running jobs, and returning KnowledgeGraph objects.
        Args:
            file_paths: A list of file paths to process.
            ontology_path: The path to the ontology file to use for all files.
            refresh_graph: Whether to force new jobs to be created (refresh the graph).
            metadata: A dictionary of metadata to add to all nodes and relationships.
            base_uri: The base URI to use for rebasing entity and relation IRIs.
            project_id: The project ID to assign to jobs. Pass explicit None to unassign.
                       If not provided, job's project assignment remains unchanged.
            max_concurrency: The maximum number of files processed at the same time
                (upload, job and download). Must be at least 1.
            return_exceptions: If False, the first failure cancels the remaining files
                and is re-raised. If True, every file is processed and the result list
                holds either a KnowledgeGraph or the exception for each input.
        Returns:
            A list with one entry per input file, in input order.
        """
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1.")

        created_ontology_id = None
        if ontology_path:
            logger.debug(f"Using ontology from path: {ontology_path}")
            # This part still runs sequentially as the ontology is shared
            created_ontology = await self._ontology.upload_ontology_async(ontology_path)
            if created_ontology.status == OntologyStatus.PENDING:
                # A single spinner for the ontology upload
                await self._ontology.wait_for_ontology_upload_async(created_ontology.id)
            created_ontology_id = created_ontology.id
            logger.debug(f"Using ontology_id: {created_ontology_id}")

        semaphore = asyncio.Semaphore(max_concurrency)

        async def bounded(path: str) -> KnowledgeGraph:
            async with semaphore:
                return await self._build_single_graph_async(
                    file_path=path,
                    ontology_id=created_ontology_id,
                    refresh_graph=refresh_graph,
                    metadata=metadata,
                    base_uri=base_uri,
                    project_id=project_id,
                )

        logger.debug(
            f"Processing {len(file_paths)} file(s), {max_concurrency} at a time..."
        )

        tasks = [asyncio.ensure_future(bounded(path)) for path in file_paths]
        try:
            results = await asyncio.gather(*tasks, return_exceptions=return_exceptions)
        except BaseException:
            # gather doesn't cancel the other tasks on failure (asyncio.TaskGroup
            # would, but requires Python 3.11).
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

        logger.info("All files processed.")
        return results

    def generate_ontology(
        self,
        file_paths: List[str],
        usecase: str,
        languages: List[str],
        refresh_ontology: bool = False,
        ontology_name: Optional[str] = None,
        project_id: Optional[str] = None,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        timeout: int = 3600,
    ) -> GeneratedOntology:
        """
        Synchronously generates an ontology from one or more files.
        See `generate_ontology_async` for the arguments.
        """
        return self._job._loop.run_until_complete(
            self.generate_ontology_async(
                file_paths,
                usecase,
                languages,
                refresh_ontology,
                ontology_name,
                project_id,
                max_concurrency,
                timeout,
            )
        )

    async def _find_reusable_generation_async(
        self, file_ids: List[str], usecase: str, languages: List[str]
    ) -> Optional[OntologyGenerationJob]:
        """
        The latest generation on the same files, usecase and languages that is
        still running or succeeded and whose ontology still exists, if any.
        """
        jobs = [
            job
            for job in await self._job.find_ontology_generation_jobs_async(
                file_ids, usecase, languages
            )
            if not job.stopped and job.status != JobStatus.FAILED
        ]
        if not jobs:
            return None
        ontologies = await self._ontology.find_ontologies_async(
            generation_job_ids=[job.id for job in jobs]
        )
        by_job = {
            ontology.generation_job_id: ontology
            for ontology in ontologies
            if ontology.status != OntologyStatus.FAILED
        }
        for job in jobs:
            if job.id in by_job:
                return OntologyGenerationJob(job=job, ontology_id=by_job[job.id].id)
        return None

    async def generate_ontology_async(
        self,
        file_paths: List[str],
        usecase: str,
        languages: List[str],
        refresh_ontology: bool = False,
        ontology_name: Optional[str] = None,
        project_id: Optional[str] = None,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        timeout: int = 3600,
    ) -> GeneratedOntology:
        """
        Uploads the files, runs an ontology generation job on all of them and
        returns the generated ontology.
        Args:
            file_paths: The files to generate the ontology from. They are used together
                to produce a single ontology.
            usecase: A description of what the ontology will be used for. It guides
                which concepts and relations the ontology covers.
            languages: Language codes of the ontology labels, e.g. ["en", "fr"].
            refresh_ontology: Whether to force a new generation job. By default, the
                latest generation run on the same files, usecase and languages is
                reused (waited for when still running), unless it failed, was stopped
                or its ontology was deleted. The generation uses an LLM, so a new job
                can give a different ontology.
            ontology_name: Name of the generated ontology. The API picks one if omitted.
                Ignored when an earlier generation is reused.
            project_id: The project to assign the job to.
            max_concurrency: The maximum number of files uploaded at the same time.
                Must be at least 1.
            timeout: Wall-clock limit in seconds for the generation job.
        Returns:
            The generated ontology, with its TTL content.
        """
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1.")
        if not file_paths:
            raise ValueError("At least one file is required to generate an ontology.")

        semaphore = asyncio.Semaphore(max_concurrency)

        async def upload(path: str) -> str:
            async with semaphore:
                created_file = await self._file.upload_file_async(path)
                if created_file.status == FileStatus.PENDING:
                    await self._file.wait_for_file_upload_async(created_file.id)
                return created_file.id

        logger.debug(f"Uploading {len(file_paths)} file(s) for ontology generation...")
        file_ids = list(await asyncio.gather(*(upload(path) for path in file_paths)))

        submitted = (
            None
            if refresh_ontology
            else await self._find_reusable_generation_async(
                file_ids, usecase, languages
            )
        )
        if submitted:
            logger.info(
                f"Reusing ontology generation job {submitted.job.id} "
                f"(ontology {submitted.ontology_id}); pass refresh_ontology=True "
                "to generate a new one."
            )
            if project_id:
                await self._job.update_job_project_async(submitted.job.id, project_id)
        else:
            submitted = await self._job.submit_ontology_generation_job_async(
                file_ids=file_ids,
                usecase=usecase,
                languages=languages,
                ontology_name=ontology_name,
                project_id=project_id,
            )
        await self._job.run_job_async(job_id=submitted.job.id, timeout=timeout)

        # The worker marks the ontology as uploaded once its content is stored.
        ontology = await self._ontology.wait_for_ontology_upload_async(
            submitted.ontology_id
        )

        output_dir = tempfile.mkdtemp(prefix="perseus-client-")
        try:
            output_path = await self._ontology.download_ontology_async(
                ontology.id, os.path.join(output_dir, f"{ontology.id}.ttl")
            )
            with open(output_path, "r", encoding="utf-8") as f:
                ttl_content = f.read()
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

        logger.info(f"Ontology {ontology.name} generated successfully.")
        return GeneratedOntology(
            id=ontology.id,
            name=ontology.name,
            job_id=submitted.job.id,
            ttl_content=ttl_content,
        )

    def enrich_ontology(
        self,
        ontology_id: str,
        source_ontology_id: str,
        ontology_name: Optional[str] = None,
        commit_message: Optional[str] = None,
        project_id: Optional[str] = None,
        timeout: int = 3600,
    ) -> GeneratedOntology:
        """
        Synchronously enriches an ontology. See `enrich_ontology_async`.
        """
        return self._job._loop.run_until_complete(
            self.enrich_ontology_async(
                ontology_id,
                source_ontology_id,
                ontology_name,
                commit_message,
                project_id,
                timeout,
            )
        )

    async def enrich_ontology_async(
        self,
        ontology_id: str,
        source_ontology_id: str,
        ontology_name: Optional[str] = None,
        commit_message: Optional[str] = None,
        project_id: Optional[str] = None,
        timeout: int = 3600,
    ) -> GeneratedOntology:
        """
        Enriches an existing ontology with the content of another one and returns
        the enriched ontology as a new ontology. Both must already exist in the workspace.
        Args:
            ontology_id: ID of the base ontology to enrich.
            source_ontology_id: ID of the ontology whose content enriches the base one.
            ontology_name: Name of the enriched ontology. Defaults to the base name
                with an "-enriched" suffix.
            commit_message: Version message of the enriched ontology.
            project_id: The project to assign the job to.
            timeout: Wall-clock limit in seconds for the enrichment job.
        Returns:
            The enriched ontology, with its TTL content.
        """
        submitted = await self._job.submit_ontology_enrichment_job_async(
            ontology_id=ontology_id,
            source_ontology_id=source_ontology_id,
            ontology_name=ontology_name,
            commit_message=commit_message,
            project_id=project_id,
        )
        await self._job.run_job_async(job_id=submitted.job.id, timeout=timeout)

        # The files-bucket upload event marks the ontology as uploaded once the result is copied.
        ontology = await self._ontology.wait_for_ontology_upload_async(
            submitted.ontology_id
        )

        output_dir = tempfile.mkdtemp(prefix="perseus-client-")
        try:
            output_path = await self._ontology.download_ontology_async(
                ontology.id, os.path.join(output_dir, f"{ontology.id}.ttl")
            )
            with open(output_path, "r", encoding="utf-8") as f:
                ttl_content = f.read()
        finally:
            shutil.rmtree(output_dir, ignore_errors=True)

        logger.info(f"Ontology {ontology.name} enriched successfully.")
        return GeneratedOntology(
            id=ontology.id,
            name=ontology.name,
            job_id=submitted.job.id,
            ttl_content=ttl_content,
        )

    async def interlink_async(
        self,
        kbs: List[KnowledgeGraph],
        interlinking_key_uris: List[str],
        immutable_properties: Optional[List[str]],
        merge_properties_on_conflict: bool,
        merge_scope: MergeScope = "all",
    ) -> KnowledgeGraph:
        """
        Asynchronously merges multiple KnowledgeGraph objects into a single one.
        """
        if not kbs:
            return KnowledgeGraph()

        # Call the graph service's interlink method
        merged_kg = self._interlink.interlink(
            kbs,
            interlinking_key_uris,
            immutable_properties,
            merge_properties_on_conflict,
            merge_scope=merge_scope,
        )

        # Inject services into the newly created graph
        merged_kg._ttl_service = self._ttl
        merged_kg._cql_service = self._cql
        merged_kg._neo4j_service = self._neo4j
        merged_kg._falkordb_service = self._falkordb
        merged_kg._spgl_service = self._spgl
        merged_kg._spanner_graph_service = self._spanner_graph
        merged_kg._graph_service = self._graph
        merged_kg._interlink_service = self._interlink
        merged_kg.ttl_content = merged_kg.to_ttl()
        merged_kg.cql_content = merged_kg.to_cql()

        return merged_kg
