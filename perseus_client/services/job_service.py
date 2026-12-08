import os
import unicodedata
from time import time
from typing import Any, Dict, List, Optional, cast
import aiohttp
import logging
import asyncio
import ssl
import certifi

from .base_service import BaseService
from ..models import Job, JobStatus, JobType, OntologyGenerationJob
from ..exceptions import PerseusException

logger = logging.getLogger(__name__)


class JobService(BaseService):
    def __init__(self, session, api_host, loop, transfer_session=None):
        super().__init__(session, api_host, loop, transfer_session)

    def submit_job(self, file_id: str, ontology_id: Optional[str] = None) -> Job:
        return self._loop.run_until_complete(
            self.submit_job_async(file_id, ontology_id)
        )

    def submit_ontology_generation_job(
        self,
        file_ids: List[str],
        usecase: str,
        languages: List[str],
        ontology_name: Optional[str] = None,
        project_id: Optional[str] = None,
    ) -> OntologyGenerationJob:
        return self._loop.run_until_complete(
            self.submit_ontology_generation_job_async(
                file_ids, usecase, languages, ontology_name, project_id
            )
        )

    def find_jobs(self, ids: List[str]) -> List[Job]:
        return self._loop.run_until_complete(self.find_jobs_async(ids))

    def find_job(self, id: str) -> Optional[Job]:
        return self._loop.run_until_complete(self.find_job_async(id))

    def find_latest_succeeded_job(
        self, file_id: str, ontology_id: Optional[str] = None
    ) -> Optional[Job]:
        return self._loop.run_until_complete(
            self.find_latest_succeeded_job_async(file_id, ontology_id)
        )

    def find_latest_job(
        self, file_id: str, ontology_id: Optional[str] = None
    ) -> Optional[Job]:
        return self._loop.run_until_complete(
            self.find_latest_job_async(file_id, ontology_id)
        )

    def download_job_output(
        self, job_id: str, output_path: Optional[str] = None
    ) -> str:
        return self._loop.run_until_complete(
            self.download_job_output_async(job_id, output_path)
        )

    def run_job(
        self,
        job_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> Job:
        return self._loop.run_until_complete(
            self.run_job_async(job_id, polling_interval, timeout)
        )

    def update_job_project(self, job_id: str, project_id: Optional[str]) -> None:
        return self._loop.run_until_complete(
            self.update_job_project_async(job_id, project_id)
        )

    async def submit_job_async(
        self, file_id: str, ontology_id: Optional[str] = None
    ) -> Job:
        """
        Asynchronously submits a job for processing.
        """
        logger.debug(
            f"Submitting job for file_id: {file_id}, ontology_id: {ontology_id}"
        )
        response = await self._request(
            "POST",
            "/api/v0/job/submit",
            json={"fileId": file_id, "ontologyId": ontology_id},
        )
        job_data = response["job"]
        job = Job(id=job_data["id"], status=job_data["status"])
        logger.debug(f"Successfully submitted job with ID: {job.id}")
        return job

    async def submit_ontology_generation_job_async(
        self,
        file_ids: List[str],
        usecase: str,
        languages: List[str],
        ontology_name: Optional[str] = None,
        project_id: Optional[str] = None,
    ) -> OntologyGenerationJob:
        """
        Asynchronously submits a job that generates an ontology from uploaded files.

        Args:
            file_ids: IDs of uploaded files to generate the ontology from.
            usecase: A description of what the ontology will be used for.
            languages: Language codes of the ontology labels, e.g. ["en", "fr"].
            ontology_name: Name of the generated ontology. The API picks one if omitted.
            project_id: The project to assign the job to.
        Returns:
            The submitted job and the ID of the ontology it will produce.
        """
        if not file_ids:
            raise PerseusException("At least one file is required to generate an ontology.")
        if not usecase or not usecase.strip():
            raise PerseusException("A usecase is required to generate an ontology.")
        if not languages:
            raise PerseusException("At least one language is required to generate an ontology.")

        payload: Dict[str, Any] = {
            "type": JobType.ONTOLOGY_GENERATION.value,
            "fileIds": file_ids,
            "usecase": usecase,
            "languages": languages,
        }
        if ontology_name:
            payload["ontologyName"] = ontology_name
        if project_id:
            payload["projectId"] = project_id

        logger.debug(f"Submitting ontology generation job for file_ids: {file_ids}")
        response = await self._request("POST", "/api/v0/job/submit", json=payload)
        job_data = response["job"]
        result = OntologyGenerationJob(
            job=Job(id=job_data["id"], status=job_data["status"]),
            ontology_id=response["generationOntologyId"],
        )
        logger.debug(
            f"Submitted ontology generation job {result.job.id} "
            f"for ontology {result.ontology_id}"
        )
        return result

    async def submit_ontology_enrichment_job_async(
        self,
        ontology_id: str,
        source_ontology_id: str,
        ontology_name: Optional[str] = None,
        commit_message: Optional[str] = None,
        project_id: Optional[str] = None,
    ) -> OntologyGenerationJob:
        """
        Asynchronously submits a job that enriches an ontology with another one.

        Args:
            ontology_id: ID of the base ontology to enrich.
            source_ontology_id: ID of the ontology whose content enriches the base one.
            ontology_name: Name of the enriched ontology. Defaults to the base name
                with an "-enriched" suffix.
            commit_message: Version message of the enriched ontology.
            project_id: The project to assign the job to.
        Returns:
            The submitted job and the ID of the enriched ontology it will produce.
        """
        if not ontology_id or not source_ontology_id:
            raise PerseusException(
                "Both ontology_id and source_ontology_id are required to enrich an ontology."
            )
        if ontology_id == source_ontology_id:
            raise PerseusException("An ontology cannot be enriched with itself.")

        payload: Dict[str, Any] = {
            "type": JobType.ONTOLOGY_ENRICHMENT.value,
            "ontologyId": ontology_id,
            "sourceOntologyId": source_ontology_id,
        }
        if ontology_name:
            payload["ontologyName"] = ontology_name
        if commit_message:
            payload["commitMessage"] = commit_message
        if project_id:
            payload["projectId"] = project_id

        logger.debug(f"Submitting enrichment job: {ontology_id} <- {source_ontology_id}")
        response = await self._request("POST", "/api/v0/job/submit", json=payload)
        job_data = response["job"]
        return OntologyGenerationJob(
            job=Job(id=job_data["id"], status=job_data["status"]),
            ontology_id=response["generationOntologyId"],
        )

    async def update_job_project_async(
        self, job_id: str, project_id: Optional[str]
    ) -> None:
        """
        Asynchronously updates the project ID for an existing job.

        Args:
            job_id: The ID of the job to update.
            project_id: The project ID to assign, or None to remove project assignment.
        """
        logger.debug(f"Updating job {job_id} project to: {project_id}")
        await self._request(
            "PATCH",
            f"/api/v0/job/{job_id}/project",
            json={"projectId": project_id},
        )
        logger.debug(f"Successfully updated project for job {job_id}")

    async def find_jobs_async(self, ids: List[str]) -> List[Job]:
        """
        Asynchronously finds one or more jobs by their IDs.
        """
        logger.debug(f"Finding jobs with IDs: {ids}")
        response = await self._request("POST", "/api/v0/job/find", json={"ids": ids})
        jobs = [Job(id=job["id"], status=job["status"]) for job in response["jobs"]]
        logger.debug(f"Found {len(jobs)} jobs.")
        return jobs

    async def find_job_async(self, id: str) -> Optional[Job]:
        """
        Asynchronously finds a job by its ID.
        """
        logger.debug(f"Finding job with ID: {id}")
        jobs = await self.find_jobs_async(ids=[id])
        if not jobs:
            logger.debug(f"Job with ID: {id} not found.")
            return None
        return jobs[0]

    async def find_latest_succeeded_job_async(
        self, file_id: str, ontology_id: Optional[str] = None
    ) -> Optional[Job]:
        """
        Asynchronously finds the latest succeeded job by its file_id.
        """
        logger.debug(
            f"Finding latest succeeded job for file_id: {file_id}, ontology_id: {ontology_id}"
        )
        payload: Dict[str, Any] = {"fileId": file_id, "status": JobStatus.SUCCEEDED}
        if ontology_id:
            payload["ontologyIds"] = [ontology_id]
        else:
            payload["ontologyId"] = None
        response = await self._request(
            "POST",
            "/api/v0/job/find",
            params={
                "limit": 1,
                "orderBy": "createdAt",
                "orderDirection": "DESC",
            },
            json=payload,
        )
        if not response["jobs"]:
            logger.debug(
                f"No succeeded job found for file_id: {file_id}, ontology_id: {ontology_id}"
            )
            return None
        job_data = response["jobs"][0]
        job = Job(id=job_data["id"], status=job_data["status"])
        logger.debug(f"Found latest succeeded job with ID: {job.id}")
        return job

    async def find_latest_job_async(
        self, file_id: str, ontology_id: Optional[str] = None
    ) -> Optional[Job]:
        """
        Asynchronously finds the latest job by its file_id, regardless of status.
        """
        logger.debug(
            f"Finding latest job for file_id: {file_id}, ontology_id: {ontology_id}"
        )
        payload: Dict[str, Any] = {
            "fileId": file_id,
            "type": "t2g",
        }
        if ontology_id:
            payload["ontologyIds"] = [ontology_id]
        else:
            payload["ontologyId"] = None
        response = await self._request(
            "POST",
            "/api/v0/job/find",
            params={
                "limit": 1,
                "orderBy": "createdAt",
                "orderDirection": "DESC",
            },
            json=payload,
        )
        if not response["jobs"]:
            logger.debug(
                f"No job found for file_id: {file_id}, ontology_id: {ontology_id}"
            )
            return None
        job_data = response["jobs"][0]
        job = Job(id=job_data["id"], status=job_data["status"])
        logger.debug(f"Found latest job with ID: {job.id} and status: {job.status}")
        return job

    async def find_ontology_generation_jobs_async(
        self,
        file_ids: List[str],
        usecase: str,
        languages: List[str],
        page_size: int = 100,
        max_pages: int = 10,
    ) -> List[Job]:
        """
        Asynchronously finds the ontology generation jobs run on exactly these
        files, usecase and languages (files and languages in any order), newest
        first, whatever their status.

        The API cannot filter on the usecase or languages, and filtering on files
        trims each job's file list to the matching ones, so ontology generation
        jobs are listed unfiltered and compared here. Only the `max_pages` most
        recent pages are read.
        """
        wanted_files = set(file_ids)
        wanted_languages = set(languages)
        # The API stores the usecase NFC-normalized.
        wanted_usecase = unicodedata.normalize("NFC", usecase)
        matches: List[Job] = []
        for page in range(max_pages):
            response = await self._request(
                "POST",
                "/api/v0/job/find",
                params={
                    "limit": page_size,
                    "skip": page * page_size,
                    "orderBy": "createdAt",
                    "orderDirection": "DESC",
                },
                json={"type": JobType.ONTOLOGY_GENERATION.value},
            )
            jobs = response["jobs"]
            for job_data in jobs:
                if (
                    job_data.get("usecase") == wanted_usecase
                    and set(job_data.get("languages") or []) == wanted_languages
                    and {f["id"] for f in job_data.get("files") or []} == wanted_files
                    # A generation seeded with an ontology is not the same run.
                    and not job_data.get("ontologyId")
                ):
                    matches.append(
                        Job(
                            id=job_data["id"],
                            status=job_data["status"],
                            stopped=job_data.get("stopped", False),
                        )
                    )
            if len(jobs) < page_size:
                break
        logger.debug(
            f"Found {len(matches)} ontology generation job(s) for file_ids: {file_ids}"
        )
        return matches

    async def download_job_output_async(
        self, job_id: str, output_path: Optional[str] = None
    ) -> str:
        """
        Asynchronously fetches a presigned URL and downloads the job output.
        """
        logger.debug(f"Starting download of outputs for job ID: {job_id}")
        if output_path is None:
            output_path = f"{job_id}.output"

        try:
            download_urls = await self._get_download_urls_async(job_id)
            async with self._transfer() as download_session:
                # Download TTL file
                if download_urls.get("ttlFileDownloadUrl"):
                    ttl_output_path = f"{output_path}.ttl"
                    logger.debug(f"Downloading TTL file to {ttl_output_path}")
                    await self._download_file_async(
                        download_session,
                        download_urls["ttlFileDownloadUrl"],
                        ttl_output_path,
                    )
                    logger.debug(
                        f"Successfully downloaded TTL output to {ttl_output_path}"
                    )

                # Download CQL file
                if download_urls.get("cqlFileDownloadUrl"):
                    cql_output_path = f"{output_path}.cql"
                    logger.debug(f"Downloading CQL file to {cql_output_path}")
                    await self._download_file_async(
                        download_session,
                        download_urls["cqlFileDownloadUrl"],
                        cql_output_path,
                    )
                    logger.debug(
                        f"Successfully downloaded CQL output to {cql_output_path}"
                    )
        except Exception as e:
            logger.error(
                f"Failed to download outputs for job {job_id}: {e}", exc_info=True
            )
            raise

        return output_path

    async def _get_download_urls_async(self, job_id: str) -> Dict[str, str]:
        """
        Asynchronously fetches a presigned URL to download the output of a job.
        """
        logger.debug(f"Fetching download URLs for job ID: {job_id}")
        response = await self._request("GET", f"/api/v0/job/{job_id}/download-output")
        logger.debug(f"Successfully fetched download URLs for job ID: {job_id}")
        return {
            "ttlFileDownloadUrl": cast(Dict[str, Any], response)["ttlFileDownloadUrl"],
            "cqlFileDownloadUrl": cast(Dict[str, Any], response)["cqlFileDownloadUrl"],
        }

    async def run_job_async(
        self,
        job_id: str,
        polling_interval: int = 5,
        timeout: int = 3600,
    ) -> Job:
        """
        Asynchronously waits for a job to complete by polling its status.

        `timeout` is a wall-clock limit in seconds, measured from when this call
        starts. It includes any time the job spends queued on the server.
        """
        logger.info(f"Waiting for job {job_id} to complete.")
        start_time = time()

        job = await self.find_job_async(job_id)
        if not job:
            raise PerseusException(f"Could not find job with id {job_id}")

        while job.status not in [JobStatus.SUCCEEDED, JobStatus.FAILED]:
            if time() - start_time > timeout:
                raise PerseusException(f"Timeout reached for job {job.id}")

            await asyncio.sleep(polling_interval)

            updated_job = await self.find_job_async(job.id)
            if not updated_job:
                raise PerseusException(f"Could not find job {job.id} during polling.")
            if updated_job.status != job.status:
                logger.debug(f"Job {job.id} status changed to: {updated_job.status}")

            job = updated_job

        if job.status == JobStatus.FAILED:
            logger.error(f"Job {job.id} failed.")
            raise PerseusException(f"Job {job.id} failed.")

        logger.info(f"Job {job.id} completed successfully.")
        return job
