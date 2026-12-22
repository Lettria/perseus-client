import os
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, NoReturn, Optional, List
from collections.abc import Coroutine
import aiohttp
import certifi
import ssl
from ..exceptions import APIException, ConfigurationException, PerseusException
import logging
from perseus_client.config import settings
import asyncio

logger = logging.getLogger(__name__)


class BaseService:
    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_host: str,
        loop: asyncio.AbstractEventLoop,
        transfer_session: Optional[aiohttp.ClientSession] = None,
    ):
        self._session = session
        self.api_host = api_host
        self._loop = loop
        # Session without the API headers, for presigned-URL uploads and downloads.
        self._transfer_session = transfer_session

    @asynccontextmanager
    async def _transfer(self) -> AsyncIterator[aiohttp.ClientSession]:
        """
        Yields the shared transfer session, or a short-lived one if the service was
        created without it.
        """
        if self._transfer_session is not None:
            yield self._transfer_session
            return
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        connector = aiohttp.TCPConnector(ssl=ssl_context)
        async with aiohttp.ClientSession(connector=connector) as session:
            yield session

    async def _request(
        self,
        method: str,
        endpoint: str,
        **kwargs,
    ) -> Any:
        """
        Internal method to make asynchronous requests to the API.
        """
        if not self._session:
            raise ConfigurationException(
                "Client session not found. Please use the client as an async context manager, e.g., `async with PerseusClient() as client:`"
            )
        url = f"{self.api_host}{endpoint}"
        logger.debug(f"Request: {method.upper()} {url}")
        try:
            async with self._session.request(method, url, **kwargs) as response:
                # Success (2xx) or No Content (204)
                if 200 <= response.status < 300:
                    logger.debug(f"Success: {method.upper()} {url} -> {response.status}")
                    if response.status == 204:
                        return None
                    return await response.json()

                # Handle errors (4xx or 5xx)
                await self._raise_api_error(response, method, url)

        except aiohttp.ClientError as e:
            logger.error(f"Client request failed: {e}", exc_info=True)
            raise APIException(status_code=500, message=str(e)) from e

    async def _raise_api_error(
        self, response: aiohttp.ClientResponse, method: str, url: str
    ) -> NoReturn:
        """Raise APIException for a non-2xx response (message taken from the JSON or text body)."""
        try:
            error_body = await response.json()
            logger.debug(f"Error response body: {error_body}")

            extracted_message = False
            if isinstance(error_body, dict):
                # Try common error message keys, skipping empty/None values
                error_message = None
                for key in ["message", "error", "detail", "msg"]:
                    if key in error_body and error_body[key]:
                        error_message = error_body[key]
                        if isinstance(error_message, str) and error_message.strip():
                            extracted_message = True
                            break

                # If no valid message found, use full body
                if not error_message:
                    error_message = str(error_body)

                # If error message is still a dict or list, stringify it
                if isinstance(error_message, (dict, list)):
                    error_message = str(error_message)
            else:
                error_message = str(error_body)
        except Exception as e:
            logger.debug(f"Failed to parse JSON error response: {e}")
            error_body = await response.text()
            error_message = error_body or f"HTTP {response.status}"
            extracted_message = False

        log_message = f"API Error: {method.upper()} {url} -> {response.status} {error_message}"

        if response.status >= 500:
            logger.error(log_message)  # Critical server-side error
            # Only log full error body if we couldn't extract a proper message
            if not extracted_message and isinstance(error_body, dict):
                logger.error(f"Full error response: {error_body}")
        elif response.status != 409:  # Don't spam warnings for expected conflicts
            logger.warning(log_message)  # Client-side error

        raise APIException(
            status_code=response.status,
            message=error_message,
            headers=response.headers,
        )

    @asynccontextmanager
    async def _stream(
        self, method: str, endpoint: str, **kwargs
    ) -> AsyncIterator[aiohttp.ClientResponse]:
        """Like _request, but yields the open 2xx response to read a streamed body.
        Non-2xx raises APIException (same as _request)."""
        if not self._session:
            raise ConfigurationException(
                "Client session not found. Please use the client as an async context manager, e.g., `async with PerseusClient() as client:`"
            )
        url = f"{self.api_host}{endpoint}"
        logger.debug(f"Stream: {method.upper()} {url}")
        try:
            async with self._session.request(method, url, **kwargs) as response:
                if not 200 <= response.status < 300:
                    await self._raise_api_error(response, method, url)
                yield response
        except aiohttp.ClientError as e:
            logger.error(f"Client stream failed: {e}", exc_info=True)
            raise APIException(status_code=500, message=str(e)) from e


    async def _wait_for_tasks(
        self,
        tasks: List[Coroutine],
        descriptions: List[str]
    ):
        """
        Waits for multiple asyncio tasks to complete.
        """
        return await asyncio.gather(*tasks)

    async def _download_file_async(
        self, session: aiohttp.ClientSession, url: str, output_path: str
    ):
        """
        Asynchronously downloads a file from a URL and saves it.
        """
        logger.debug(f"Downloading file from pre-signed URL to {output_path}")
        output_dir = os.path.dirname(output_path)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir, exist_ok=True)
        try:
            async with await session.get(url) as response:
                response.raise_for_status()
                with open(output_path, "wb") as f:
                    while True:
                        chunk = await response.content.read(1024)
                        if not chunk:
                            break
                        f.write(chunk)
        except aiohttp.ClientResponseError as e:
            logger.error(
                f"Failed to download file from {url}. Status: {e.status}", exc_info=True
            )
            raise PerseusException(
                f"Failed to download file. Status: {e.status}, " f"Message: {e.message}"
            ) from e
        except Exception as e:
            logger.error(
                f"An unexpected error occurred during file download: {e}", exc_info=True
            )
            raise PerseusException(
                f"An unexpected error occurred during file download: {e}"
            ) from e
        logger.debug(f"File downloaded successfully to {output_path}")
