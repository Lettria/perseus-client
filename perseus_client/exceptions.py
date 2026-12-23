# SPDX-FileCopyrightText: 2023-present Your Name <you@example.com>
#
# SPDX-License-Identifier: MIT
"""
Custom exceptions for the Perseus client.
"""

from typing import Mapping, Optional


class PerseusException(Exception):
    """Base exception for all Perseus client errors."""

    pass


class APIException(PerseusException):
    """Raised for errors returned by the Perseus API."""

    def __init__(
        self, status_code: int, message: str, headers: Optional[Mapping[str, str]] = None
    ):
        self.status_code = status_code
        self.message = message
        self.headers = headers
        super().__init__(f"API Error: {status_code}: {message}")


class BrainNotReadyException(APIException):
    """Raised (409) when a brain is stopped or not READY. retry_after: seconds from the
    Retry-After header, None when absent (e.g. FAILED or STOPPED)."""

    def __init__(
        self,
        status_code: int,
        message: str,
        headers: Optional[Mapping[str, str]] = None,
        retry_after: Optional[int] = None,
    ):
        super().__init__(status_code, message, headers)
        self.retry_after = retry_after


class ConfigurationException(PerseusException):
    """Raised for configuration errors, such as a missing API token."""

    pass
