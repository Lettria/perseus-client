import pytest
import aiohttp
from unittest.mock import AsyncMock, MagicMock, patch
from perseus_client.services.base_service import BaseService
from perseus_client.exceptions import APIException
import asyncio


@pytest.fixture
def mock_session():
    return MagicMock(spec=aiohttp.ClientSession)


@pytest.fixture
def base_service(mock_session):
    loop = asyncio.new_event_loop()
    return BaseService(
        session=mock_session,
        api_host="https://api.example.com",
        loop=loop
    )


def create_mock_response(status, json_data=None, json_error=None, text_data=""):
    """Helper to create a properly mocked response."""
    mock_response = MagicMock()
    mock_response.status = status

    if json_error:
        mock_response.json = AsyncMock(side_effect=json_error)
    else:
        mock_response.json = AsyncMock(return_value=json_data)

    mock_response.text = AsyncMock(return_value=text_data)
    mock_response.__aenter__ = AsyncMock(return_value=mock_response)
    mock_response.__aexit__ = AsyncMock(return_value=False)

    return mock_response


@pytest.mark.asyncio
async def test_request_error_with_message_key(base_service, mock_session):
    """Test that error responses with 'message' key are properly extracted."""
    mock_response = create_mock_response(401, json_data={"message": "Invalid API key"})
    mock_session.request = MagicMock(return_value=mock_response)

    with pytest.raises(APIException) as exc_info:
        await base_service._request("POST", "/api/v0/file")

    assert exc_info.value.status_code == 401
    assert exc_info.value.message == "Invalid API key"
    assert "Invalid API key" in str(exc_info.value)


@pytest.mark.asyncio
async def test_request_error_with_error_key(base_service, mock_session):
    """Test that error responses with 'error' key are properly extracted."""
    mock_response = create_mock_response(400, json_data={"error": "Bad request format"})
    mock_session.request = MagicMock(return_value=mock_response)

    with pytest.raises(APIException) as exc_info:
        await base_service._request("POST", "/api/v0/file")

    assert exc_info.value.status_code == 400
    assert exc_info.value.message == "Bad request format"


@pytest.mark.asyncio
async def test_request_error_with_detail_key(base_service, mock_session):
    """Test that error responses with 'detail' key are properly extracted."""
    mock_response = create_mock_response(422, json_data={"detail": "Validation failed"})
    mock_session.request = MagicMock(return_value=mock_response)

    with pytest.raises(APIException) as exc_info:
        await base_service._request("POST", "/api/v0/file")

    assert exc_info.value.status_code == 422
    assert exc_info.value.message == "Validation failed"


@pytest.mark.asyncio
async def test_request_error_with_no_standard_keys(base_service, mock_session):
    """Test that error responses without standard keys use full body."""
    mock_response = create_mock_response(500, json_data={"status": "error", "code": 500})
    mock_session.request = MagicMock(return_value=mock_response)

    with pytest.raises(APIException) as exc_info:
        await base_service._request("POST", "/api/v0/file")

    assert exc_info.value.status_code == 500
    assert "status" in exc_info.value.message
    assert "error" in exc_info.value.message


@pytest.mark.asyncio
async def test_request_error_with_text_response(base_service, mock_session):
    """Test that non-JSON error responses are handled."""
    mock_response = create_mock_response(
        500,
        json_error=Exception("Not JSON"),
        text_data="Internal Server Error"
    )
    mock_session.request = MagicMock(return_value=mock_response)

    with pytest.raises(APIException) as exc_info:
        await base_service._request("POST", "/api/v0/file")

    assert exc_info.value.status_code == 500
    assert exc_info.value.message == "Internal Server Error"


@pytest.mark.asyncio
async def test_request_success(base_service, mock_session):
    """Test successful request returns response data."""
    mock_response = create_mock_response(200, json_data={"data": "success"})
    mock_session.request = MagicMock(return_value=mock_response)

    result = await base_service._request("GET", "/api/v0/status")

    assert result == {"data": "success"}


@pytest.mark.parametrize(
    "upload_url, expected",
    [
        # S3 SigV4 presigned URL: no extra header.
        (
            "https://bucket.s3.eu-west-3.amazonaws.com/files/a.txt"
            "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc&X-Amz-Expires=3600",
            {},
        ),
        # MinIO / S3-compatible, or a test URL without query string.
        ("http://s3.test/upload", {}),
        # Azure Blob SAS URL: Put Blob needs the blob type.
        (
            "https://stperseus.blob.core.windows.net/files/a.ttl"
            "?sv=2026-06-06&st=2026-12-17T12%3A10%3A22Z&se=2026-12-17T13%3A10%3A22Z"
            "&sr=b&sp=cw&sig=abc%3D",
            {"x-ms-blob-type": "BlockBlob"},
        ),
        # Azurite or a custom domain in front of Azure Blob: detected by the SAS parameters.
        (
            "http://127.0.0.1:10000/devstoreaccount1/files/a.ttl?sv=2026-06-06&sr=b&sp=cw&sig=abc",
            {"x-ms-blob-type": "BlockBlob"},
        ),
    ],
)
def test_presigned_upload_headers(upload_url, expected):
    assert BaseService._presigned_upload_headers(upload_url) == expected


@pytest.mark.asyncio
async def test_upload_presigned_sends_azure_header(mock_session):
    upload_url = "https://st.blob.core.windows.net/files/a.ttl?sv=2026-06-06&sr=b&sig=abc"
    response = MagicMock()
    response.raise_for_status = MagicMock()
    put_cm = MagicMock()
    put_cm.__aenter__ = AsyncMock(return_value=response)
    put_cm.__aexit__ = AsyncMock(return_value=False)
    transfer_session = MagicMock()
    transfer_session.put = MagicMock(return_value=put_cm)

    service = BaseService(
        session=mock_session,
        api_host="https://api.example.com",
        loop=asyncio.get_running_loop(),
        transfer_session=transfer_session,
    )
    await service._upload_presigned(upload_url, b"content")

    transfer_session.put.assert_called_once_with(
        upload_url, data=b"content", headers={"x-ms-blob-type": "BlockBlob"}
    )
    response.raise_for_status.assert_called_once()
