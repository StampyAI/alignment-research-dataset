from unittest.mock import patch, Mock
import pytest
import requests
from requests.structures import CaseInsensitiveDict
from align_data.common.alignment_dataset import make_session


@pytest.fixture(autouse=True, scope="session")
def mock_db():
    # This just mocks out all db calls, nothing more
    with patch("align_data.common.alignment_dataset.make_session"):
        yield


@pytest.fixture
def fake_response():
    """Make fake `requests.Response`s: `fake_response(content, status, url, content_type)`.

    `raise_for_status` raises on 4xx/5xx like the real one. `url` is the final URL after
    redirects, as on a real response; `content_type` is the Content-Type header, left out
    of the headers when None.
    """

    def fake_response(
        content=b"", status=200, url="http://feed.invalid/rss.xml", content_type=None
    ):
        headers = CaseInsensitiveDict({"Content-Type": content_type} if content_type else {})
        resp = Mock(content=content, status_code=status, url=url, headers=headers)
        if status >= 400:
            resp.raise_for_status.side_effect = requests.exceptions.HTTPError(
                f"{status} error", response=resp
            )
        return resp

    return fake_response
