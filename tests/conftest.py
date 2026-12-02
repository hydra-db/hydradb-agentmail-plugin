"""Offline fakes for the AgentMail and HydraDB HTTP APIs."""

from __future__ import annotations

import json
from typing import Any, Callable

import pytest
import requests


def make_response(status: int, body: Any = None, headers: dict[str, str] | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp._content = json.dumps(body if body is not None else {}).encode()
    resp.headers.update(headers or {})
    resp.url = "http://fake"
    return resp


class FakeSession:
    """A requests.Session stand-in. `get` and `post` call the given handlers."""

    def __init__(
        self,
        get: Callable[..., requests.Response] | None = None,
        post: Callable[..., requests.Response] | None = None,
    ) -> None:
        self._get = get
        self._post = post
        self.gets: list[tuple[str, dict[str, Any]]] = []
        self.posts: list[dict[str, Any]] = []

    def get(self, url: str, headers: Any = None, params: Any = None, timeout: Any = None) -> requests.Response:
        self.gets.append((url, dict(params or {})))
        assert self._get is not None, f"unexpected GET {url}"
        return self._get(url, dict(params or {}))

    def post(self, url: str, headers: Any = None, files: Any = None, timeout: Any = None) -> requests.Response:
        fields = {k: v[1] for k, v in (files or {}).items()}
        self.posts.append({"url": url, "headers": dict(headers or {}), "fields": fields})
        assert self._post is not None, f"unexpected POST {url}"
        return self._post(url, fields)


def accepted(fields: dict[str, Any]) -> requests.Response:
    """A HydraDB v2 202 that accepts every item in the batch."""
    items = json.loads(fields["app_knowledge"])
    results = [{"id": i["id"], "status": "queued", "error": None, "error_code": None} for i in items]
    return make_response(
        202,
        {"success": True, "data": {"success": True, "success_count": len(items), "failed_count": 0, "results": results}},
    )


def paged_inboxes(total: int) -> Callable[..., requests.Response]:
    """AgentMail GET /inboxes with `limit` and `next_page_token` paging."""

    def handler(url: str, params: dict[str, Any]) -> requests.Response:
        start = int(params.get("page_token") or 0)
        limit = int(params.get("limit") or 100)
        ids = [f"inbox{i}" for i in range(total)]
        body: dict[str, Any] = {"count": len(ids[start : start + limit]), "inboxes": [{"inbox_id": i} for i in ids[start : start + limit]]}
        if start + limit < total:
            body["next_page_token"] = str(start + limit)
        return make_response(200, body)

    return handler


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    import hydradb_agentmail

    slept: list[float] = []
    monkeypatch.setattr(hydradb_agentmail.time, "sleep", lambda s: slept.append(s))
    return slept

