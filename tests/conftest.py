"""Offline fakes for the AgentMail and HydraDB HTTP APIs.

HydraDB ingest goes through Node and the TypeScript SDK, so it cannot be
mocked inside Python; the SDK talks to a local FakeHydraDB server instead."""

from __future__ import annotations

import json
import socket
import threading
import types
from email.parser import BytesParser
from email.policy import HTTP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
    monkeypatch.setattr(hydradb_agentmail, "time", types.SimpleNamespace(sleep=slept.append))
    return slept


class FakeHydraDB:
    """Answers each POST with the next queued reply and records what was sent."""

    def __init__(self) -> None:
        self.replies: list[Any] = []
        self.calls: list[dict[str, Any]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                msg = BytesParser(policy=HTTP).parsebytes(
                    b"Content-Type: " + self.headers["Content-Type"].encode() + b"\r\n\r\n" + body
                )
                fields = {p.get_param("name", header="content-disposition"): p.get_content() for p in msg.iter_parts()}
                fake.calls.append(
                    {"path": self.path, "auth": self.headers.get("Authorization"), "client": self.headers.get("X-HydraDB-Client"), "fields": fields}
                )
                reply = fake.replies.pop(0) if fake.replies else "accept"
                if reply == "drop":  # close the connection without an answer
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                if reply == "accept":
                    reply = accepted(json.loads(fields["app_knowledge"]))
                status, payload, headers = reply
                data = json.dumps(payload).encode()
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def sent(self, i: int = -1) -> list[dict[str, Any]]:
        """The app_knowledge list of one recorded call."""
        return json.loads(self.calls[i]["fields"]["app_knowledge"])


def accepted(items: list[dict[str, Any]]) -> tuple[int, dict[str, Any], dict[str, str]]:
    """A HydraDB v2 202 that accepts every item."""
    results = [{"id": i["id"], "status": "queued", "error": None, "error_code": None} for i in items]
    return 202, {"success": True, "data": {"results": results, "success_count": len(items), "failed_count": 0}}, {}


def error(status: int, headers: dict[str, str] | None = None, code: str = "ERROR") -> tuple[int, dict[str, Any], dict[str, str]]:
    return status, {"success": False, "error": {"code": code, "message": f"status {status}"}}, headers or {}


@pytest.fixture
def hydradb() -> Any:
    fake = FakeHydraDB()
    yield fake
    fake.server.shutdown()
