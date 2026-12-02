"""Sync AgentMail inbox email into HydraDB knowledge."""

from __future__ import annotations

import functools
import hashlib
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable

import requests

try:
    from importlib.metadata import PackageNotFoundError, version

    __version__ = version("hydradb-agentmail-plugin")
except PackageNotFoundError:  # running from a source tree that is not installed
    __version__ = "0+unknown"

AGENTMAIL_BASE = "https://api.agentmail.to/v0"
HYDRADB_BASE = "https://api.hydradb.com"
MAX_ITEM_CHARS = 8000
# HydraDB rejects the whole ingest request (HTTP 400) when one item's
# additional_metadata is larger than this, measured as compact JSON in UTF-8.
MAX_METADATA_BYTES = 1024
# HydraDB rejects the whole ingest request when one item id (or relation id)
# is longer than this, in UTF-8 bytes.
MAX_ID_BYTES = 100
MAX_RETRIES = 4
MAX_RETRY_WAIT = 60.0

log = logging.getLogger("hydradb_agentmail")


@dataclass
class AgentMailConfig:
    api_key: str
    base_url: str = AGENTMAIL_BASE

    def __post_init__(self) -> None:
        self.base_url = self.base_url.rstrip("/")


@dataclass
class HydraDBConfig:
    api_key: str
    database: str
    collection: str = ""
    base_url: str = HYDRADB_BASE

    def __post_init__(self) -> None:
        self.base_url = self.base_url.rstrip("/")


def _agentmail_headers(cfg: AgentMailConfig) -> dict[str, str]:
    """
    Build the AgentMail request headers.

    arg : cfg (AgentMailConfig) - AgentMail credentials.
    return : headers (dict) - Authorization bearer header.
    """
    return {"Authorization": f"Bearer {cfg.api_key}"}


def _retry_wait(retry_after: str | None, attempt: int) -> float:
    """
    Seconds to wait before the next try.

    arg : retry_after (string or None) - The Retry-After header, if any.
    arg : attempt (int) - Zero-based number of the try that failed.
    return : wait (float) - Retry-After when it is a number of seconds, else 2**attempt, capped.
    """
    try:
        wait = float(retry_after) if retry_after else -1.0
    except ValueError:  # an HTTP-date; fall back to exponential backoff
        wait = -1.0
    if wait < 0:
        wait = float(2**attempt)
    return min(wait, MAX_RETRY_WAIT)


def _raise_for_status(resp: requests.Response) -> None:
    """
    Raise requests.HTTPError for a 4xx/5xx, with the start of the response body.

    arg : resp (requests.Response) - The response to check.
    return : none (None)
    """
    if resp.status_code < 400:
        return
    detail = (resp.text or "").strip()[:300]
    raise requests.HTTPError(f"HTTP {resp.status_code} from {resp.url}: {detail}", response=resp)


def _with_retry(send: Callable[[], requests.Response], retries: int = MAX_RETRIES) -> requests.Response:
    """
    Run one HTTP call, backing off on 429, 5xx and connection errors.

    arg : send (callable) - Makes the request and returns the response.
    arg : retries (int) - Maximum number of retries after the first try.
    return : response (requests.Response) - The first successful response.
    """
    for attempt in range(retries + 1):
        try:
            resp = send()
        except (requests.ConnectionError, requests.Timeout):
            if attempt == retries:
                raise
            time.sleep(_retry_wait(None, attempt))
            continue
        if (resp.status_code == 429 or resp.status_code >= 500) and attempt < retries:
            time.sleep(_retry_wait(resp.headers.get("Retry-After"), attempt))
            continue
        _raise_for_status(resp)
        return resp
    raise RuntimeError("unreachable")


def _get_with_retry(
    http: requests.Session,
    url: str,
    headers: dict[str, str],
    params: dict[str, Any] | None,
    retries: int = MAX_RETRIES,
) -> requests.Response:
    """
    GET a URL, backing off on rate limits and transient errors.

    arg : http (requests.Session) - Session used for the request.
    arg : url (string) - Absolute URL to fetch.
    arg : headers (dict) - Request headers.
    arg : params (dict or None) - Query parameters.
    arg : retries (int) - Maximum number of backoff retries.
    return : response (requests.Response) - The successful response.
    """
    return _with_retry(lambda: http.get(url, headers=headers, params=params, timeout=30), retries)


def list_inboxes(
    cfg: AgentMailConfig,
    session: requests.Session | None = None,
) -> list[str]:
    """
    List every inbox id on the account.

    arg : cfg (AgentMailConfig) - AgentMail credentials.
    arg : session (requests.Session or None) - Optional reused session.
    return : inbox_ids (list of string) - Inbox identifiers.
    """
    http = session or requests.Session()
    url = f"{cfg.base_url}/inboxes"
    params: dict[str, Any] = {"limit": 100}
    inbox_ids: list[str] = []
    while True:
        resp = _get_with_retry(http, url, _agentmail_headers(cfg), params)
        body = resp.json()
        for ibx in body.get("inboxes", []):
            if ibx:
                inbox_ids.append(ibx.get("inbox_id") or ibx.get("id"))
        token = body.get("next_page_token")
        if not token:
            break
        params = {"limit": 100, "page_token": token}
    return inbox_ids


def fetch_messages(
    cfg: AgentMailConfig,
    inbox_id: str,
    after: str | None = None,
    session: requests.Session | None = None,
) -> Iterable[dict[str, Any]]:
    """
    Yield every message in an inbox, following page-token pagination.

    arg : cfg (AgentMailConfig) - AgentMail credentials.
    arg : inbox_id (string) - Inbox to read.
    arg : after (string or None) - ISO 8601 cutoff for an incremental pull.
    arg : session (requests.Session or None) - Optional reused session.
    return : messages (iterable of dict) - One message at a time.
    """
    http = session or requests.Session()
    url = f"{cfg.base_url}/inboxes/{inbox_id}/messages"
    params: dict[str, Any] = {"limit": 100}
    if after:
        params["after"] = after
    while True:
        resp = _get_with_retry(http, url, _agentmail_headers(cfg), params)
        body = resp.json()
        for msg in body.get("messages", []):
            yield msg
        token = body.get("next_page_token")
        if not token:
            break
        params = {"limit": 100, "page_token": token}
        if after:
            params["after"] = after


def get_message(
    cfg: AgentMailConfig,
    inbox_id: str,
    message_id: str,
    session: requests.Session | None = None,
) -> dict[str, Any]:
    """
    Fetch one full message, including its extracted body.

    arg : cfg (AgentMailConfig) - AgentMail credentials.
    arg : inbox_id (string) - Inbox the message belongs to.
    arg : message_id (string) - Message to fetch.
    arg : session (requests.Session or None) - Optional reused session.
    return : message (dict) - The full message object.
    """
    http = session or requests.Session()
    resp = _get_with_retry(
        http,
        f"{cfg.base_url}/inboxes/{inbox_id}/messages/{message_id}",
        _agentmail_headers(cfg),
        None,
    )
    return resp.json()


def _as_text(value: Any) -> str:
    """
    Flatten an address field (string or list) into a comma-joined string.

    arg : value (any) - A string, a list of strings, or None.
    return : text (string) - The flattened value.
    """
    if value is None:
        return ""
    if isinstance(value, list):
        return ", ".join(str(v) for v in value)
    return str(value)


def _strip_brackets(value: Any) -> str:
    """
    Normalize an RFC Message-ID by stripping angle brackets and whitespace.

    arg : value (any) - A value such as "<id@host>" or a list of them.
    return : message_id (string) - The bare id, or "" when absent.
    """
    if isinstance(value, list):
        value = value[0] if value else ""
    return str(value or "").strip().strip("<>").strip()


def _hash_id(value: str) -> str:
    """
    A short stable id: "agentmail-" plus a SHA-256 prefix of the value.

    arg : value (string) - Any text.
    return : item_id (string) - 42 ASCII characters.
    """
    return "agentmail-" + hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()[:32]


def _node_id(value: str) -> str:
    """
    Use a value as a HydraDB item or relation id, hashing it when it is too long.

    The same value always gives the same id, so a reply's link to its parent
    still matches the parent's own id.

    arg : value (string) - A message id, parent id or thread node id.
    return : node_id (string) - The value, or _hash_id(value) when it is longer than MAX_ID_BYTES.
    """
    if len(value.encode("utf-8", "surrogatepass")) <= MAX_ID_BYTES:
        return value
    return _hash_id(value)


def _fallback_id(msg: dict[str, Any]) -> str:
    """
    Build a stable id for a message that has no message_id or id.

    The same message gives the same id on every sync, so a re-sync updates the
    item instead of adding a copy. The content key is `preview` and `size`,
    because AgentMail sends both in the message list and in the full message
    (webhooks), so both paths give the same id. Without a preview, the body
    text is used, so two messages with the same headers stay separate.

    arg : msg (dict) - An AgentMail message object.
    return : item_id (string) - "agentmail-" plus a SHA-256 prefix of the message's fixed fields.
    """
    parts = [
        _as_text(msg.get(k))
        for k in ("inbox_id", "thread_id", "timestamp", "created_at", "from", "to", "subject", "size")
    ]
    parts.append(_as_text(msg.get("preview") or msg.get("extracted_text") or msg.get("text")))
    return _hash_id(json.dumps(parts, ensure_ascii=False))


def metadata_size(meta: dict[str, Any]) -> int:
    """
    Size of additional_metadata as HydraDB measures it.

    The server re-encodes the value as compact JSON in UTF-8. It does not
    escape HTML characters, but it writes U+2028, U+2029, backspace and form
    feed as 6-byte escapes.

    arg : meta (dict) - The additional_metadata value.
    return : size (int) - Bytes.
    """
    text = json.dumps(meta, ensure_ascii=False, separators=(",", ":"))
    extra = 3 * (text.count("\u2028") + text.count("\u2029")) + 4 * (text.count("\\b") + text.count("\\f"))
    return len(text.encode("utf-8", "surrogatepass")) + extra


_SHRINKABLE = ("to", "cc", "reply_to", "in_reply_to", "labels", "attachments", "from")


def _fit_metadata(meta: dict[str, Any]) -> dict[str, Any]:
    """
    Shorten the largest address and list fields until the metadata fits the server cap.

    `provider` is never changed. A `message_id` longer than MAX_ID_BYTES is
    kept only when everything fits; otherwise it is dropped first, before any
    address is cut (the item id is then its hash). The full message text is
    still in the item content.

    arg : meta (dict) - additional_metadata built from one message.
    return : meta (dict) - The same keys, with long values cut ("…" marks a cut string).
    """
    meta = dict(meta)
    too_big = metadata_size(meta) > MAX_METADATA_BYTES
    if too_big and len(str(meta.get("message_id", "")).encode("utf-8", "surrogatepass")) > MAX_ID_BYTES:
        del meta["message_id"]
    while metadata_size(meta) > MAX_METADATA_BYTES:
        candidates = [k for k in _SHRINKABLE if meta[k]]
        if not candidates:
            break  # nothing left to cut
        key = max(candidates, key=lambda k: metadata_size({k: meta[k]}))
        value = meta[key]
        if isinstance(value, list):
            meta[key] = value[: len(value) // 2]
        else:
            meta[key] = value[: len(value) // 2] + "…" if len(value) > 3 else ""
    return meta


def message_to_item(msg: dict[str, Any]) -> dict[str, Any]:
    """
    Map an AgentMail message to a HydraDB app-knowledge item.

    arg : msg (dict) - An AgentMail message object.
    return : item (dict) - An email app-source item with thread and reply relations.
    """
    message_id = _strip_brackets(msg.get("message_id") or msg.get("id"))
    external_id = _node_id(message_id) if message_id else _fallback_id(msg)
    inbox_id = str(msg.get("inbox_id") or "")
    thread_id = str(msg.get("thread_id") or "")
    subject = (msg.get("subject") or "").strip()
    body = msg.get("extracted_text") or msg.get("text") or msg.get("preview") or subject

    text = f"{subject}\n\n{body}".strip() if subject else str(body)
    names = [a.get("filename") for a in (msg.get("attachments") or []) if a.get("filename")]
    if names:
        text = f"{text}\n\nAttachments: {', '.join(names)}"
    if len(text) > MAX_ITEM_CHARS:
        text = text[: MAX_ITEM_CHARS - 1] + "…"

    relation_ids = [_node_id(f"agentmail-thread-{thread_id}")] if thread_id else []

    parent_raw = _strip_brackets(msg.get("in_reply_to"))
    parent_id = _node_id(parent_raw) if parent_raw else ""
    if parent_id and parent_id != external_id:
        relation_ids.append(parent_id)

    return {
        "id": external_id,
        "type": "email",
        "title": (subject or f"Email {external_id}")[:120],
        "content": {"text": text},
        "timestamp": msg.get("timestamp") or msg.get("created_at"),
        "tenant_metadata": {"inbox_id": inbox_id, "thread_id": thread_id},
        "additional_metadata": _fit_metadata(
            {
                "provider": "agentmail",
                "message_id": message_id or external_id,
                "from": _as_text(msg.get("from")),
                "to": _as_text(msg.get("to")),
                "cc": _as_text(msg.get("cc")),
                "reply_to": _as_text(msg.get("reply_to")),
                "in_reply_to": _as_text(msg.get("in_reply_to")),
                "labels": msg.get("labels") or [],
                "attachments": [
                    f"{a.get('filename')} ({a.get('content_type')}, {a.get('size')}b)"
                    for a in (msg.get("attachments") or [])
                ],
            }
        ),
        "relations": {"ids": relation_ids},
        "infer": True,
    }


def ingest_items(
    cfg: HydraDBConfig,
    items: list[dict[str, Any]],
    batch_size: int = 50,
    session: requests.Session | None = None,
) -> int:
    """
    Ingest app-knowledge items into HydraDB in batches.

    A batch that gets 429, 5xx or a connection error is sent again with
    backoff (Retry-After is used when the server sends it). Items keep their
    ids, so a resent batch updates the same items.

    arg : cfg (HydraDBConfig) - HydraDB credentials and scope.
    arg : items (list of dict) - App-source items to store.
    arg : batch_size (int) - Items per ingest request.
    arg : session (requests.Session or None) - Optional reused session.
    return : sent (int) - Number of items accepted for ingestion.
    """
    http = session or requests.Session()
    sent = 0
    for start in range(0, len(items), batch_size):
        batch = items[start : start + batch_size]
        files = {
            "tenant_id": (None, cfg.database),
            "sub_tenant_id": (None, cfg.collection),
            "type": (None, "knowledge"),
            "app_knowledge": (None, json.dumps(batch)),
        }
        send = functools.partial(
            http.post,
            f"{cfg.base_url}/context/ingest",
            headers={"Authorization": f"Bearer {cfg.api_key}", "API-Version": "2"},
            files=files,
            timeout=30,
        )
        resp = _with_retry(send)
        body = resp.json()
        # API v2 puts the per-item results under "data".
        data = body.get("data") if isinstance(body.get("data"), dict) else body
        results = data.get("results")
        if isinstance(results, list) and results:
            failed = [r for r in results if r.get("status") == "failed" or r.get("error") or r.get("error_code")]
            sent += len(batch) - len(failed)
            for r in failed:
                log.warning("HydraDB ingest skipped %s: %s", r.get("id"), r.get("error") or r.get("error_code"))
        elif body.get("success", False):
            sent += len(batch)
        else:
            raise RuntimeError(f"HydraDB ingest failed: {body.get('error')}")
    return sent


def sync(
    agentmail: AgentMailConfig,
    hydradb: HydraDBConfig,
    inbox_id: str | None = None,
    after: str | None = None,
    batch_size: int = 50,
    session: requests.Session | None = None,
) -> int:
    """
    Pull AgentMail messages and ingest them into HydraDB.

    Messages are sent in batches while the inboxes are read, so if a later
    request fails, the batches before it are already stored.

    arg : agentmail (AgentMailConfig) - AgentMail credentials.
    arg : hydradb (HydraDBConfig) - HydraDB credentials and scope.
    arg : inbox_id (string or None) - A single inbox, or None for every inbox.
    arg : after (string or None) - ISO 8601 cutoff for an incremental sync.
    arg : batch_size (int) - Items per ingest request.
    arg : session (requests.Session or None) - Optional reused session.
    return : synced (int) - Number of messages accepted by HydraDB.
    """
    http = session or requests.Session()
    inboxes = [inbox_id] if inbox_id else list_inboxes(agentmail, session=http)

    synced = 0
    pending: list[dict[str, Any]] = []
    for ibx in inboxes:
        if not ibx:
            continue
        for msg in fetch_messages(agentmail, ibx, after=after, session=http):
            if not (msg.get("extracted_text") or msg.get("text")):
                mid = msg.get("message_id") or msg.get("id")
                if mid:
                    msg = get_message(agentmail, ibx, mid, session=http)
            pending.append(message_to_item(msg))
            if len(pending) >= batch_size:
                synced += ingest_items(hydradb, pending, batch_size, session=http)
                pending = []
                log.info("Synced %d messages so far.", synced)
    if pending:
        synced += ingest_items(hydradb, pending, batch_size, session=http)
    return synced


def main() -> None:
    """
    Run a sync from environment variables and command-line arguments.

    return : none (None) - Prints the number of messages synced.
    """
    required = ("AGENTMAIL_API_KEY", "HYDRADB_API_KEY", "HYDRADB_DATABASE")
    missing = [name for name in required if not os.environ.get(name, "").strip()]
    if missing:
        raise SystemExit(f"agentmail-sync: set these environment variables: {', '.join(missing)}")

    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    inbox_id = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("AGENTMAIL_INBOX_ID") or None
    agentmail = AgentMailConfig(
        api_key=os.environ["AGENTMAIL_API_KEY"].strip(),
        base_url=os.environ.get("AGENTMAIL_BASE_URL") or AGENTMAIL_BASE,
    )
    hydradb = HydraDBConfig(
        api_key=os.environ["HYDRADB_API_KEY"].strip(),
        database=os.environ["HYDRADB_DATABASE"].strip(),
        collection=os.environ.get("HYDRADB_COLLECTION", ""),
        base_url=os.environ.get("HYDRADB_BASE_URL") or HYDRADB_BASE,
    )
    count = sync(agentmail, hydradb, inbox_id, os.environ.get("AGENTMAIL_AFTER"))
    scope = inbox_id or "all inboxes"
    print(f"Synced {count} AgentMail messages from {scope} into HydraDB.")


if __name__ == "__main__":
    main()
