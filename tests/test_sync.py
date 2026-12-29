from __future__ import annotations

import importlib.metadata as md
import json
from typing import Any
from urllib.parse import unquote, urlsplit

import pytest
import requests
from conftest import FakeHydraDB, FakeSession, error, make_response, paged_inboxes

import hydradb_agentmail as am

AM_CFG = am.AgentMailConfig(api_key="am-key", base_url="http://agentmail.test/v0")


def msg(i: int, **extra: Any) -> dict[str, Any]:
    base = {
        "message_id": f"<m{i}@example.com>",
        "inbox_id": "inbox0",
        "thread_id": "t1",
        "subject": f"Subject {i}",
        "extracted_text": f"Body {i}",
        "from": "Alice <alice@example.com>",
        "to": ["bob@example.com"],
        "timestamp": "2026-11-30T10:00:00Z",
    }
    base.update(extra)
    return base


# --- Packaging: the plugin must not own the `agentmail` import name. ---


def test_package_does_not_install_a_top_level_agentmail_module() -> None:
    files = md.files("hydradb-agentmail-plugin") or []
    top_level = {f.parts[0] for f in files if not f.parts[0].endswith((".dist-info", ".egg-info"))}
    assert not {name for name in top_level if name.split(".")[0] == "agentmail"}, top_level


def test_console_script_points_at_the_namespaced_module() -> None:
    scripts = {ep.name: ep.value for ep in md.distribution("hydradb-agentmail-plugin").entry_points}
    assert scripts.get("agentmail-sync") == "hydradb_agentmail:main"


def test_version_matches_the_installed_distribution() -> None:
    assert am.__version__ == md.version("hydradb-agentmail-plugin")


# --- AgentMail paging. ---


def test_list_inboxes_follows_next_page_token_past_100() -> None:
    http = FakeSession(get=paged_inboxes(150))
    assert am.list_inboxes(AM_CFG, session=http) == [f"inbox{i}" for i in range(150)]
    assert [p.get("page_token") for _, p in http.gets] == [None, "100"]


def test_get_retry_after_as_http_date_falls_back_to_backoff(no_sleep: list[float]) -> None:
    replies = iter([make_response(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}), make_response(200, {"inboxes": []})])
    http = FakeSession(get=lambda url, params: next(replies))
    assert am.list_inboxes(AM_CFG, session=http) == []
    assert no_sleep == [1.0]


# --- AgentMail ids in the URL path. ---

ODD_IDS = ["<a/b@example.com>", "<a?b@example.com>", "<a#b@example.com>", "<a%2Fb@example.com>"]


def path_ids(url: str) -> list[str]:
    """The decoded path parts after /inboxes, from the URL that requests puts on the wire."""
    path = urlsplit(requests.Request("GET", url).prepare().url).path
    return [unquote(part) for part in path.split("/")[3:]]


@pytest.mark.parametrize("odd_id", ODD_IDS)
def test_inbox_and_message_ids_stay_one_path_segment(odd_id: str) -> None:
    http = FakeSession(get=lambda url, params: make_response(200, {"messages": []}))
    list(am.fetch_messages(AM_CFG, odd_id, session=http))
    am.get_message(AM_CFG, odd_id, odd_id, session=http)
    assert [path_ids(url) for url, _ in http.gets] == [[odd_id, "messages"], [odd_id, "messages", odd_id]]


def test_sync_fetches_messages_with_reserved_characters_in_the_id(hydradb: FakeHydraDB, hdb: am.HydraDBConfig) -> None:
    messages = {m["message_id"]: m for m in [msg(1), *(msg(i, message_id=v) for i, v in enumerate(ODD_IDS, 2)), msg(9)]}

    def get(url: str, params: dict[str, Any]) -> requests.Response:
        parts = path_ids(url)
        if parts == ["inbox0", "messages"]:
            return make_response(200, {"messages": [{**m, "extracted_text": None} for m in messages.values()]})
        if len(parts) == 3 and parts[2] in messages:
            return make_response(200, messages[parts[2]])
        return make_response(404)

    assert am.sync(AM_CFG, hdb, inbox_id="inbox0", session=FakeSession(get=get)) == len(messages)
    assert [item["id"] for item in hydradb.sent()] == [message_id.strip("<>") for message_id in messages]


# --- HydraDB ingest through the TypeScript SDK. ---


@pytest.fixture
def hdb(hydradb: FakeHydraDB) -> am.HydraDBConfig:
    return am.HydraDBConfig(api_key="hk-secret", database="db1", collection="c1", base_url=hydradb.url)


def test_ingest_sends_scope_and_knowledge_fields(hydradb: FakeHydraDB, hdb: am.HydraDBConfig) -> None:
    am.ingest_items(hdb, [am.message_to_item(msg(1))])
    call = hydradb.calls[0]
    assert call["path"] == "/context/ingest"
    assert call["auth"] == "Bearer hk-secret"
    assert call["fields"]["database"] == "db1"
    assert call["fields"]["collection"] == "c1"
    assert call["fields"]["type"] == "knowledge"
    assert hydradb.sent()[0]["id"] == "m1@example.com"


def test_ingest_names_the_plugin_and_its_version(hydradb: FakeHydraDB, hdb: am.HydraDBConfig) -> None:
    from importlib.metadata import version

    am.ingest_items(hdb, [am.message_to_item(msg(1))])
    assert hydradb.calls[0]["client"] == f"hydradb-agentmail-plugin/{version('hydradb-agentmail-plugin')}"


def test_ingest_retries_429_and_5xx_and_honors_retry_after(hydradb: FakeHydraDB, hdb: am.HydraDBConfig, no_sleep: list[float]) -> None:
    hydradb.replies = [error(503, {"Retry-After": "7"}), error(429)]
    assert am.ingest_items(hdb, [am.message_to_item(msg(1))]) == 1
    assert len(hydradb.calls) == 3
    assert no_sleep == [7.0, 2.0]


def test_ingest_retries_a_dropped_connection_with_the_same_batch(hydradb: FakeHydraDB, hdb: am.HydraDBConfig, no_sleep: list[float]) -> None:
    hydradb.replies = ["drop"]
    assert am.ingest_items(hdb, [am.message_to_item(msg(1))]) == 1
    assert len(hydradb.calls) == 2 and hydradb.sent(0) == hydradb.sent(1)


def test_ingest_retries_when_nothing_listens(hdb: am.HydraDBConfig, no_sleep: list[float]) -> None:
    hdb.base_url = "http://127.0.0.1:9"
    with pytest.raises(am.HydraDBError) as exc:
        am.ingest_items(hdb, [am.message_to_item(msg(1))])
    assert exc.value.transient and len(no_sleep) == am.MAX_RETRIES


def test_ingest_gives_up_after_the_retry_budget(hydradb: FakeHydraDB, hdb: am.HydraDBConfig, no_sleep: list[float]) -> None:
    hydradb.replies = [error(503)] * (am.MAX_RETRIES + 1)
    with pytest.raises(am.HydraDBError) as exc:
        am.ingest_items(hdb, [am.message_to_item(msg(1))])
    assert exc.value.status == 503
    assert len(hydradb.calls) == am.MAX_RETRIES + 1


def test_ingest_does_not_retry_a_400(hydradb: FakeHydraDB, hdb: am.HydraDBConfig, no_sleep: list[float]) -> None:
    hydradb.replies = [error(400, code="INVALID_INPUT")]
    with pytest.raises(am.HydraDBError, match="INVALID_INPUT"):
        am.ingest_items(hdb, [am.message_to_item(msg(1))])
    assert len(hydradb.calls) == 1
    assert no_sleep == []


def test_errors_never_echo_the_api_key(hydradb: FakeHydraDB, hdb: am.HydraDBConfig) -> None:
    hydradb.replies = [(401, {"success": False, "error": {"code": "UNAUTHORIZED", "message": "bad key hk-secret"}}, {})]
    with pytest.raises(am.HydraDBError) as exc:
        am.ingest_items(hdb, [am.message_to_item(msg(1))])
    assert "hk-secret" not in str(exc.value) and "[redacted]" in str(exc.value)


def test_missing_sdk_names_the_install_command(monkeypatch: pytest.MonkeyPatch, hdb: am.HydraDBConfig, tmp_path: Any) -> None:
    monkeypatch.setattr(am, "SDK_DIR", tmp_path)
    with pytest.raises(am.HydraDBError, match="npm install --prefix"):
        am.ingest_items(hdb, [am.message_to_item(msg(1))])


def test_missing_node_is_reported(monkeypatch: pytest.MonkeyPatch, hdb: am.HydraDBConfig) -> None:
    monkeypatch.setattr(am.shutil, "which", lambda name: None)
    with pytest.raises(am.HydraDBError, match="Node.js 22"):
        am.ingest_items(hdb, [am.message_to_item(msg(1))])


def test_ingest_counts_failed_items_in_the_v2_data_envelope(hydradb: FakeHydraDB, hdb: am.HydraDBConfig) -> None:
    items = [am.message_to_item(msg(1)), am.message_to_item(msg(2))]
    results = [{"id": items[0]["id"], "status": "queued"}, {"id": items[1]["id"], "status": "failed", "error_code": "X"}]
    hydradb.replies = [(202, {"success": True, "data": {"success_count": 1, "failed_count": 1, "results": results}}, {})]
    assert am.ingest_items(hdb, items) == 1


# --- Message mapping. ---


def test_message_without_message_id_gets_a_stable_id() -> None:
    m = msg(1, message_id=None, id=None)
    first, second = am.message_to_item(dict(m)), am.message_to_item(dict(m))
    assert first["id"] and first["id"] == second["id"]
    assert first["id"].startswith("agentmail-")
    other = am.message_to_item(msg(2, message_id=None, id=None))
    assert other["id"] != first["id"]


def test_messages_without_ids_and_same_headers_stay_separate() -> None:
    a = msg(1, message_id=None, subject="Invoice paid", preview="Invoice 41 paid", size=100)
    b = msg(1, message_id=None, subject="Invoice paid", preview="Invoice 42 paid", size=100)
    assert am.message_to_item(a)["id"] != am.message_to_item(b)["id"]


def test_fallback_id_is_the_same_for_the_list_and_the_full_message() -> None:
    listed = msg(1, message_id=None, extracted_text=None, preview="Invoice 41 paid", size=100)
    full = msg(1, message_id=None, extracted_text="Invoice 41 paid. Thanks!", text="Invoice 41 paid. Thanks!", preview="Invoice 41 paid", size=100)
    assert am.message_to_item(listed)["id"] == am.message_to_item(full)["id"]


def test_fallback_id_without_preview_uses_the_body() -> None:
    a = msg(1, message_id=None, extracted_text="Invoice 41 paid")
    b = msg(1, message_id=None, extracted_text="Invoice 42 paid")
    assert am.message_to_item(a)["id"] != am.message_to_item(b)["id"]


def test_metadata_fits_with_a_long_message_id() -> None:
    long_id = "a" * 940 + "@example.com"
    item = am.message_to_item(msg(1, message_id=f"<{long_id}>", cc=[f"cc{i}@example.com" for i in range(20)]))
    assert am.metadata_size(item["additional_metadata"]) <= am.MAX_METADATA_BYTES
    assert item["additional_metadata"]["provider"] == "agentmail"


def test_a_long_message_id_copy_is_dropped_before_addresses_are_cut() -> None:
    long_id = "a" * 940 + "@example.com"
    meta = am.message_to_item(msg(1, message_id=f"<{long_id}>", cc=["c@example.com"]))["additional_metadata"]
    assert "message_id" not in meta
    assert meta["from"] == "Alice <alice@example.com>"
    assert meta["to"] == "bob@example.com"
    assert meta["cc"] == "c@example.com"


def test_a_long_message_id_copy_is_kept_when_everything_fits() -> None:
    long_id = "a" * 300 + "@example.com"
    meta = am.message_to_item(msg(1, message_id=f"<{long_id}>"))["additional_metadata"]
    assert meta["message_id"] == long_id


def test_long_message_ids_map_to_short_stable_ids_and_keep_reply_links() -> None:
    parent_raw = "p" * 120 + "@example.com"
    parent = am.message_to_item(msg(1, message_id=f"<{parent_raw}>"))
    reply = am.message_to_item(msg(2, in_reply_to=f"<{parent_raw}>"))
    assert len(parent["id"].encode()) <= am.MAX_ID_BYTES
    assert parent["id"] == am.message_to_item(msg(1, message_id=f"<{parent_raw}>"))["id"]
    assert parent["id"] in reply["relations"]["ids"]
    assert parent["additional_metadata"]["message_id"] == parent_raw
    short = am.message_to_item(msg(3))
    assert short["id"] == "m3@example.com"


def test_additional_metadata_stays_under_the_server_cap() -> None:
    big = msg(
        1,
        to=[f"person{i}@example.com" for i in range(200)],
        cc=[f"Person {i} <cc{i}@example.com>" for i in range(200)],
        attachments=[{"filename": f"file-{i}.pdf", "content_type": "application/pdf", "size": 1000} for i in range(50)],
        labels=[f"label-{i}" for i in range(50)],
    )
    meta = am.message_to_item(big)["additional_metadata"]
    assert am.metadata_size(meta) <= am.MAX_METADATA_BYTES
    assert meta["provider"] == "agentmail"
    assert meta["message_id"] == "m1@example.com"
    assert meta["from"] == "Alice <alice@example.com>"
    assert meta["to"].startswith("person0@example.com")


def test_small_metadata_is_unchanged() -> None:
    meta = am.message_to_item(msg(1))["additional_metadata"]
    assert meta["to"] == "bob@example.com"
    assert meta["from"] == "Alice <alice@example.com>"


# --- sync() and the CLI. ---


def test_sync_every_inbox_past_100_streams_batches(hydradb: FakeHydraDB, hdb: am.HydraDBConfig) -> None:
    def get(url: str, params: dict[str, Any]) -> requests.Response:
        if url.endswith("/inboxes"):
            return paged_inboxes(150)(url, params)
        inbox = url.split("/")[-2]
        return make_response(200, {"messages": [msg(1, inbox_id=inbox, message_id=f"<{inbox}@x>")]})

    http = FakeSession(get=get)
    assert am.sync(AM_CFG, hdb, session=http) == 150
    assert [len(hydradb.sent(i)) for i in range(len(hydradb.calls))] == [50, 50, 50]


def test_cli_reads_base_urls_from_the_environment(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    seen: dict[str, Any] = {}

    def fake_sync(agentmail: Any, hydradb: Any, inbox_id: Any = None, after: Any = None, **_: Any) -> int:
        seen.update(agentmail=agentmail, hydradb=hydradb, inbox_id=inbox_id, after=after)
        return 4

    monkeypatch.setattr(am, "sync", fake_sync)
    monkeypatch.setattr("sys.argv", ["agentmail-sync", "inbox9"])
    for k, v in {
        "AGENTMAIL_API_KEY": "a",
        "HYDRADB_API_KEY": "h",
        "HYDRADB_DATABASE": "db",
        "HYDRADB_BASE_URL": "https://hydradb.internal/",
        "AGENTMAIL_BASE_URL": "http://localhost:1234/v0",
    }.items():
        monkeypatch.setenv(k, v)
    am.main()
    assert seen["hydradb"].base_url == "https://hydradb.internal"
    assert seen["agentmail"].base_url == "http://localhost:1234/v0"
    assert seen["inbox_id"] == "inbox9"
    assert "Synced 4 AgentMail messages from inbox9" in capsys.readouterr().out


def test_cli_names_a_missing_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    for k in ("AGENTMAIL_API_KEY", "HYDRADB_API_KEY", "HYDRADB_DATABASE"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("AGENTMAIL_API_KEY", "a")
    monkeypatch.setattr("sys.argv", ["agentmail-sync"])
    with pytest.raises(SystemExit) as exc:
        am.main()
    assert "HYDRADB_API_KEY" in str(exc.value)


@pytest.mark.parametrize(
    ("sdk_version", "supported"),
    [("2.1.8", True), ("2.1.11", True), ("2.2.0", True), ("2.10.0", True)]
    + [(v, False) for v in ("2.1.7", "2.1.9", "2.1.10", "3.0.0", "2.2.0-beta.1", None)],
)
def test_supported_sdk_versions(sdk_version, supported):
    from hydradb_agentmail import _sdk_supported

    assert _sdk_supported(sdk_version) is supported
