<p align="center">
  <img src="https://raw.githubusercontent.com/hydra-db/hydradb-agentmail-plugin/main/assets/icon.png" width="88" alt="HydraDB" />
</p>

<h1 align="center">HydraDB for AgentMail</h1>

<p align="center">
  Sync <a href="https://agentmail.to">AgentMail</a> inboxes into
  <a href="https://hydradb.com">HydraDB</a>, a context layer for your agents.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/license-MIT-FF5719" alt="MIT license" />
  <img src="https://img.shields.io/badge/python-3.9%2B-FF5719" alt="Python 3.9+" />
  <img src="https://img.shields.io/badge/HydraDB-app%20source-111111" alt="HydraDB" />
</p>

---

AgentMail gives AI agents their own inboxes. This connector ingests that email
into HydraDB as knowledge, so an agent can recall past conversations before it
replies.

Each message is stored as a HydraDB `app_knowledge` item of type `email` and
linked to its thread node, so recall returns the whole conversation. AgentMail
provides a native `thread_id`, so threads need no reconstruction.

## Quick start

> **Release status.** This README is for version 0.2.0. Version 0.2.0 is not
> on PyPI yet. `pip install hydradb-agentmail-plugin` installs 0.1.0. In 0.1.0
> the Python module is `agentmail` (the same import name as the AgentMail SDK),
> so `python -m hydradb_agentmail` and `from hydradb_agentmail import ...` fail.
> Until 0.2.0 is on PyPI, install from GitHub as shown below.

HydraDB ingest goes through the HydraDB TypeScript SDK, which runs on Node.js.
Install Node.js 22 or later, then install the pinned SDK once per user. The
HydraDB CrewAI, LangChain and Hermes plugins use the same install.

```bash
npm install --prefix "$HOME/.hydradb/python-plugins" --save-exact @hydradb/sdk@2.1.8
pip install "hydradb-agentmail-plugin @ git+https://github.com/hydra-db/hydradb-agentmail-plugin.git@main"

export AGENTMAIL_API_KEY=...       # AgentMail API key
export HYDRADB_API_KEY=...         # HydraDB API key
export HYDRADB_DATABASE=...        # target database

agentmail-sync             # every inbox
agentmail-sync <inbox_id>  # one inbox
```

`python -m hydradb_agentmail` runs the same command.

When 0.2.0 is on PyPI, `pip install "hydradb-agentmail-plugin>=0.2.0"`
replaces the GitHub install.

You can install this package next to the official AgentMail Python SDK
(`pip install agentmail`). The SDK owns the `agentmail` import name. This
package uses `hydradb_agentmail`.

## Behavior

- With no argument, lists every inbox (all pages) and syncs each. Pass an inbox
  id to sync one inbox.
- Uses AgentMail's reply-stripped `extracted_text`, then `text`, then
  `preview`. When a listed message has no `extracted_text` or `text`, it fetches
  the full message.
- Caps each item's text (subject, body and attachment names) at 8000
  characters.
- Links each message to an `agentmail-thread-<thread_id>` node and to its parent
  via `in_reply_to`, so threads and reply chains come back connected.
- Sends messages to HydraDB in batches of 50 while it reads the inboxes, and
  logs the running total to stderr. If a later request fails, the batches before
  it are already stored.
- Retries AgentMail reads and HydraDB ingest on HTTP 429, HTTP 5xx, timeouts
  and connection errors: up to 4 retries, with exponential backoff or the
  `Retry-After` seconds (60 seconds at most). Other errors stop the sync.
- Each item has a fixed id, so a re-sync updates items instead of adding copies.
  See [Field mapping](#field-mapping).
- HydraDB rejects an item whose `additional_metadata` is larger than 1024 bytes.
  If the metadata is too large, the connector shortens the longest address and
  list fields (`to`, `cc`, `attachments`, ...). A copy of a Message-ID longer
  than 100 bytes is removed first. The message text is not changed.
- Set `AGENTMAIL_AFTER` (ISO 8601) to pull only messages after a cutoff.
- Query with `query_apps: true` (the default) to search this email alongside
  other app sources.

## Configuration

| Variable | Required | Description |
| - | - | - |
| `AGENTMAIL_API_KEY` | yes | AgentMail API key (bearer token). |
| `HYDRADB_API_KEY` | yes | HydraDB API key. |
| `HYDRADB_DATABASE` | yes | Target HydraDB database. |
| `HYDRADB_COLLECTION` | no | Collection in the database. |
| `HYDRADB_BASE_URL` | no | HydraDB API URL. Default `https://api.hydradb.com`. |
| `AGENTMAIL_BASE_URL` | no | AgentMail API URL. Default `https://api.agentmail.to/v0`. |
| `AGENTMAIL_INBOX_ID` | no | Default inbox when no argument is given. |
| `AGENTMAIL_AFTER` | no | ISO 8601 cutoff for an incremental pull. |

## Field mapping

AgentMail's `message_id` is the RFC Message-ID, so `in_reply_to` already equals
the parent's node id once angle brackets are stripped. The parent upserts to the
same id on its own sync, so reply edges connect across incremental runs.

| AgentMail field | HydraDB `app_knowledge` |
| - | - |
| `message_id` (RFC Message-ID) | `id` (upsert key, brackets stripped; an id longer than 100 bytes becomes `agentmail-<hash>`, and reply links use the same mapping) |
| no `message_id` and no `id` | `id`: `agentmail-<hash>` of inbox, thread, timestamp, sender, recipients, subject, size and `preview` (or the body when there is no preview) |
| (constant) | `type: "email"` |
| `subject` | `title` and first line of `content.text` |
| `extracted_text` / `text` / `preview` | `content.text` |
| `timestamp` (else `created_at`) | `timestamp` |
| `inbox_id`, `thread_id` | `tenant_metadata` |
| `from`, `to`, `cc`, `reply_to`, `in_reply_to`, `labels`, attachments | `additional_metadata` |
| `thread_id` | `relations.ids`: `agentmail-thread-<thread_id>` |
| `in_reply_to` | `relations.ids`: parent message node |

## Live ingest

Run on a schedule for a backfill, or call it from an AgentMail
`message.received` / `message.sent` webhook to ingest each email on arrival:

```python
from hydradb_agentmail import HydraDBConfig, ingest_items, message_to_item

cfg = HydraDBConfig(api_key="...", database="my-database")
ingest_items(cfg, [message_to_item(message)])  # message: the webhook's message object
```

## Upgrade from 0.1.x

0.2.0 renames the Python module from `agentmail` to `hydradb_agentmail`.

- The `agentmail-sync` command and its environment variables do not change.
- Change `from agentmail import ...` to `from hydradb_agentmail import ...`.
- Install Node.js 22 and the HydraDB TypeScript SDK (see [Quick start](#quick-start)).
- Installing 0.2.0 over 0.1.x removes the old `agentmail.py`. If the AgentMail
  SDK is installed, it continues to work. Until 0.2.0 is on PyPI,
  `pip install -U hydradb-agentmail-plugin` keeps 0.1.0; use the GitHub install
  from [Quick start](#quick-start).

See [CHANGELOG.md](CHANGELOG.md).

## Development

Install Node.js 22 and the SDK as in [Quick start](#quick-start). The tests run
the real SDK against a local fake HydraDB server.

```bash
pip install -e ".[test]"
pytest
```

## License

MIT. See [LICENSE](LICENSE).
